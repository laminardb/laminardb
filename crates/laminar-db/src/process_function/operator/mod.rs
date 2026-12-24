use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray};
use arrow_schema::DataType;
use laminar_core::state::PartitionKeyCodecV1;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

use self::input::InputBacklog;
pub(crate) use self::record_errors::DroppedInputCounters;
use self::record_errors::SKIP_WARNING_INTERVAL;
use self::step_output::StepOutput;
use self::timers::{DueTimer, RegisteredTimer, RowsBehindTimers};
use super::{
    NativeProcessFunction, ProcessActivation, ProcessCallback, ProcessFunctionDescriptor,
    ProcessHandler, ProcessRuntime, ValueState,
};
use crate::error::DbError;
use crate::log_throttle::LogThrottle;

const KEY_CHARGE: usize = 96;
const TIMER_CHARGE: usize = 96;

#[derive(Clone, Debug, Default, PartialEq)]
struct KeyState {
    key_text: String,
    value: ValueState,
    timers: BTreeMap<String, RegisteredTimer>,
}

impl KeyState {
    fn is_empty(&self) -> bool {
        self.value == ValueState::Absent && self.timers.is_empty()
    }

    fn view(&self) -> ValueState {
        self.value
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OperatorFrame {
    codec: u32,
    state_contract_sha256: String,
    /// The handler that wrote the state. Another one may continue it.
    implementation_digest: String,
    partitioning_abi: u16,
    vnode_count: u32,
    next_activation_id: u64,
    next_timer_generation: u64,
    watermark_us: i64,
    #[cfg(feature = "cluster")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    activation_id_abi: Option<u16>,
    #[cfg(feature = "cluster")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shuffle: Option<execution::shuffle::Checkpoint>,
}

/// Vnode-partitioned authoritative state for one process function.
pub(crate) struct ProcessFunctionOperator {
    descriptor: ProcessFunctionDescriptor,
    state_contract_sha256: String,
    handler: ProcessHandler,
    #[cfg(feature = "process-remote")]
    remote: Option<remote::RemoteExecution>,
    key_codec: PartitionKeyCodecV1,
    key_indices: Vec<usize>,
    time_index: usize,
    output_time_index: usize,
    vnode_count: NonZeroU32,
    state: Vec<FxHashMap<Vec<u8>, KeyState>>,
    #[cfg(feature = "cluster")]
    activation_sequences: Vec<u64>,
    due: BTreeSet<DueTimer>,
    backlog: InputBacklog,
    rows_behind_timers: Option<RowsBehindTimers>,
    /// A checkpoint is draining this operator.
    draining: bool,
    dropped_input: Option<DroppedInputCounters>,
    skip_warnings: LogThrottle,
    next_activation_id: u64,
    next_timer_generation: u64,
    watermark_us: i64,
    live_bytes: usize,
    key_count: usize,
    timer_count: usize,
    graph_budget: usize,
    metadata_restored: bool,
    #[cfg(feature = "cluster")]
    assignment_fence: Option<laminar_core::checkpoint::CheckpointAssignmentFence>,
    #[cfg(feature = "cluster")]
    vnode_transition: transition::ProcessVnodeTransition,
    #[cfg(feature = "cluster")]
    execution: execution::ProcessExecution,
    #[cfg(feature = "cluster")]
    shuffle: execution::shuffle::ShuffleState,
}

impl ProcessFunctionOperator {
    #[cfg(feature = "benchmark-internals")]
    pub(crate) fn accepted_activations(&self) -> u64 {
        self.next_activation_id
    }

    pub(crate) fn new(
        descriptor: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
        vnode_count: u32,
    ) -> Result<Self, DbError> {
        if descriptor.runtime != super::ProcessRuntime::NativeRust {
            return Err(DbError::Unsupported(
                "native process operator requires the trusted native Rust runtime".into(),
            ));
        }
        Self::build(descriptor, ProcessHandler::Native(handler), vnode_count)
    }

    #[cfg(feature = "process-remote")]
    pub(crate) fn new_remote(
        descriptor: ProcessFunctionDescriptor,
        client: &Arc<crate::process_function::remote::RemoteProcessClient>,
        runtime: tokio::runtime::Handle,
        wake: Arc<tokio::sync::Notify>,
        operator_id: String,
        vnode_count: u32,
    ) -> Result<Self, DbError> {
        if descriptor.runtime == super::ProcessRuntime::NativeRust {
            return Err(DbError::InvalidOperation(
                "remote process operator requires a remote runtime".into(),
            ));
        }
        let mut operator = Self::build(
            descriptor,
            ProcessHandler::Remote(Arc::clone(client)),
            vnode_count,
        )?;
        operator.remote = Some(remote::RemoteExecution::new(
            runtime,
            wake,
            operator_id,
            client.max_in_flight(),
        ));
        Ok(operator)
    }

    fn build(
        descriptor: ProcessFunctionDescriptor,
        handler: ProcessHandler,
        vnode_count: u32,
    ) -> Result<Self, DbError> {
        let vnode_count = NonZeroU32::new(vnode_count)
            .ok_or_else(|| DbError::Config("process function requires nonzero vnodes".into()))?;
        let (key_codec, key_indices, time_index, output_time_index) =
            validate_descriptor(&descriptor)?;
        let state_contract_sha256 = descriptor.state_contract_sha256()?;
        let count = usize::try_from(vnode_count.get()).map_err(|_| {
            DbError::Config("process function vnode count exceeds addressable memory".into())
        })?;
        Ok(Self {
            descriptor,
            state_contract_sha256,
            handler,
            #[cfg(feature = "process-remote")]
            remote: None,
            key_codec,
            key_indices,
            time_index,
            output_time_index,
            vnode_count,
            state: (0..count).map(|_| FxHashMap::default()).collect(),
            #[cfg(feature = "cluster")]
            activation_sequences: Vec::new(),
            due: BTreeSet::new(),
            backlog: InputBacklog::default(),
            rows_behind_timers: None,
            draining: false,
            dropped_input: None,
            skip_warnings: LogThrottle::every(SKIP_WARNING_INTERVAL),
            next_activation_id: 0,
            next_timer_generation: 0,
            watermark_us: i64::MIN,
            live_bytes: 0,
            key_count: 0,
            timer_count: 0,
            graph_budget: usize::MAX,
            metadata_restored: false,
            #[cfg(feature = "cluster")]
            assignment_fence: None,
            #[cfg(feature = "cluster")]
            vnode_transition: transition::ProcessVnodeTransition::Idle,
            #[cfg(feature = "cluster")]
            execution: execution::ProcessExecution::Local,
            #[cfg(feature = "cluster")]
            shuffle: execution::shuffle::ShuffleState::Unbound,
        })
    }

    pub(crate) fn set_dropped_input_counters(&mut self, counters: DroppedInputCounters) {
        self.dropped_input = Some(counters);
    }

    fn state_for(&self, key: &[u8]) -> &KeyState {
        let vnode = self.vnode_for(key);
        self.state[vnode].get(key).unwrap_or(&EMPTY_KEY_STATE)
    }

    fn vnode_for(&self, key: &[u8]) -> usize {
        PartitionKeyCodecV1::vnode_for_encoded(key, self.vnode_count) as usize
    }

    fn activation_for_row(
        &self,
        batch: &RecordBatch,
        row: usize,
        key: Vec<u8>,
        event_time_us: i64,
        id: u64,
    ) -> ProcessActivation {
        let state = self.state_for(&key).view();
        let key_text = batch
            .column(self.key_indices[0])
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("validated UTF-8 process key")
            .value(row)
            .to_string();
        ProcessActivation {
            id,
            key: Arc::from(key),
            key_text,
            event_time_us,
            callback: ProcessCallback::Input(batch.slice(row, 1)),
            state,
        }
    }

    fn process_rows(
        &mut self,
        input: &[RecordBatch],
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        for batch in input {
            let keyed = self.key_input(batch)?;
            self.count_late_rows(&keyed);
            let mut group = Vec::new();
            let mut group_keys = BTreeSet::new();
            for row in keyed.on_time_rows(self.watermark_us) {
                let key = row.key.data().to_vec();
                if group_keys.contains(&key) || group.len() == self.descriptor.limits.max_batch_rows
                {
                    self.accept_call(&mut group, output)?;
                    group.clear();
                    group_keys.clear();
                }
                let id = self
                    .next_activation_id
                    .checked_add(u64::try_from(group.len()).unwrap_or(u64::MAX))
                    .ok_or_else(|| DbError::Pipeline("process activation ID exhausted".into()))?;
                group_keys.insert(key.clone());
                group.push(self.activation_for_row(batch, row.index, key, row.event_time_us, id));
            }
            if !group.is_empty() {
                self.accept_call(&mut group, output)?;
            }
        }
        Ok(())
    }

    fn accept_call(
        &mut self,
        activations: &mut [ProcessActivation],
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        self.reserve_native_activation_ids(activations)?;
        let outcome = self.invoke_and_apply(activations, output);
        #[cfg(feature = "cluster")]
        if outcome.is_err() {
            self.reclaim_activation_ids(activations);
        }
        outcome
    }

    fn invoke_and_apply(
        &mut self,
        activations: &[ProcessActivation],
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        let results = match &self.handler {
            ProcessHandler::Native(handler) => handler.invoke(activations)?,
            #[cfg(feature = "process-remote")]
            ProcessHandler::Remote(_) => {
                return Err(DbError::Pipeline(
                    "remote process invocation entered native execution".into(),
                ));
            }
        };
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        let next_id = self
            .next_activation_id
            .checked_add(u64::try_from(activations.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| DbError::Pipeline("process activation ID exhausted".into()))?;
        self.accept_results(activations, results, output)?;
        self.next_activation_id = next_id;
        Ok(())
    }
}

static EMPTY_KEY_STATE: KeyState = KeyState {
    key_text: String::new(),
    value: ValueState::Absent,
    timers: BTreeMap::new(),
};

fn charged_key(key: &[u8], state: &KeyState) -> Result<usize, DbError> {
    if state.is_empty() {
        return Ok(0);
    }
    let timer_names = state.timers.keys().try_fold(0usize, |sum, name| {
        sum.checked_add(name.len()).ok_or_else(|| {
            DbError::BackpressureFail("process timer name accounting overflow".into())
        })
    })?;
    KEY_CHARGE
        .checked_add(key.len())
        .and_then(|n| n.checked_add(state.key_text.len()))
        .and_then(|n| n.checked_add(usize::from(state.value != ValueState::Absent) * 8))
        .and_then(|n| n.checked_add(state.timers.len().checked_mul(TIMER_CHARGE)?))
        .and_then(|n| n.checked_add(timer_names))
        .ok_or_else(|| DbError::BackpressureFail("process state byte accounting overflow".into()))
}

fn is_python_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(super) fn validate_descriptor(
    descriptor: &ProcessFunctionDescriptor,
) -> Result<(PartitionKeyCodecV1, Vec<usize>, usize, usize), DbError> {
    super::canonical_fields(&descriptor.input_schema)?;
    super::canonical_fields(&descriptor.output_schema)?;
    if crate::catalog::schema_has_reserved_mutation_columns(&descriptor.input_schema)
        || crate::catalog::schema_has_reserved_mutation_columns(&descriptor.output_schema)
    {
        return Err(DbError::Unsupported(
            "process functions require append-only input and output schemas".into(),
        ));
    }
    if descriptor.function_id.is_empty()
        || descriptor.pipeline_state_id.is_empty()
        || descriptor.value_state_name.is_empty()
        || descriptor.implementation_digest.len() != 64
        || !descriptor
            .implementation_digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
    {
        return Err(DbError::InvalidOperation(
            "invalid process function identity, state name, or SHA-256 digest".into(),
        ));
    }
    if matches!(&descriptor.runtime, ProcessRuntime::RemotePython { handler_function }
        if !is_python_identifier(handler_function))
    {
        return Err(DbError::InvalidOperation(
            "the handler function of a Python process function must be an ASCII identifier".into(),
        ));
    }
    let limits = descriptor.limits;
    if limits.max_batch_rows == 0
        || limits.max_input_rows == 0
        || limits.max_input_bytes == 0
        || limits.max_output_rows == 0
        || limits.max_output_bytes == 0
        || limits.max_state_bytes == 0
        || limits.max_keys == 0
        || limits.max_timer_callbacks_per_step == 0
    {
        return Err(DbError::InvalidOperation(
            "process function limits must be positive".into(),
        ));
    }
    let mut key_indices = Vec::with_capacity(descriptor.key_columns.len());
    let mut key_types = Vec::with_capacity(descriptor.key_columns.len());
    for name in &descriptor.key_columns {
        let index = descriptor.input_schema.index_of(name).map_err(|_| {
            DbError::InvalidOperation(format!("process key column '{name}' does not exist"))
        })?;
        let field = descriptor.input_schema.field(index);
        if field.is_nullable() || !field.metadata().is_empty() || key_indices.contains(&index) {
            return Err(DbError::InvalidOperation(format!(
                "process key column '{name}' is nullable, annotated, or repeated"
            )));
        }
        key_indices.push(index);
        key_types.push(field.data_type().clone());
    }
    let key_codec = PartitionKeyCodecV1::try_new(key_types).map_err(|error| {
        DbError::InvalidOperation(format!("unsupported process function key: {error}"))
    })?;
    if key_indices.len() != 1
        || descriptor.input_schema.field(key_indices[0]).data_type() != &DataType::Utf8
    {
        return Err(DbError::Unsupported(
            "process functions currently require one UTF-8 key column".into(),
        ));
    }
    let time_index = validate_time_column(&descriptor.input_schema, &descriptor.event_time_column)?;
    let output_time_index = validate_time_column(
        &descriptor.output_schema,
        &descriptor.output_event_time_column,
    )?;
    let mut timer_names = BTreeSet::new();
    for name in &descriptor.timer_names {
        if name.is_empty() || !timer_names.insert(name) {
            return Err(DbError::InvalidOperation(
                "process timer names must be nonempty and unique".into(),
            ));
        }
    }
    Ok((key_codec, key_indices, time_index, output_time_index))
}

fn validate_time_column(schema: &arrow_schema::Schema, name: &str) -> Result<usize, DbError> {
    let index = schema.index_of(name).map_err(|_| {
        DbError::InvalidOperation(format!("process event-time column '{name}' does not exist"))
    })?;
    let field = schema.field(index);
    if field.is_nullable()
        || !matches!(
            field.data_type(),
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None)
        )
    {
        return Err(DbError::InvalidOperation(format!(
            "process event-time column '{name}' must be nonnull UTC microseconds"
        )));
    }
    Ok(index)
}

#[cfg(feature = "cluster")]
mod execution;
mod graph;
mod input;
mod record_errors;
#[cfg(feature = "process-remote")]
mod remote;
mod restoration;
mod results;
#[cfg(feature = "cluster")]
mod sequencing;
mod step_output;
#[cfg(test)]
mod tests;
mod timers;
#[cfg(feature = "cluster")]
mod transition;
mod vnode_frame;
