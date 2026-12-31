use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use laminar_core::state::PartitionKeyCodecV1;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use self::clock::WallClock;
use self::expiry::ExpiryCheck;
use self::input::InputBacklog;
use self::keyed_state::{charged_bytes, KeyState, RowCodec, VnodeKeys};
use self::open_call::{OpenCall, OpenKey, RowsProgress, StepRows};
pub(crate) use self::record_errors::FunctionCounters;
use self::record_errors::SKIP_WARNING_INTERVAL;
use self::step_output::{MergedRows, StepOutput};
use self::timers::{DueTimer, KeyTimers};
use self::vnode_frame::VnodeFrameCodec;
use self::waiting_rows::{ArrivalWatermarks, ReadyKey, WAITING_ROW_CHARGE};
use super::schema::null_row_bytes;
use super::{
    DeadLetters, NativeProcessFunction, ProcessFunctionDescriptor, ProcessHandler, ProcessRuntime,
};
use crate::error::DbError;
use crate::log_throttle::LogThrottle;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OperatorFrame {
    codec: u32,
    state_contract_sha256: String,
    /// The handler that wrote the state. Another one may continue it.
    implementation_digest: String,
    partitioning_abi: u16,
    vnode_count: u32,
    watermark_us: i64,
    #[cfg(feature = "cluster")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shuffle: Option<execution::shuffle::Checkpoint>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct KeyedStateSize {
    pub(crate) keys: usize,
    pub(crate) timers: usize,
}

/// One output that a handler can write.
struct OutputContract {
    name: String,
    schema: SchemaRef,
    time_index: usize,
}

impl OutputContract {
    fn new(name: &str, schema: &SchemaRef, time_column: &str) -> Result<Self, DbError> {
        super::canonical_fields(schema)?;
        if crate::catalog::schema_has_reserved_mutation_columns(schema) {
            return Err(DbError::Unsupported(format!(
                "process function {name} rows require an append-only schema"
            )));
        }
        Ok(Self {
            name: name.into(),
            schema: Arc::clone(schema),
            time_index: validate_time_column(schema, time_column)?,
        })
    }
}

/// Vnode-partitioned authoritative state for one process function.
pub(crate) struct ProcessFunctionOperator {
    descriptor: ProcessFunctionDescriptor,
    state_contract_sha256: String,
    handler: ProcessHandler,
    #[cfg(feature = "process-remote")]
    remote: Option<remote::RemoteExecution>,
    key_codec: PartitionKeyCodecV1,
    state_codec: RowCodec,
    input_codec: RowCodec,
    frame_schema: SchemaRef,
    key_indices: Vec<usize>,
    time_index: usize,
    main_output: OutputContract,
    named_outputs: Vec<OutputContract>,
    /// Set when a policy writes dead letters.
    dead_letters: Option<DeadLetters>,
    /// What the last step wrote to each named output, then to the dead letters, for the graph.
    finished_side_output: Vec<Vec<RecordBatch>>,
    vnode_count: NonZeroU32,
    vnodes: Vec<VnodeKeys>,
    timers: BTreeSet<DueTimer>,
    /// When to look whether keys have expired. Empty without a `state_ttl`.
    expiry_checks: BTreeSet<ExpiryCheck>,
    state_ttl_us: Option<i64>,
    clock: WallClock,
    /// Starts the next cycle while no input does.
    work_wake: Option<Arc<Notify>>,
    /// The wall clock at the start of this step. Read only for a function with processing-time
    /// timers.
    step_time_us: Option<i64>,
    ready_keys: BTreeSet<ReadyKey>,
    arrivals: ArrivalWatermarks,
    backlog: InputBacklog,
    /// A checkpoint is draining this operator.
    draining: bool,
    /// Set for good by the first on-time row.
    has_applied_rows: bool,
    counters: Option<FunctionCounters>,
    skip_warnings: LogThrottle,
    watermark_us: i64,
    /// The highest watermark of a vnode. Above `watermark_us` only for some time after a key move.
    highest_vnode_watermark_us: Option<i64>,
    state_bytes: usize,
    waiting_bytes: usize,
    waiting_row_overhead: usize,
    /// This function's share of the state budget that waiting rows and new state can use.
    waiting_room: usize,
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
        wake: Arc<Notify>,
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
        let ValidatedColumns {
            key_codec,
            key_indices,
            time_index,
            main_output,
            named_outputs,
        } = validate_descriptor(&descriptor)?;
        let dead_letters = descriptor
            .writes_dead_letters()
            .then(|| DeadLetters::of_function(&descriptor))
            .transpose()?;
        let state_contract_sha256 = descriptor.state_contract_sha256()?;
        let state_ttl_us = descriptor.state_ttl_us()?;
        let state_codec = RowCodec::new(Arc::clone(&descriptor.state_schema))?;
        let input_codec = RowCodec::new(Arc::clone(&descriptor.input_schema))?;
        let count = usize::try_from(vnode_count.get()).map_err(|_| {
            DbError::Config("process function vnode count exceeds addressable memory".into())
        })?;
        Ok(Self {
            waiting_row_overhead: WAITING_ROW_CHARGE + null_row_bytes(&descriptor.input_schema),
            state_contract_sha256,
            handler,
            #[cfg(feature = "process-remote")]
            remote: None,
            key_codec,
            frame_schema: vnode_frame::frame_schema(state_codec.schema()),
            state_codec,
            input_codec,
            key_indices,
            time_index,
            main_output,
            named_outputs,
            dead_letters,
            finished_side_output: Vec::new(),
            descriptor,
            vnode_count,
            vnodes: (0..count).map(|_| VnodeKeys::default()).collect(),
            timers: BTreeSet::new(),
            expiry_checks: BTreeSet::new(),
            state_ttl_us,
            clock: WallClock::System,
            work_wake: None,
            step_time_us: None,
            ready_keys: BTreeSet::new(),
            arrivals: ArrivalWatermarks::default(),
            backlog: InputBacklog::default(),
            draining: false,
            has_applied_rows: false,
            counters: None,
            skip_warnings: LogThrottle::every(SKIP_WARNING_INTERVAL),
            watermark_us: i64::MIN,
            highest_vnode_watermark_us: None,
            state_bytes: 0,
            waiting_bytes: 0,
            waiting_room: usize::MAX,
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

    pub(crate) fn set_work_wake(&mut self, wake: Arc<Notify>) {
        self.work_wake = Some(wake);
    }

    pub(crate) fn set_counters(&mut self, counters: FunctionCounters) {
        self.counters = Some(counters);
    }

    #[cfg(feature = "process-remote")]
    pub(crate) fn set_call_metrics(&mut self, metrics: super::remote::CallMetrics) {
        if let Some(remote) = &mut self.remote {
            remote.call_metrics = Some(Arc::new(metrics));
        }
    }

    /// Whether nothing was applied or restored yet, so that keyed state is empty too.
    fn is_fresh(&self) -> bool {
        !self.has_applied_rows && !self.metadata_restored && self.watermark_us == i64::MIN
    }

    fn key_state(&self, open: &OpenKey) -> &KeyState {
        let state = &self.vnodes[open.vnode].state;
        state.get(&open.key).unwrap_or(&NO_STATE)
    }

    /// What a key counts against the state budget.
    fn charged_bytes(&self, key: &[u8], value: &[u8], timers: &KeyTimers) -> usize {
        charged_bytes(key, value, timers, self.state_ttl_us.is_some())
    }

    fn vnode_for(&self, key: &[u8]) -> usize {
        PartitionKeyCodecV1::vnode_for_encoded(key, self.vnode_count) as usize
    }

    fn frame_codec(&self) -> VnodeFrameCodec<'_> {
        VnodeFrameCodec {
            keys: &self.key_codec,
            state: &self.state_codec,
            input: &self.input_codec,
            schema: &self.frame_schema,
            watermark_us: self.watermark_us,
            state_expires: self.state_ttl_us.is_some(),
            has_processing_timers: !self.descriptor.processing_time_timer_names.is_empty(),
        }
    }

    fn begin_output(&self) -> StepOutput {
        let merged =
            |schema: &SchemaRef| MergedRows::new(Arc::clone(schema), &self.descriptor.limits);
        let named = self.named_outputs.iter();
        StepOutput {
            main: merged(&self.main_output.schema),
            named: named.map(|output| merged(&output.schema)).collect(),
            dead_letters: self
                .dead_letters
                .as_ref()
                .map(|letters| merged(letters.schema())),
        }
    }

    /// Hand over what a step wrote: the main output to the caller, the rest to the graph's
    /// `take_side_output`.
    fn finish_output(&mut self, output: StepOutput) -> Result<Vec<RecordBatch>, DbError> {
        self.finished_side_output.clear();
        for rows in output.named {
            self.finished_side_output.push(rows.into_batches()?);
        }
        if let Some(letters) = output.dead_letters {
            self.finished_side_output.push(letters.into_batches()?);
        }
        output.main.into_batches()
    }

    fn process_rows(&mut self, step: &StepRows, output: &mut StepOutput) -> Result<(), DbError> {
        let mut progress = RowsProgress::default();
        while !progress.is_complete(step) {
            let open = self.open_next_call(step, &mut progress)?;
            self.run_native(open, output)?;
        }
        Ok(())
    }

    fn run_native(&mut self, open: OpenCall, output: &mut StepOutput) -> Result<(), DbError> {
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        let changes = match &self.handler {
            ProcessHandler::Native(handler) => handler.invoke(&open.call)?,
            #[cfg(feature = "process-remote")]
            ProcessHandler::Remote(_) => {
                return Err(DbError::Pipeline(
                    "remote process invocation entered native execution".into(),
                ));
            }
        };
        self.accept_changes(open, changes, output)
    }
}

static NO_STATE: KeyState = KeyState {
    value: Vec::new(),
    timers: KeyTimers::new(),
    expiry: None,
};

fn is_python_identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// The key codec and the outputs of a valid descriptor, and the positions of the input columns that
/// the engine reads.
pub(super) struct ValidatedColumns {
    key_codec: PartitionKeyCodecV1,
    key_indices: Vec<usize>,
    time_index: usize,
    main_output: OutputContract,
    named_outputs: Vec<OutputContract>,
}

fn validate_state_columns(descriptor: &ProcessFunctionDescriptor) -> Result<(), DbError> {
    super::canonical_fields(&descriptor.state_schema)?;
    let state_fields = descriptor.state_schema.fields();
    if state_fields.is_empty() || state_fields.iter().any(|field| !field.is_nullable()) {
        return Err(DbError::InvalidOperation(
            "a process function needs at least one state column, and all of them nullable".into(),
        ));
    }
    let first_columns = descriptor.first_state_columns();
    let later_columns = state_fields[first_columns..].iter();
    if first_columns == 0
        || !later_columns
            .map(|field| field.name())
            .eq(&descriptor.added_state_columns)
    {
        return Err(DbError::InvalidOperation(
            "added_state_columns must name the last columns of state_schema in their order, and \
             not all of them"
                .into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_descriptor(
    descriptor: &ProcessFunctionDescriptor,
) -> Result<ValidatedColumns, DbError> {
    super::canonical_fields(&descriptor.input_schema)?;
    if crate::catalog::schema_has_reserved_mutation_columns(&descriptor.input_schema) {
        return Err(DbError::Unsupported(
            "process functions require an append-only input schema".into(),
        ));
    }
    validate_state_columns(descriptor)?;
    if descriptor.function_id.is_empty()
        || descriptor.pipeline_state_id.is_empty()
        || descriptor.implementation_digest.len() != 64
        || !descriptor
            .implementation_digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit())
    {
        return Err(DbError::InvalidOperation(
            "invalid process function identity or SHA-256 digest".into(),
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
    if u32::try_from(limits.max_batch_rows).is_err() {
        return Err(DbError::InvalidOperation(
            "process function max_batch_rows exceeds 32 bits".into(),
        ));
    }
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
    let main_output = OutputContract::new(
        "output",
        &descriptor.output_schema,
        &descriptor.output_event_time_column,
    )?;
    super::named_outputs::validate_names(descriptor)?;
    let named_outputs = descriptor
        .named_outputs
        .iter()
        .map(|output| OutputContract::new(&output.name, &output.schema, &output.event_time_column))
        .collect::<Result<_, _>>()?;
    if descriptor.writes_dead_letters() {
        super::dead_letter::validate(descriptor)?;
    }
    let mut timer_names = BTreeSet::new();
    let declared = descriptor.timer_names.iter();
    for name in declared.chain(&descriptor.processing_time_timer_names) {
        if name.is_empty() || !timer_names.insert(name) {
            return Err(DbError::InvalidOperation(
                "process timer names must be nonempty, and unique over both clocks".into(),
            ));
        }
    }
    descriptor.state_ttl_us()?;
    Ok(ValidatedColumns {
        key_codec,
        key_indices,
        time_index,
        main_output,
        named_outputs,
    })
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

mod clock;
#[cfg(feature = "cluster")]
mod execution;
mod expiry;
mod graph;
mod input;
mod key_watermark;
mod keyed_state;
mod open_call;
mod record_errors;
#[cfg(feature = "process-remote")]
mod remote;
mod restoration;
mod results;
mod step_output;
#[cfg(test)]
mod tests;
mod timers;
#[cfg(feature = "cluster")]
mod transition;
mod vnode_frame;
mod waiting_rows;
