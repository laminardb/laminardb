//! Keyed process functions with engine-owned state and timers.
//!
//! The engine owns every value and timer. A handler receives immutable activation snapshots and
//! returns proposed changes; its private memory is never authoritative. Native handlers execute
//! on the compute thread and must be trusted, bounded, and nonblocking. The optional remote
//! transport is restricted to loopback workers on each database host.
//!
//! At-least-once delivery takes any replayable, append-only connector source, in every runtime
//! mode with durable checkpoints. A checkpoint holds state, timers, watermarks and source cursors
//! of one consistent cut, and a restart replays the input after it. The replay may interleave
//! independent channels differently, so a restart may publish rows again and, with a handler that
//! is not deterministic, publish different ones. In a cluster each node runs the function for the
//! keys it owns. Exactly-once delivery is refused.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::error::DbError;

mod batch_budget;
mod catalog;
mod descriptor;
mod operator;
mod registration;
#[cfg(feature = "process-remote")]
pub mod remote;
mod schema;
mod source_admission;

#[cfg(all(test, feature = "cluster"))]
pub(crate) mod cluster_recovery_tests;

#[cfg(test)]
mod channel_replay_tests;
#[cfg(test)]
mod replay_tests;

#[cfg(feature = "benchmark-internals")]
pub mod benchmark;

#[cfg(feature = "cluster")]
pub use descriptor::manifests_sha256;
pub use descriptor::MANIFEST_VERSION;
pub(crate) use operator::{DroppedInputCounters, ProcessFunctionOperator};
pub(crate) use schema::canonical_fields;

pub(crate) const STATE_CODEC_VERSION: u32 = 3;

/// Execution boundary bound by the function manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProcessRuntime {
    /// Trusted Rust code running on the compute thread.
    NativeRust,
    /// Rust code in a separate worker process over the local reference transport.
    RemoteRust,
    /// Python worker over the local loopback transport.
    RemotePython {
        /// Function in the handler file that the worker calls.
        handler_function: String,
    },
}

/// What a record error does. A handler reports one with [`ProcessActivationResult::failed`]; a
/// failed call, a lost worker or an invalid response always stops the pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordErrorPolicy {
    /// Stop the pipeline. A restart meets the same record again.
    Fail,
    /// Drop the row, or the timer that fired, and count it. State, timers and output stay as they
    /// were.
    Skip,
}

/// Immutable, versioned binding for one process function. The initial state codec is an
/// optional signed 64-bit value; a present null is distinct from absent state.
#[derive(Clone, Debug)]
pub struct ProcessFunctionDescriptor {
    /// Runtime that executes the immutable implementation.
    pub runtime: ProcessRuntime,
    /// Stable function identity, independent of the output stream name.
    pub function_id: String,
    /// Stable pipeline state identity. Two pipelines must use different identities.
    pub pipeline_state_id: String,
    /// Hex SHA-256 of the trusted native build or other immutable implementation identity.
    pub implementation_digest: String,
    /// Exact input schema admitted from one direct source. Rows of one key keep their arrival
    /// order; timestamps do not sort input.
    pub input_schema: SchemaRef,
    /// Exact append-only output schema.
    pub output_schema: SchemaRef,
    /// Ordered, nonnullable canonical partition-key columns.
    pub key_columns: Vec<String>,
    /// Nonnullable UTC microsecond input timestamp column.
    pub event_time_column: String,
    /// UTC microsecond output timestamp column; output may not precede its activation.
    pub output_event_time_column: String,
    /// Stable name of the one managed `ValueState<Int64?>` slot.
    pub value_state_name: String,
    /// Names of supported event-time timers.
    pub timer_names: Vec<String>,
    /// Hard execution and retained-state limits.
    pub limits: ProcessFunctionLimits,
    /// What a record error does.
    pub record_error_policy: RecordErrorPolicy,
}

/// Per-function bounds, enforced before accepting a handler response.
#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessFunctionLimits {
    /// Maximum distinct keys with state or timers.
    pub max_keys: usize,
    /// Maximum retained timers.
    pub max_timers: usize,
    /// Maximum retained state bytes, including key and timer index estimates.
    pub max_state_bytes: usize,
    /// Maximum key-distinct activations in one handler call.
    pub max_batch_rows: usize,
    /// Maximum input rows applied in one graph step. A larger delivery takes several steps.
    pub max_input_rows: usize,
    /// Maximum Arrow input bytes applied in one graph step. A larger delivery takes several
    /// steps; one row above this limit is an error.
    pub max_input_bytes: usize,
    /// Maximum output rows returned by one handler call. Size it for `max_batch_rows`
    /// activations.
    pub max_output_rows: usize,
    /// Maximum Arrow output bytes returned by one handler call. A slice counts its own rows.
    pub max_output_bytes: usize,
    /// Maximum timer callbacks in one graph step.
    pub max_timer_callbacks_per_step: usize,
}

impl Default for ProcessFunctionLimits {
    fn default() -> Self {
        Self {
            max_keys: 100_000,
            max_timers: 100_000,
            max_state_bytes: 64 * 1024 * 1024,
            max_batch_rows: 256,
            max_input_rows: 4096,
            max_input_bytes: 16 * 1024 * 1024,
            max_output_rows: 4096,
            max_output_bytes: 16 * 1024 * 1024,
            max_timer_callbacks_per_step: 256,
        }
    }
}

/// Immutable view of a declared value before one activation's transition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum ValueState {
    /// The key has never set this state, or has cleared it.
    #[default]
    Absent,
    /// The state exists and contains SQL NULL.
    Null,
    /// The state exists and contains a signed 64-bit value.
    Value(i64),
}

/// Explicit state transition; an output without a mutation leaves state unchanged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ValueMutation {
    /// Retain the pre-transition value.
    #[default]
    Unchanged,
    /// Set the state to a non-null value.
    Set(i64),
    /// Set a present SQL NULL.
    SetNull,
    /// Make the state absent.
    Clear,
}

/// An input row or a named event-time timer callback.
#[derive(Clone, Debug)]
pub enum ProcessCallback {
    /// One input row, with the descriptor's input schema.
    Input(RecordBatch),
    /// A timer callback with no fabricated input row.
    Timer {
        /// Declared timer name.
        name: String,
    },
}

/// One engine-assigned activation. Local `id` values follow the checkpointed operator sequence;
/// cluster execution encodes a checkpointed vnode sequence and its fixed vnode index.
/// The key is the canonical partition ABI encoding and must never be rehashed by the handler.
#[derive(Clone, Debug)]
pub struct ProcessActivation {
    /// Callback identity within the pipeline and operator. A replay that interleaves channels
    /// differently may give the same row another id.
    pub id: u64,
    /// Host-assigned canonical key bytes.
    pub key: Arc<[u8]>,
    /// The v1 UTF-8 key value, retained for callbacks after input has passed.
    pub key_text: String,
    /// Per-activation UTC event time in microseconds.
    pub event_time_us: i64,
    /// Callback kind and optional data row.
    pub callback: ProcessCallback,
    /// Consistent state before this activation.
    pub state: ValueState,
}

/// Named event-time timer operation, applied with its activation's state transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimerOperation {
    /// Register or replace the named timer. A row may set any time; one behind the watermark
    /// becomes the watermark. A timer callback must set a time later than its own.
    Set {
        /// Declared timer name.
        name: String,
        /// UTC firing timestamp in microseconds.
        at_us: i64,
    },
    /// Cancel a named timer; cancelling an absent timer is idempotent.
    Cancel {
        /// Declared timer name.
        name: String,
    },
}

/// Proposed result for one activation. The engine validates the complete handler response before
/// applying any result in that invocation batch.
#[derive(Clone, Debug)]
pub struct ProcessActivationResult {
    /// Must name exactly one activation in the request.
    pub activation_id: u64,
    /// Zero or more batches with the descriptor's output schema.
    pub output: Vec<RecordBatch>,
    /// Explicit managed-state mutation.
    pub value: ValueMutation,
    /// Ordered timer operations for this key.
    pub timers: Vec<TimerOperation>,
    /// Why the handler could not process this record. The other fields must then propose nothing.
    pub error: Option<String>,
}

impl ProcessActivationResult {
    /// Report a record error, which the function's [`RecordErrorPolicy`] decides on.
    #[must_use]
    pub fn failed(activation_id: u64, error: impl Into<String>) -> Self {
        Self {
            activation_id,
            output: Vec::new(),
            value: ValueMutation::Unchanged,
            timers: Vec::new(),
            error: Some(error.into()),
        }
    }
}

/// Trusted, synchronous native handler. A call contains at most one activation for each key.
/// The handler may vectorize over distinct keys but must not make one key's result depend on
/// unrelated batch members or their order. Return one result per activation, including those
/// producing zero rows. Errors discard the entire unaccepted call.
pub trait NativeProcessFunction: Send + Sync + 'static {
    /// Compute proposed outputs and mutations without external side effects.
    ///
    /// # Errors
    /// An error discards the whole call and stops the pipeline. Report a record that cannot be
    /// processed with [`ProcessActivationResult::failed`] instead.
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError>;
}

#[derive(Clone)]
pub(crate) struct ProcessFunctionRegistration {
    pub(crate) output_name: String,
    pub(crate) source_name: String,
    pub(crate) descriptor: ProcessFunctionDescriptor,
    pub(crate) handler: ProcessHandler,
}

#[derive(Clone)]
pub(crate) enum ProcessHandler {
    Native(Arc<dyn NativeProcessFunction>),
    #[cfg(feature = "process-remote")]
    Remote(Arc<remote::RemoteProcessClient>),
}

/// Registered function and its input/output stream binding.
#[derive(Clone, Debug)]
pub struct ProcessFunctionInfo {
    /// Output stream name.
    pub output_name: String,
    /// Input source name.
    pub source_name: String,
    /// Validated immutable descriptor.
    pub descriptor: ProcessFunctionDescriptor,
}

#[cfg(test)]
pub(crate) mod tests;
