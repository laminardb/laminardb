//! Keyed process functions with engine-owned state and timers.
//!
//! The engine owns every value and timer. A handler receives the rows or due timers of many keys
//! with the state of each key, and returns proposed changes; its private memory is never
//! authoritative. Native handlers execute on the compute thread and must be trusted, bounded, and
//! nonblocking. The optional remote transport is restricted to workers on each database host.
//!
//! Delivery across failures takes any replayable, append-only connector source, in every runtime
//! mode with durable checkpoints. A checkpoint holds state, timers, watermarks and source cursors
//! of one consistent cut, and a restart replays the input after it. The replay may interleave
//! independent channels differently, so under at-least-once a restart may publish rows again and,
//! with a handler that is not deterministic, publish different ones. Exactly-once needs a source and
//! sinks that are certified for it, and publishes each row once. In a cluster each node runs the
//! function for the keys it owns.

use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;

use crate::error::DbError;

mod batch_budget;
mod call;
mod catalog;
mod dead_letter;
mod descriptor;
mod input_admission;
mod named_outputs;
mod operator;
mod registration;
#[cfg(feature = "process-remote")]
pub mod remote;
mod schema;
mod statement;

#[cfg(all(test, feature = "cluster"))]
pub(crate) mod cluster_recovery_tests;

#[cfg(test)]
mod channel_replay_tests;
#[cfg(test)]
pub(crate) mod each_activation;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod migration_tests;
#[cfg(test)]
pub(crate) mod named_output_tests;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
pub(crate) mod stream_input_tests;
#[cfg(test)]
mod wall_clock_tests;

#[cfg(feature = "benchmark-internals")]
pub mod benchmark;

pub use call::{
    ActivationRows, DueTimers, KeyedRows, NamedOutputRows, ProcessCall, ProcessChanges,
    RecordError, TimerChange, TimerOperation,
};
pub use dead_letter::DEAD_LETTER_OUTPUT;
pub(crate) use dead_letter::{DeadLetterOperator, DeadLetters};
#[cfg(feature = "cluster")]
pub use descriptor::manifests_sha256;
pub use descriptor::MANIFEST_VERSION;
pub use named_outputs::NamedOutput;
pub(crate) use named_outputs::OutputStream;
pub(crate) use operator::{FunctionCounters, KeyedStateSize, ProcessFunctionOperator};
pub(crate) use schema::{canonical_fields, CanonicalField};
#[cfg(feature = "cluster")]
pub(crate) use statement::lacks_contract;
pub(crate) use statement::{
    creation_statement, defines_process_stream, definition_without_contract,
};

pub(crate) const STATE_CODEC_VERSION: u32 = 4;
/// The codec of a vnode frame with a part that only some keys or functions need. Releases before it
/// cannot read such a frame.
pub(crate) const OPTIONAL_PARTS_CODEC_VERSION: u32 = 5;

/// Execution boundary bound by the function manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProcessRuntime {
    /// Trusted Rust code running on the compute thread.
    NativeRust,
    /// Rust code in a separate worker process over the local reference transport.
    RemoteRust,
    /// Python code in a separate worker process over the local transport.
    RemotePython {
        /// Function or `ProcessFunction` class in the handler file that the worker calls.
        handler_function: String,
    },
}

/// What a record error does. A handler reports one in [`ProcessChanges::errors`]; a failed call or
/// an invalid response always stops the pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordErrorPolicy {
    /// Stop the pipeline. A restart meets the same record again.
    Fail,
    /// Drop the row, or the timer that fired, and count it. State, timers and output stay as they
    /// were.
    Skip,
    /// Do the same, and write the row or the timer to the [`DEAD_LETTER_OUTPUT`].
    DeadLetter,
}

/// What happens to a row that is older than the watermark, which the function never gets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LateRowPolicy {
    /// Drop and count it.
    #[default]
    Drop,
    /// Do the same, and write it to the [`DEAD_LETTER_OUTPUT`].
    DeadLetter,
}

/// Immutable, versioned binding for one process function.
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
    /// Outputs that the handler can write besides the main one.
    pub named_outputs: Vec<NamedOutput>,
    /// Columns of the state that the engine keeps for each key, all nullable. A key has state while
    /// one of them is not null.
    pub state_schema: SchemaRef,
    /// The columns at the end of `state_schema` that were added after this state was first saved, in
    /// their order there. A checkpoint from before a column holds null in it. Keep a column here
    /// for as long as the state lives.
    pub added_state_columns: Vec<String>,
    /// Names of the event-time timers, which fire once the watermark reaches their time.
    pub timer_names: Vec<String>,
    /// Names of the processing-time timers, which fire once the host's wall clock reaches their time,
    /// also while no row arrives. A name keeps its clock for as long as a checkpoint holds its timers.
    pub processing_time_timer_names: Vec<String>,
    /// How long a key keeps its state and timers after its latest row, by event time. `None` keeps
    /// them until the handler clears them. A later version may add, change or remove it.
    ///
    /// A row that is this much later than the latest one of its key finds no state. An event-time
    /// timer of the key that is set to the expiry or earlier fires first, and such a row finds the
    /// state until it has.
    pub state_ttl: Option<Duration>,
    /// Hard execution and retained-state limits.
    pub limits: ProcessFunctionLimits,
    /// What a record error does.
    pub record_error_policy: RecordErrorPolicy,
    /// What happens to a late row.
    pub late_row_policy: LateRowPolicy,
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
    /// Maximum input rows or timers in one handler call.
    pub max_batch_rows: usize,
    /// Maximum input rows applied in one graph step. A larger delivery takes several steps.
    pub max_input_rows: usize,
    /// Maximum Arrow input bytes applied in one graph step. A larger delivery takes several
    /// steps; one row above this limit is an error.
    pub max_input_bytes: usize,
    /// Maximum rows returned by one handler call, over all its outputs. Size it for
    /// `max_batch_rows` activations.
    pub max_output_rows: usize,
    /// Maximum Arrow bytes returned by one handler call, over all its outputs. A slice counts its
    /// own rows.
    pub max_output_bytes: usize,
    /// Maximum callbacks for timers of each clock after the rows of one graph step. Processing-time timers
    /// that go before a row of their key are not counted.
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

/// Trusted, synchronous native handler. The result for one key must not depend on the other keys of
/// the call or on how the engine divides rows into calls.
pub trait NativeProcessFunction: Send + Sync + 'static {
    /// Compute the changes that a call's rows or timers make, without external side effects.
    ///
    /// # Errors
    /// An error discards the whole call and stops the pipeline. Report a record that cannot be
    /// processed in [`ProcessChanges::errors`] instead.
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError>;
}

#[derive(Clone)]
pub(crate) struct ProcessFunctionRegistration {
    pub(crate) output_name: String,
    /// The source or the stream that the function reads.
    pub(crate) input_name: String,
    pub(crate) descriptor: ProcessFunctionDescriptor,
    /// `None` for a function that only the catalog holds. A topology change can drop it, and
    /// nothing can run it.
    pub(crate) handler: Option<ProcessHandler>,
    /// Which creation of its main output the catalog holds. It tells a function that was created
    /// again from the one that was dropped.
    pub(crate) catalog_generation: u64,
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
    /// Stream of the main output.
    pub output_name: String,
    /// Streams of the named outputs, then that of the dead letters if the function writes them.
    pub side_output_names: Vec<String>,
    /// The source or the stream that the function reads.
    pub source_name: String,
    /// Validated immutable descriptor.
    pub descriptor: ProcessFunctionDescriptor,
    /// Whether the catalog holds the outputs. A function that is only registered does not run.
    pub is_running: bool,
}

#[cfg(test)]
mod state_column_tests;
#[cfg(test)]
pub(crate) mod tests;
