//! Records that the handler could not process.

use prometheus::IntCounter;

use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{
    ProcessActivation, ProcessActivationResult, ProcessCallback, RecordErrorPolicy, ValueMutation,
};

/// A handler may put a whole record into its message.
const MAX_MESSAGE_BYTES: usize = 512;

/// Input that one function dropped, by reason.
#[derive(Clone)]
pub(crate) struct DroppedInputCounters {
    pub(crate) late_rows: IntCounter,
    pub(crate) skipped_records: IntCounter,
}

impl ProcessFunctionOperator {
    /// Decide by the function's policy what a record error does, and describe the skipped record.
    pub(super) fn skip_record(
        &self,
        activation: &ProcessActivation,
        result: &ProcessActivationResult,
        message: &str,
    ) -> Result<String, DbError> {
        if result.value != ValueMutation::Unchanged
            || !result.timers.is_empty()
            || !result.output.is_empty()
        {
            return Err(DbError::InvalidOperation(
                "process function reported a record error together with output, state or a timer"
                    .into(),
            ));
        }
        let record = match &activation.callback {
            ProcessCallback::Input(_) => "a row".to_string(),
            ProcessCallback::Timer { name } => format!("timer '{name}'"),
        };
        let message = &message[..message.floor_char_boundary(MAX_MESSAGE_BYTES)];
        let error = format!("{record} at {} us: {message}", activation.event_time_us);
        match self.descriptor.record_error_policy {
            RecordErrorPolicy::Skip => Ok(error),
            RecordErrorPolicy::Fail => Err(DbError::PipelineTerminal(format!(
                "process function '{}' could not process {error}",
                self.descriptor.function_id
            ))),
        }
    }

    pub(super) fn count_skipped_records(&mut self, records: u64, first_error: &str) {
        if let Some(dropped) = &self.dropped_input {
            dropped.skipped_records.inc_by(records);
        }
        let earlier = self.skipped_records;
        self.skipped_records = earlier.saturating_add(records);
        // A stream of bad records must not flood the log, so warn when their number has doubled.
        if earlier.checked_ilog2() != self.skipped_records.checked_ilog2() {
            tracing::warn!(
                function = %self.descriptor.function_id,
                skipped_records = self.skipped_records,
                error = first_error,
                "process function skips records that its handler could not process"
            );
        }
    }
}
