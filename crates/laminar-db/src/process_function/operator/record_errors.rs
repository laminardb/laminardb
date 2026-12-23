//! Records that the handler could not process.

use std::time::Duration;

use prometheus::IntCounter;

use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{
    ProcessActivation, ProcessActivationResult, ProcessCallback, RecordErrorPolicy, ValueMutation,
};

/// A handler may put a whole record into its message.
const MAX_MESSAGE_BYTES: usize = 512;
pub(super) const SKIP_WARNING_INTERVAL: Duration = Duration::from_secs(10);

/// Input that one function dropped, by reason.
#[derive(Clone)]
pub(crate) struct DroppedInputCounters {
    pub(crate) late_rows: IntCounter,
    pub(crate) skipped_records: IntCounter,
}

/// Records of one call that the handler could not process and the function skips.
#[derive(Default)]
pub(super) struct SkippedRecords {
    count: u64,
    first_error: Option<String>,
}

impl ProcessFunctionOperator {
    pub(super) fn apply_record_error_policy(
        &self,
        activation: &ProcessActivation,
        result: &ProcessActivationResult,
        message: &str,
        skipped: &mut SkippedRecords,
    ) -> Result<(), DbError> {
        if result.value != ValueMutation::Unchanged
            || !result.timers.is_empty()
            || !result.output.is_empty()
        {
            return Err(DbError::InvalidOperation(
                "process function reported a record error together with output, state or a timer"
                    .into(),
            ));
        }
        match self.descriptor.record_error_policy {
            RecordErrorPolicy::Skip => {
                skipped.count += 1;
                skipped
                    .first_error
                    .get_or_insert_with(|| describe(activation, message));
                Ok(())
            }
            RecordErrorPolicy::Fail => Err(DbError::PipelineTerminal(format!(
                "process function '{}' could not process {}",
                self.descriptor.function_id,
                describe(activation, message)
            ))),
        }
    }

    pub(super) fn count_skipped_records(&self, skipped: &SkippedRecords) {
        let Some(error) = &skipped.first_error else {
            return;
        };
        if let Some(dropped) = &self.dropped_input {
            dropped.skipped_records.inc_by(skipped.count);
        }
        if self.skip_warnings.allow() {
            tracing::warn!(
                function = %self.descriptor.function_id,
                error,
                "process function skips records that its handler could not process"
            );
        }
    }
}

fn describe(activation: &ProcessActivation, message: &str) -> String {
    let record = match &activation.callback {
        ProcessCallback::Input(_) => "a row".to_string(),
        ProcessCallback::Timer { name } => format!("timer '{name}'"),
    };
    let message = &message[..message.floor_char_boundary(MAX_MESSAGE_BYTES)];
    format!("{record} at {} us: {message}", activation.event_time_us)
}
