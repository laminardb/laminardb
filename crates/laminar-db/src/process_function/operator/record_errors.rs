//! Records that the handler could not process.

use std::time::Duration;

use prometheus::IntCounter;

use super::open_call::OpenCall;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{
    ActivationRows, ProcessCall, ProcessChanges, RecordError, RecordErrorPolicy,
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
pub(super) struct SkippedRecords {
    count: u64,
    first_error: String,
}

impl ProcessFunctionOperator {
    pub(super) fn apply_record_error_policy(
        &self,
        open: &OpenCall,
        changes: &ProcessChanges,
    ) -> Result<Option<SkippedRecords>, DbError> {
        let errors = &changes.errors;
        let Some(first) = errors.first() else {
            return Ok(None);
        };
        let has_failed = |activation: usize| {
            errors
                .binary_search_by_key(&activation, |error| error.activation as usize)
                .is_ok()
        };
        let proposes_for_failed = |rows: &Option<ActivationRows>| {
            rows.as_ref().is_some_and(|rows| {
                (0..rows.rows.num_rows()).any(|row| has_failed(rows.activation_of(row)))
            })
        };
        if proposes_for_failed(&changes.output)
            || proposes_for_failed(&changes.state)
            || changes
                .timers
                .iter()
                .any(|change| has_failed(change.activation as usize))
        {
            return Err(DbError::InvalidOperation(
                "process function reported a record error together with output, state or a timer"
                    .into(),
            ));
        }
        let first_error = describe(open, first);
        match self.descriptor.record_error_policy {
            RecordErrorPolicy::Skip => Ok(Some(SkippedRecords {
                count: errors.len() as u64,
                first_error,
            })),
            RecordErrorPolicy::Fail => Err(DbError::PipelineTerminal(format!(
                "process function '{}' could not process {first_error}",
                self.descriptor.function_id
            ))),
        }
    }

    pub(super) fn count_skipped_records(&self, skipped: &SkippedRecords) {
        if let Some(dropped) = &self.dropped_input {
            dropped.skipped_records.inc_by(skipped.count);
        }
        if self.skip_warnings.allow() {
            tracing::warn!(
                function = %self.descriptor.function_id,
                error = skipped.first_error,
                "process function skips records that its handler could not process"
            );
        }
    }
}

fn describe(open: &OpenCall, error: &RecordError) -> String {
    let activation = error.activation as usize;
    let record = match &open.call {
        ProcessCall::Rows(_) => "a row".to_string(),
        ProcessCall::Timers(timers) => format!("timer '{}'", timers.names.value(activation)),
    };
    let message = &error.message[..error.message.floor_char_boundary(MAX_MESSAGE_BYTES)];
    format!("{record} at {} us: {message}", open.event_times[activation])
}
