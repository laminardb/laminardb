//! Records that the handler could not process.

use std::time::Duration;

use arrow::array::RecordBatch;
use prometheus::IntCounter;

use super::open_call::OpenCall;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::dead_letter::bounded_message;
use crate::process_function::{
    ActivationRows, ProcessCall, ProcessChanges, RecordError, RecordErrorPolicy,
};

pub(super) const SKIP_WARNING_INTERVAL: Duration = Duration::from_secs(10);

/// Input and keys that one function dropped, by reason.
#[derive(Clone)]
pub(crate) struct FunctionCounters {
    pub(crate) late_rows: IntCounter,
    pub(crate) skipped_records: IntCounter,
    pub(crate) expired_keys: IntCounter,
}

/// Records of one call that the handler could not process and the function skips.
pub(super) struct SkippedRecords {
    count: u64,
    first_error: String,
    /// The records, if the function writes them to its dead letters.
    pub(super) dead_letters: Option<RecordBatch>,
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
        let proposes_for_failed = |rows: &ActivationRows| {
            (0..rows.rows.num_rows()).any(|row| has_failed(rows.activation_of(row)))
        };
        let mut rows = changes
            .output
            .iter()
            .chain(changes.named_outputs.iter().map(|output| &output.rows))
            .chain(&changes.state);
        if rows.any(proposes_for_failed)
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
        if self.descriptor.record_error_policy == RecordErrorPolicy::Fail {
            return Err(DbError::PipelineTerminal(format!(
                "process function '{}' could not process {first_error}",
                self.descriptor.function_id
            )));
        }
        let writes_dead_letters =
            self.descriptor.record_error_policy == RecordErrorPolicy::DeadLetter;
        let dead_letters = self.dead_letters.as_ref().filter(|_| writes_dead_letters);
        Ok(Some(SkippedRecords {
            count: errors.len() as u64,
            first_error,
            dead_letters: dead_letters
                .map(|letters| letters.of_errors(&open.call, errors))
                .transpose()?,
        }))
    }

    pub(super) fn count_skipped_records(&self, skipped: &SkippedRecords) {
        if let Some(counters) = &self.counters {
            counters.skipped_records.inc_by(skipped.count);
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
    let message = bounded_message(error);
    format!("{record} at {} us: {message}", open.event_times[activation])
}
