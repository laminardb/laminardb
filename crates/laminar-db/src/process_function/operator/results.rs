//! Validation and commit of the results one handler call returned.

use std::collections::BTreeMap;

use arrow::array::{Array, RecordBatch, TimestampMicrosecondArray};

use super::record_errors::SkippedRecords;
use super::step_output::StepOutput;
use super::{charged_key, KeyState, ProcessFunctionOperator};
use crate::error::DbError;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::{
    ProcessActivation, ProcessActivationResult, ProcessCallback, ValueMutation, ValueState,
};

struct StagedKey {
    vnode: usize,
    key: Vec<u8>,
    before: KeyState,
    after: KeyState,
}

struct StagedResults {
    keys: Vec<StagedKey>,
    output: Vec<RecordBatch>,
    output_size: BatchBudget,
    live_bytes: usize,
    key_count: usize,
    timer_count: usize,
    next_timer_generation: u64,
    skipped: SkippedRecords,
}

impl ProcessFunctionOperator {
    /// Validate every result of one handler call, then commit all of them or none.
    pub(super) fn accept_results(
        &mut self,
        activations: &[ProcessActivation],
        results: Vec<ProcessActivationResult>,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        if results.len() != activations.len() {
            return Err(DbError::InvalidOperation(
                "process function response count differs from activation count".into(),
            ));
        }
        let mut by_id = BTreeMap::new();
        for result in results {
            if by_id.insert(result.activation_id, result).is_some() {
                return Err(DbError::InvalidOperation(
                    "process function response repeats an activation ID".into(),
                ));
            }
        }
        let staged = self.stage_results(activations, &mut by_id)?;
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        self.commit_results(staged, output)
    }

    fn stage_results(
        &self,
        activations: &[ProcessActivation],
        results: &mut BTreeMap<u64, ProcessActivationResult>,
    ) -> Result<StagedResults, DbError> {
        let mut staged = Vec::with_capacity(activations.len());
        let mut output = Vec::new();
        let mut output_size = BatchBudget::call_output(&self.descriptor.limits);
        let mut live_bytes = self.live_bytes;
        let mut generation = self.next_timer_generation;
        let mut key_count = self.key_count;
        let mut timer_count = self.timer_count;
        let mut skipped = SkippedRecords::default();
        for activation in activations {
            let result = results.remove(&activation.id).ok_or_else(|| {
                DbError::InvalidOperation("process function omitted an activation ID".into())
            })?;
            if let Some(message) = &result.error {
                self.apply_record_error_policy(activation, &result, message, &mut skipped)?;
            }
            let key = activation.key.to_vec();
            let before = self.state_for(&key).clone();
            let mut after = before.clone();
            after.key_text.clone_from(&activation.key_text);
            if let ProcessCallback::Timer { name } = &activation.callback {
                after.timers.remove(name);
            }
            apply_value_mutation(&mut after, result.value);
            generation =
                self.apply_timer_operations(activation, &mut after, result.timers, generation)?;
            self.validate_output(activation, &result.output, &mut output_size)?;
            let old_charge = charged_key(&key, &before)?;
            let new_charge = charged_key(&key, &after)?;
            live_bytes = live_bytes
                .checked_sub(old_charge)
                .and_then(|n| n.checked_add(new_charge))
                .ok_or_else(|| {
                    DbError::BackpressureFail("process state byte accounting overflow".into())
                })?;
            key_count = key_count
                .checked_sub(usize::from(!before.is_empty()))
                .and_then(|count| count.checked_add(usize::from(!after.is_empty())))
                .ok_or_else(|| {
                    DbError::Pipeline("process key accounting invariant failed".into())
                })?;
            timer_count = timer_count
                .checked_sub(before.timers.len())
                .and_then(|count| count.checked_add(after.timers.len()))
                .ok_or_else(|| {
                    DbError::Pipeline("process timer accounting invariant failed".into())
                })?;
            output.extend(result.output);
            staged.push(StagedKey {
                vnode: self.vnode_for(&key),
                key,
                before,
                after,
            });
        }
        let limit = self
            .descriptor
            .limits
            .max_state_bytes
            .min(self.graph_budget);
        if live_bytes > limit
            || key_count > self.descriptor.limits.max_keys
            || timer_count > self.descriptor.limits.max_timers
        {
            return Err(DbError::BackpressureFail(
                "process function managed state or timer budget exceeded".into(),
            ));
        }
        Ok(StagedResults {
            keys: staged,
            output,
            output_size,
            live_bytes,
            key_count,
            timer_count,
            next_timer_generation: generation,
            skipped,
        })
    }

    fn validate_output(
        &self,
        activation: &ProcessActivation,
        batches: &[RecordBatch],
        budget: &mut BatchBudget,
    ) -> Result<(), DbError> {
        for batch in batches {
            if batch.schema().as_ref() != self.descriptor.output_schema.as_ref() {
                return Err(DbError::InvalidOperation(
                    "process function output schema mismatch".into(),
                ));
            }
            if !budget.try_charge(batch) {
                return Err(DbError::BackpressureFail(
                    "process function output budget exceeded".into(),
                ));
            }
            let time = batch
                .column(self.output_time_index)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| DbError::InvalidOperation("invalid output time array".into()))?;
            for row in 0..time.len() {
                if time.is_null(row) || time.value(row) < activation.event_time_us {
                    return Err(DbError::InvalidOperation(
                        "process function emitted before its activation time".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn commit_results(
        &mut self,
        staged: StagedResults,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        output.append_call(staged.output, staged.output_size)?;
        self.live_bytes = staged.live_bytes;
        self.key_count = staged.key_count;
        self.timer_count = staged.timer_count;
        self.next_timer_generation = staged.next_timer_generation;
        self.count_skipped_records(&staged.skipped);
        for item in staged.keys {
            for (name, timer) in item.before.timers {
                self.due.remove(&timer.due(item.key.clone(), name));
            }
            for (name, timer) in &item.after.timers {
                self.due.insert(timer.due(item.key.clone(), name.clone()));
            }
            if item.after.is_empty() {
                self.state[item.vnode].remove(&item.key);
            } else {
                self.state[item.vnode].insert(item.key, item.after);
            }
        }
        Ok(())
    }
}

/// Stop the pipeline for an error that names no recovery of its own: a replay would meet it again.
pub(super) fn halt_unless_recoverable(error: DbError, what: &str) -> DbError {
    if error.requires_pipeline_halt() || error.requires_pipeline_recovery() {
        error
    } else {
        DbError::PipelineTerminal(format!("{what}: {error}"))
    }
}

fn apply_value_mutation(state: &mut KeyState, mutation: ValueMutation) {
    match mutation {
        ValueMutation::Unchanged => {}
        ValueMutation::Set(value) => state.value = ValueState::Value(value),
        ValueMutation::SetNull => state.value = ValueState::Null,
        ValueMutation::Clear => state.value = ValueState::Absent,
    }
}
