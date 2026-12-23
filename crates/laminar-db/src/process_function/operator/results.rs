//! Validation and commit of the results one handler call returned.

use std::collections::BTreeMap;

use arrow::array::{Array, RecordBatch, TimestampMicrosecondArray};
use arrow::compute::concat_batches;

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
    live_bytes: usize,
    key_count: usize,
    timer_count: usize,
    next_timer_generation: u64,
    skipped_records: u64,
    first_record_error: Option<String>,
}

impl ProcessFunctionOperator {
    /// Validate every result of one handler call, then commit all of them or none.
    pub(super) fn accept_results(
        &mut self,
        activations: &[ProcessActivation],
        results: Vec<ProcessActivationResult>,
        output: &mut Vec<RecordBatch>,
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
        let mut staged = self.stage_results(activations, &mut by_id)?;
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        output.append(&mut staged.output);
        self.commit_results(staged);
        Ok(())
    }

    fn stage_results(
        &self,
        activations: &[ProcessActivation],
        results: &mut BTreeMap<u64, ProcessActivationResult>,
    ) -> Result<StagedResults, DbError> {
        let mut staged = Vec::with_capacity(activations.len());
        let mut output = Vec::new();
        let mut output_budget = BatchBudget::call_output(&self.descriptor.limits);
        let mut live_bytes = self.live_bytes;
        let mut generation = self.next_timer_generation;
        let mut key_count = self.key_count;
        let mut timer_count = self.timer_count;
        let mut skipped_records = 0;
        let mut first_record_error = None;
        for activation in activations {
            let result = results.remove(&activation.id).ok_or_else(|| {
                DbError::InvalidOperation("process function omitted an activation ID".into())
            })?;
            if let Some(message) = &result.error {
                let error = self.skip_record(activation, &result, message)?;
                skipped_records += 1;
                first_record_error.get_or_insert(error);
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
            self.validate_output(activation, &result.output, &mut output_budget)?;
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
            live_bytes,
            key_count,
            timer_count,
            next_timer_generation: generation,
            skipped_records,
            first_record_error,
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

    /// Merge a step's output into as few batches as the output limits of one call allow. Handlers
    /// answer each activation with its own batch, and a sink can wait for its broker per batch.
    pub(super) fn merge_output(
        &self,
        output: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>, DbError> {
        if output.len() < 2 {
            return Ok(output);
        }
        let mut merged = Vec::new();
        let mut start = 0;
        let mut budget = BatchBudget::call_output(&self.descriptor.limits);
        for (end, batch) in output.iter().enumerate() {
            if !budget.try_charge(batch) {
                merged.push(self.merge_batches(&output[start..end])?);
                start = end;
                budget = BatchBudget::call_output(&self.descriptor.limits);
                budget.try_charge(batch);
            }
        }
        merged.push(self.merge_batches(&output[start..])?);
        Ok(merged)
    }

    fn merge_batches(&self, batches: &[RecordBatch]) -> Result<RecordBatch, DbError> {
        concat_batches(&self.descriptor.output_schema, batches).map_err(|error| {
            DbError::StatefulOperatorPartialApply(format!(
                "process function output could not be merged: {error}"
            ))
        })
    }

    fn commit_results(&mut self, staged: StagedResults) {
        self.live_bytes = staged.live_bytes;
        self.key_count = staged.key_count;
        self.timer_count = staged.timer_count;
        self.next_timer_generation = staged.next_timer_generation;
        if let Some(error) = &staged.first_record_error {
            self.count_skipped_records(staged.skipped_records, error);
        }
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
