//! Validation and commit of the changes that one handler call proposed.

use std::collections::hash_map::Entry;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::TimestampMicrosecondType;
use arrow::row::Rows;
use arrow_schema::Schema;

use super::expiry::KeyExpiry;
use super::keyed_state::KeyState;
use super::open_call::{OpenCall, OpenKey};
use super::record_errors::SkippedRecords;
use super::step_output::StepOutput;
use super::timers::KeyTimers;
use super::{OutputContract, ProcessFunctionOperator};
use crate::error::DbError;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::{
    ActivationRows, NamedOutputRows, ProcessCall, ProcessChanges, TimerChange,
};

/// What a call changes for one of its keys.
#[derive(Clone, Default)]
struct KeyChange {
    /// The row of `StagedChanges::state` that replaces the key's value.
    state_row: Option<usize>,
    timers: Option<KeyTimers>,
}

/// Rows of one call for one output, and what they count against the call's limits.
struct StagedOutput {
    rows: RecordBatch,
    size: BatchBudget,
}

struct StagedChanges {
    keys: Vec<KeyChange>,
    state: Option<Rows>,
    output: Option<StagedOutput>,
    /// The rows of each named output that the call wrote, by its position in the descriptor.
    named_outputs: Vec<(usize, StagedOutput)>,
    state_bytes: usize,
    key_count: usize,
    timer_count: usize,
    skipped: Option<SkippedRecords>,
}

impl ProcessFunctionOperator {
    /// Validate everything that a call proposed, then commit all of it or nothing.
    pub(super) fn accept_changes(
        &mut self,
        open: OpenCall,
        changes: ProcessChanges,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        let staged = self.stage_changes(&open, changes)?;
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        self.commit_changes(open, staged, output)
    }

    fn stage_changes(
        &self,
        open: &OpenCall,
        changes: ProcessChanges,
    ) -> Result<StagedChanges, DbError> {
        changes.check_activations(open.activation_count())?;
        let skipped = self.apply_record_error_policy(open, &changes)?;
        let mut budget = BatchBudget::call_output(&self.descriptor.limits);
        let output = match changes.output {
            Some(output) => {
                Some(self.stage_output(open, output, &self.main_output, &mut budget)?)
            }
            None => None,
        };
        let named_outputs = self.stage_named_outputs(open, changes.named_outputs, &mut budget)?;
        let mut keys = vec![KeyChange::default(); open.keys.len()];
        let state = changes
            .state
            .map(|state| self.stage_state(open, &state, &mut keys))
            .transpose()?;
        self.stage_timers(open, changes.timers, &mut keys)?;
        let mut staged = StagedChanges {
            keys,
            state,
            output,
            named_outputs,
            state_bytes: self.state_bytes,
            key_count: self.key_count,
            timer_count: self.timer_count,
            skipped,
        };
        self.charge_state(&open.keys, &mut staged)?;
        Ok(staged)
    }

    fn stage_named_outputs(
        &self,
        open: &OpenCall,
        outputs: Vec<NamedOutputRows>,
        budget: &mut BatchBudget,
    ) -> Result<Vec<(usize, StagedOutput)>, DbError> {
        let mut staged = Vec::with_capacity(outputs.len());
        for output in outputs {
            let mut declared = self.named_outputs.iter();
            let index = declared.position(|contract| contract.name == output.name);
            let Some(index) = index.filter(|index| staged.iter().all(|(other, _)| other != index))
            else {
                return Err(DbError::InvalidOperation(format!(
                    "process function returned output '{}' twice, or did not declare it",
                    output.name
                )));
            };
            let rows = self.stage_output(open, output.rows, &self.named_outputs[index], budget)?;
            staged.push((index, rows));
        }
        Ok(staged)
    }

    fn stage_output(
        &self,
        open: &OpenCall,
        output: ActivationRows,
        contract: &OutputContract,
        budget: &mut BatchBudget,
    ) -> Result<StagedOutput, DbError> {
        check_schema(&contract.name, &output.rows, &contract.schema)?;
        let mut size = BatchBudget::call_output(&self.descriptor.limits);
        if !(size.try_charge(&output.rows) && budget.try_absorb(&size)) {
            return Err(DbError::BackpressureFail(
                "process function output budget exceeded".into(),
            ));
        }
        let times = output
            .rows
            .column(contract.time_index)
            .as_primitive::<TimestampMicrosecondType>();
        let is_early = times
            .values()
            .iter()
            .enumerate()
            .any(|(row, output_us)| *output_us < open.event_times[output.activation_of(row)]);
        if is_early {
            return Err(DbError::InvalidOperation(
                "process function emitted a row before the time of its activation".into(),
            ));
        }
        Ok(StagedOutput {
            rows: output.rows,
            size,
        })
    }

    fn stage_state(
        &self,
        open: &OpenCall,
        state: &ActivationRows,
        keys: &mut [KeyChange],
    ) -> Result<Rows, DbError> {
        check_schema("state", &state.rows, &self.descriptor.state_schema)?;
        for row in 0..state.rows.num_rows() {
            keys[open.key_index(state.activation_of(row))].state_row = Some(row);
        }
        self.state_codec
            .encode(&state.rows)
            .map_err(|error| DbError::InvalidOperation(format!("process function state: {error}")))
    }

    fn stage_timers(
        &self,
        open: &OpenCall,
        changes: Vec<TimerChange>,
        keys: &mut [KeyChange],
    ) -> Result<(), DbError> {
        let timers_of = |index: usize| self.key_state(&open.keys[index]).timers.clone();
        if let ProcessCall::Timers(fired) = &open.call {
            for (index, key) in keys.iter_mut().enumerate() {
                let mut timers = timers_of(index);
                timers.remove(fired.names.value(index));
                key.timers = Some(timers);
            }
        }
        for change in changes {
            let index = open.key_index(change.activation as usize);
            let timers = keys[index].timers.get_or_insert_with(|| timers_of(index));
            self.change_timer(open, change, timers)?;
        }
        Ok(())
    }

    fn charge_state(&self, open: &[OpenKey], staged: &mut StagedChanges) -> Result<(), DbError> {
        for (open, change) in open.iter().zip(&staged.keys) {
            let before = self.key_state(open);
            let value = self.changed_value(change, staged.state.as_ref());
            let value = value.unwrap_or(&before.value);
            let timers = change.timers.as_ref().unwrap_or(&before.timers);
            let is_kept = !value.is_empty() || !timers.is_empty();
            staged.state_bytes = staged.state_bytes
                - self.charged_bytes(&open.key, &before.value, &before.timers)
                + self.charged_bytes(&open.key, value, timers);
            staged.key_count =
                staged.key_count - usize::from(!before.is_empty()) + usize::from(is_kept);
            staged.timer_count = staged.timer_count - before.timers.len() + timers.len();
        }
        let limits = &self.descriptor.limits;
        if staged.state_bytes > self.state_byte_limit()
            || staged.key_count > limits.max_keys
            || staged.timer_count > limits.max_timers
        {
            return Err(DbError::BackpressureFail(
                "process function managed state or timer budget exceeded".into(),
            ));
        }
        Ok(())
    }

    /// The bytes of state that the function may hold beside its waiting rows.
    pub(super) fn state_byte_limit(&self) -> usize {
        let budget = self
            .graph_budget
            .saturating_sub(self.charged_waiting_bytes());
        self.descriptor.limits.max_state_bytes.min(budget)
    }

    fn changed_value<'a>(&self, change: &KeyChange, state: Option<&'a Rows>) -> Option<&'a [u8]> {
        let row = state?.row(change.state_row?);
        Some(self.state_codec.value(row.data()))
    }

    fn commit_changes(
        &mut self,
        call: OpenCall,
        staged: StagedChanges,
        output: &mut StepOutput,
    ) -> Result<(), DbError> {
        if let Some(StagedOutput { rows, size }) = staged.output {
            output.main.append(rows, size)?;
        }
        for (index, StagedOutput { rows, size }) in staged.named_outputs {
            output.named[index].append(rows, size)?;
        }
        self.state_bytes = staged.state_bytes;
        self.key_count = staged.key_count;
        self.timer_count = staged.timer_count;
        if let Some(skipped) = staged.skipped {
            self.count_skipped_records(&skipped);
            if let Some(letters) = skipped.dead_letters {
                output.append_dead_letters(letters)?;
            }
        }
        for (index, (open, change)) in call.keys.into_iter().zip(staged.keys).enumerate() {
            if let Some(timers) = &change.timers {
                self.index_timers(&open, timers);
            }
            let value = self.changed_value(&change, staged.state.as_ref());
            let mut entry = match self.vnodes[open.vnode].state.entry(open.key) {
                Entry::Occupied(entry) => entry,
                Entry::Vacant(entry) => entry.insert_entry(KeyState::default()),
            };
            let state = entry.get_mut();
            if let Some(value) = value {
                state.replace_value(value);
            }
            if let Some(timers) = change.timers {
                state.timers = timers;
            }
            if state.is_empty() {
                let (key, state) = entry.remove_entry();
                if let Some(expiry) = state.expiry {
                    self.expiry_checks.remove(&expiry.check(key));
                }
                continue;
            }
            let latest_row_us = call.latest_rows.get(index).copied();
            if let (Some(ttl_us), Some(latest_row_us)) = (self.state_ttl_us, latest_row_us) {
                if let Some(expiry) = &mut state.expiry {
                    expiry.latest_row_us = latest_row_us;
                } else {
                    let expiry = KeyExpiry::new(latest_row_us, ttl_us);
                    state.expiry = Some(expiry);
                    self.expiry_checks.insert(expiry.check(entry.key().clone()));
                }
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

fn check_schema(what: &str, rows: &RecordBatch, expected: &Schema) -> Result<(), DbError> {
    let returned = rows.schema_ref();
    if returned.as_ref() == expected {
        return Ok(());
    }
    let mut columns = returned.fields().iter().zip(expected.fields());
    let difference = match columns.find(|(returned, expected)| returned != expected) {
        Some((returned, expected)) => format!("column {returned} instead of {expected}"),
        None => format!(
            "{} columns instead of {}, or schema metadata",
            returned.fields().len(),
            expected.fields().len()
        ),
    };
    Err(DbError::InvalidOperation(format!(
        "process function returned {what} rows with {difference}"
    )))
}
