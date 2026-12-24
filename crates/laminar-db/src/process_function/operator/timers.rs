//! Event-time timers: the due index, callbacks and the rules for setting them.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;

use arrow::array::RecordBatch;

use super::step_output::StepOutput;
use super::{KeyState, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::{ProcessActivation, ProcessCallback, TimerOperation};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct RegisteredTimer {
    pub(super) at_us: i64,
    pub(super) generation: u64,
}

impl RegisteredTimer {
    pub(super) fn due(self, key: Vec<u8>, name: String) -> DueTimer {
        DueTimer {
            at_us: self.at_us,
            key,
            name,
            generation: self.generation,
        }
    }
}

/// One registered timer in firing order.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DueTimer {
    pub(super) at_us: i64,
    pub(super) key: Vec<u8>,
    pub(super) name: String,
    pub(super) generation: u64,
}

/// One step's rows that a checkpoint's drain applies while timers are due. The due timers of their
/// own keys fire first, so no row overtakes a timer of its key.
pub(super) struct RowsBehindTimers {
    pub(super) rows: Vec<RecordBatch>,
    pub(super) frontier: InputFrontier,
    /// Keys whose timers may still be due.
    keys: VecDeque<Vec<u8>>,
}

impl ProcessFunctionOperator {
    /// Whether due timers fire before any row. A checkpoint's drain leaves them due, so that a long
    /// catch-up does not use up its time.
    pub(super) fn timers_go_first(&self) -> bool {
        self.has_due_timer() && !self.draining
    }

    /// Keep a step's rows back while timers of their keys are due.
    pub(super) fn hold_rows_behind_timers(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<(), DbError> {
        if input.is_empty() || !self.has_due_timer() {
            return Ok(());
        }
        let mut keys = BTreeSet::new();
        for batch in input {
            let keyed = self.key_input(batch)?;
            keys.extend(
                keyed
                    .on_time_rows(self.watermark_us)
                    .filter(|row| self.has_due_timer_of(row.key.data()))
                    .map(|row| row.key.data().to_vec()),
            );
        }
        if !keys.is_empty() {
            self.rows_behind_timers = Some(RowsBehindTimers {
                rows: input.to_vec(),
                frontier,
                keys: keys.into_iter().collect(),
            });
        }
        Ok(())
    }

    /// The rows that waited, once no timer of their keys is due.
    pub(super) fn release_rows_behind_timers(&mut self) -> Option<RowsBehindTimers> {
        self.rows_behind_timers
            .take_if(|waiting| waiting.keys.is_empty())
    }

    /// The next timer to fire, of a key that is not busy.
    pub(super) fn next_timer(&mut self, is_busy: impl Fn(&[u8]) -> bool) -> Option<DueTimer> {
        if let Some(mut waiting) = self.rows_behind_timers.take() {
            let timer = self.next_timer_ahead_of(&mut waiting, is_busy);
            self.rows_behind_timers = Some(waiting);
            return timer;
        }
        if self.draining {
            return None;
        }
        self.due
            .iter()
            .take_while(|timer| timer.at_us <= self.watermark_us)
            .find(|timer| !is_busy(&timer.key))
            .cloned()
    }

    /// Takes the keys in turn and forgets those that have no due timer left.
    fn next_timer_ahead_of(
        &self,
        waiting: &mut RowsBehindTimers,
        is_busy: impl Fn(&[u8]) -> bool,
    ) -> Option<DueTimer> {
        for _ in 0..waiting.keys.len() {
            let key = waiting.keys.pop_front()?;
            if is_busy(&key) {
                waiting.keys.push_back(key);
            } else if let Some(timer) = self.due_timer_of(&key) {
                waiting.keys.push_back(key);
                return Some(timer);
            }
        }
        None
    }

    fn has_due_timer_of(&self, key: &[u8]) -> bool {
        let mut timers = self.state_for(key).timers.values();
        timers.any(|timer| timer.at_us <= self.watermark_us)
    }

    fn due_timer_of(&self, key: &[u8]) -> Option<DueTimer> {
        self.state_for(key)
            .timers
            .iter()
            .filter(|(_, timer)| timer.at_us <= self.watermark_us)
            .min_by_key(|(name, timer)| (timer.at_us, *name))
            .map(|(name, timer)| timer.due(key.to_vec(), name.clone()))
    }

    pub(super) fn next_due_timer(&self) -> Option<&DueTimer> {
        self.due
            .first()
            .filter(|timer| timer.at_us <= self.watermark_us)
    }

    pub(super) fn has_due_timer(&self) -> bool {
        self.next_due_timer().is_some()
    }

    pub(super) fn timer_activation(&self, timer: DueTimer) -> Result<ProcessActivation, DbError> {
        let state = self.state_for(&timer.key);
        if state.timers.get(&timer.name).is_none_or(|registered| {
            registered.generation != timer.generation || registered.at_us != timer.at_us
        }) {
            return Err(DbError::StatefulOperatorPartialApply(
                "process timer index disagrees with managed state".into(),
            ));
        }
        Ok(ProcessActivation {
            id: self.next_activation_id,
            state: state.view(),
            key_text: state.key_text.clone(),
            key: Arc::from(timer.key),
            event_time_us: timer.at_us,
            callback: ProcessCallback::Timer { name: timer.name },
        })
    }

    pub(super) fn fire_due_timers(&mut self, output: &mut StepOutput) -> Result<(), DbError> {
        for _ in 0..self.descriptor.limits.max_timer_callbacks_per_step {
            let Some(timer) = self.next_timer(|_| false) else {
                break;
            };
            let activation = self.timer_activation(timer)?;
            self.accept_call(&mut [activation], output)?;
        }
        Ok(())
    }

    pub(super) fn apply_timer_operations(
        &self,
        activation: &ProcessActivation,
        state: &mut KeyState,
        operations: Vec<TimerOperation>,
        mut generation: u64,
    ) -> Result<u64, DbError> {
        for operation in operations {
            let name = match &operation {
                TimerOperation::Set { name, .. } | TimerOperation::Cancel { name } => name,
            };
            if !self
                .descriptor
                .timer_names
                .iter()
                .any(|declared| declared == name)
            {
                return Err(DbError::InvalidOperation(format!(
                    "process function used undeclared timer '{name}'"
                )));
            }
            match operation {
                TimerOperation::Set { name, at_us } => {
                    let at_us = self.timer_time(activation, at_us)?;
                    generation = generation.checked_add(1).ok_or_else(|| {
                        DbError::Pipeline("process timer generation exhausted".into())
                    })?;
                    state
                        .timers
                        .insert(name, RegisteredTimer { at_us, generation });
                }
                TimerOperation::Cancel { name } => {
                    state.timers.remove(&name);
                }
            }
        }
        Ok(generation)
    }

    fn timer_time(&self, activation: &ProcessActivation, at_us: i64) -> Result<i64, DbError> {
        match &activation.callback {
            // The operator has already published its watermark, so an earlier firing would emit
            // rows that are late downstream.
            ProcessCallback::Input(_) => Ok(at_us.max(self.watermark_us)),
            // Catching up over a gap must move forward, or one key could fire forever.
            ProcessCallback::Timer { name } if at_us <= activation.event_time_us => {
                Err(DbError::InvalidOperation(format!(
                    "process timer '{name}' set a timer that is not later than its own callback"
                )))
            }
            ProcessCallback::Timer { .. } => Ok(at_us),
        }
    }
}
