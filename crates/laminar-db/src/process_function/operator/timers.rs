//! Event-time timers: the due index, callbacks and the rules for setting them.

use std::sync::Arc;

use arrow::array::RecordBatch;
use serde::{Deserialize, Serialize};

use super::{KeyState, ProcessFunctionOperator};
use crate::error::DbError;
use crate::process_function::{ProcessActivation, ProcessCallback, TimerOperation};

#[derive(Clone, Copy, Deserialize, Serialize)]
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

impl ProcessFunctionOperator {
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

    pub(super) fn fire_due_timers(&mut self, output: &mut Vec<RecordBatch>) -> Result<(), DbError> {
        for _ in 0..self.descriptor.limits.max_timer_callbacks_per_step {
            let Some(timer) = self.next_due_timer().cloned() else {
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
