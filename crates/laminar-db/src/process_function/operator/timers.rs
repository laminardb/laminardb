//! Event-time timers: the due index, callbacks and the rules for setting them.

use std::collections::BTreeMap;

use rustc_hash::FxHashSet;

use super::open_call::{OpenCall, OpenKey};
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{ProcessCall, TimerChange, TimerOperation};

/// The firing time of each timer that a key has set.
pub(super) type KeyTimers = BTreeMap<String, i64>;

/// One registered timer in firing order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DueTimer {
    pub(super) at_us: i64,
    pub(super) key: Vec<u8>,
    pub(super) name: String,
}

pub(super) fn due_timers<'a>(
    key: &'a [u8],
    timers: &'a KeyTimers,
) -> impl Iterator<Item = DueTimer> + 'a {
    timers.iter().map(|(name, at_us)| DueTimer {
        at_us: *at_us,
        key: key.to_vec(),
        name: name.clone(),
    })
}

pub(super) fn has_timer_by(timers: &KeyTimers, at_us: i64) -> bool {
    timers.values().any(|at| *at <= at_us)
}

impl ProcessFunctionOperator {
    /// The timers to fire next, at most one of each key: the callback of one may cancel the key's
    /// others. None while due work is deferred.
    pub(super) fn next_timers(&self, limit: usize) -> Vec<DueTimer> {
        if self.defers_due_work() {
            return Vec::new();
        }
        let mut keys = FxHashSet::default();
        self.due
            .iter()
            .take_while(|timer| timer.at_us <= self.watermark_us)
            .filter(|timer| keys.insert(timer.key.as_slice()))
            .take(limit)
            .filter(|timer| !self.has_rows_before(timer))
            .cloned()
            .collect()
    }

    pub(super) fn next_due_timer(&self) -> Option<&DueTimer> {
        self.due
            .first()
            .filter(|timer| timer.at_us <= self.watermark_us)
    }

    pub(super) fn fire_due_timers(&mut self, output: &mut StepOutput) -> Result<(), DbError> {
        let limits = self.descriptor.limits;
        let mut callbacks_left = limits.max_timer_callbacks_per_step;
        while callbacks_left > 0 {
            let timers = self.next_timers(callbacks_left.min(limits.max_batch_rows));
            if timers.is_empty() {
                break;
            }
            callbacks_left -= timers.len();
            let open = self.open_timers(timers)?;
            self.run_native(open, output)?;
        }
        Ok(())
    }

    /// Replace the timers of a key in the due index.
    pub(super) fn index_timers(&mut self, open: &OpenKey, timers: &KeyTimers) {
        if let Some(state) = self.vnodes[open.vnode].state.get(&open.key) {
            for timer in due_timers(&open.key, &state.timers) {
                self.due.remove(&timer);
            }
        }
        self.due.extend(due_timers(&open.key, timers));
        self.index_ready_key(open, timers);
    }

    /// Apply one timer change to a copy of its key's timers.
    pub(super) fn change_timer(
        &self,
        open: &OpenCall,
        change: TimerChange,
        timers: &mut KeyTimers,
    ) -> Result<(), DbError> {
        if !self.descriptor.timer_names.contains(&change.name) {
            return Err(DbError::InvalidOperation(format!(
                "process function used undeclared timer '{}'",
                change.name
            )));
        }
        match change.operation {
            TimerOperation::Set { at_us } => {
                let event_time_us = open.event_times[change.activation as usize];
                let at_us = match &open.call {
                    // The operator has already published this watermark, so an earlier firing would
                    // emit rows that are late downstream.
                    ProcessCall::Rows(_) => at_us.max(open.watermark_us),
                    // Catching up over a gap must move forward, or one key could fire forever.
                    ProcessCall::Timers(_) if at_us <= event_time_us => {
                        return Err(DbError::InvalidOperation(format!(
                            "process timer '{}' is not later than the timer that set it",
                            change.name
                        )))
                    }
                    ProcessCall::Timers(_) => at_us,
                };
                timers.insert(change.name, at_us);
            }
            TimerOperation::Cancel => {
                timers.remove(&change.name);
            }
        }
        Ok(())
    }
}
