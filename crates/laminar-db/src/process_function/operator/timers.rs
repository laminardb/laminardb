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

/// Work of one key that waits for the watermark, in the order in which the operator does it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DueWork {
    pub(super) at_us: i64,
    pub(super) kind: DueKind,
    pub(super) key: Vec<u8>,
    /// Empty for waiting rows.
    pub(super) timer_name: String,
}

/// Rows come after the timers of the watermark that they arrived behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum DueKind {
    Timer,
    WaitingRows,
}

pub(super) fn timer_work<'a>(
    key: &'a [u8],
    timers: &'a KeyTimers,
) -> impl Iterator<Item = DueWork> + 'a {
    timers.iter().map(|(name, at_us)| DueWork {
        at_us: *at_us,
        kind: DueKind::Timer,
        key: key.to_vec(),
        timer_name: name.clone(),
    })
}

impl ProcessFunctionOperator {
    /// The timers to fire before any waiting row, at most one of each key: the callback of one may
    /// cancel the key's others.
    pub(super) fn next_timers(&self, limit: usize) -> Vec<DueWork> {
        self.first_due_of_each_key(limit)
            .take_while(|work| work.kind == DueKind::Timer)
            .cloned()
            .collect()
    }

    /// What each of the next `limit` keys has to do first. Nothing while due work is deferred.
    pub(super) fn first_due_of_each_key(&self, limit: usize) -> impl Iterator<Item = &DueWork> {
        let limit = if self.defers_due_work() { 0 } else { limit };
        let mut keys = FxHashSet::default();
        self.due
            .iter()
            .take_while(|work| work.at_us <= self.watermark_us)
            .filter(move |work| keys.insert(work.key.as_slice()))
            .take(limit)
    }

    pub(super) fn has_due_work_of(&self, key: &[u8]) -> bool {
        let keys = &self.vnodes[self.vnode_for(key)];
        let timers = keys.state.get(key).map(|state| &state.timers);
        let is_due = |at_us: &i64| *at_us <= self.watermark_us;
        timers.is_some_and(|timers| timers.values().any(is_due)) || keys.waiting.contains_key(key)
    }

    pub(super) fn has_due_work(&self) -> bool {
        self.next_due_work().is_some()
    }

    pub(super) fn next_due_work(&self) -> Option<&DueWork> {
        self.due
            .first()
            .filter(|work| work.at_us <= self.watermark_us)
    }

    /// The watermark that the output must not pass before the next due work is done.
    pub(super) fn due_work_hold_ms(&self) -> Option<i64> {
        self.next_due_work().map(|work| {
            let hold_us = match work.kind {
                // Below the row's own time, so that a timer downstream cannot fire ahead of it.
                DueKind::Timer => work.at_us.saturating_sub(1),
                DueKind::WaitingRows => work.at_us,
            };
            hold_us.div_euclid(1_000)
        })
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
            for timer in timer_work(&open.key, &state.timers) {
                self.due.remove(&timer);
            }
        }
        self.due.extend(timer_work(&open.key, timers));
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
