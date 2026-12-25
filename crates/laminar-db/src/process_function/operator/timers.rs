//! Event-time timers: the due index, callbacks and the rules for setting them.

use std::collections::{BTreeMap, BTreeSet};

use rustc_hash::FxHashSet;

use super::open_call::{OpenCall, OpenKey, StepRows};
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::{ProcessCall, TimerChange, TimerOperation};

/// The firing time of each timer that a key has set.
pub(super) type KeyTimers = BTreeMap<String, i64>;

/// One registered timer in firing order.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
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

/// One step's rows that a checkpoint's drain applies while timers are due. The due timers of their
/// own keys fire first, so no row overtakes a timer of its key.
pub(super) struct RowsBehindTimers {
    pub(super) rows: StepRows,
    pub(super) frontier: InputFrontier,
    /// Keys whose timers may still be due.
    keys: BTreeSet<Vec<u8>>,
}

impl ProcessFunctionOperator {
    /// Whether due timers fire before any row. A checkpoint's drain leaves them due, so that a long
    /// catch-up does not use up its time.
    pub(super) fn timers_go_first(&self) -> bool {
        self.has_due_timer() && !self.draining
    }

    /// Returns a step's rows, or keeps them back while timers of their keys are due.
    pub(super) fn hold_rows_behind_timers(
        &mut self,
        rows: Option<StepRows>,
        frontier: InputFrontier,
    ) -> Option<StepRows> {
        let rows = rows?;
        if !self.has_due_timer() {
            return Some(rows);
        }
        let keys = rows
            .keys
            .iter()
            .filter(|key| self.has_due_timer_of(key.data()))
            .map(|key| key.data().to_vec())
            .collect::<BTreeSet<_>>();
        if keys.is_empty() {
            return Some(rows);
        }
        self.rows_behind_timers = Some(RowsBehindTimers {
            rows,
            frontier,
            keys,
        });
        None
    }

    /// The rows that waited, once no timer of their keys is due.
    pub(super) fn release_rows_behind_timers(&mut self) -> Option<RowsBehindTimers> {
        let mut waiting = self.rows_behind_timers.take()?;
        waiting.keys.retain(|key| self.has_due_timer_of(key));
        if waiting.keys.is_empty() {
            return Some(waiting);
        }
        self.rows_behind_timers = Some(waiting);
        None
    }

    /// The timers to fire next, at most one of each key: the callback of one may cancel the key's
    /// others.
    pub(super) fn next_timers(&self, limit: usize) -> Vec<DueTimer> {
        if let Some(waiting) = &self.rows_behind_timers {
            return waiting
                .keys
                .iter()
                .filter_map(|key| self.due_timer_of(key))
                .take(limit)
                .collect();
        }
        if self.draining {
            return Vec::new();
        }
        let mut keys = FxHashSet::default();
        self.due
            .iter()
            .take_while(|timer| timer.at_us <= self.watermark_us)
            .filter(|timer| keys.insert(timer.key.as_slice()))
            .take(limit)
            .cloned()
            .collect()
    }

    fn has_due_timer_of(&self, key: &[u8]) -> bool {
        let mut timers = self.state_for(key).timers.values();
        timers.any(|at_us| *at_us <= self.watermark_us)
    }

    fn due_timer_of(&self, key: &[u8]) -> Option<DueTimer> {
        self.state_for(key)
            .timers
            .iter()
            .map(|(name, at_us)| (*at_us, name))
            .filter(|(at_us, _)| *at_us <= self.watermark_us)
            .min()
            .map(|(at_us, name)| DueTimer {
                at_us,
                key: key.to_vec(),
                name: name.clone(),
            })
    }

    pub(super) fn next_due_timer(&self) -> Option<&DueTimer> {
        self.due
            .first()
            .filter(|timer| timer.at_us <= self.watermark_us)
    }

    pub(super) fn has_due_timer(&self) -> bool {
        self.next_due_timer().is_some()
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
        if let Some(state) = self.state[open.vnode].get(&open.key) {
            for timer in due_timers(&open.key, &state.timers) {
                self.due.remove(&timer);
            }
        }
        self.due.extend(due_timers(&open.key, timers));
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
                    // The operator has already published its watermark, so an earlier firing would
                    // emit rows that are late downstream.
                    ProcessCall::Rows(_) => at_us.max(self.watermark_us),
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
