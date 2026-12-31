//! Timers: the index of due ones, callbacks and the rules for setting them.

use std::collections::BTreeMap;
use std::ops::Range;

use rustc_hash::FxHashSet;

use super::expiry::EXPIRY_CHECKS_PER_STEP;
use super::open_call::{OpenCall, OpenKey, StepRows};
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{ProcessCall, TimerChange, TimerOperation};

/// The clock that a timer waits for. The list that declares its name decides.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum TimerClock {
    /// The watermark. A due timer goes before new rows of its key, and holds back the output.
    EventTime,
    /// The wall clock. A due timer goes before new rows of its key. Without such rows it holds back
    /// nothing.
    ProcessingTime,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SetTimer {
    pub(super) clock: TimerClock,
    pub(super) at_us: i64,
}

/// The timers that a key has set, by name.
pub(super) type KeyTimers = BTreeMap<String, SetTimer>;

pub(super) fn has_event_timer_by(timers: &KeyTimers, at_us: i64) -> bool {
    let mut timers = timers.values();
    timers.any(|timer| timer.clock == TimerClock::EventTime && timer.at_us <= at_us)
}

/// One registered timer. The order is that of firing, one clock after the other.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DueTimer {
    pub(super) clock: TimerClock,
    pub(super) at_us: i64,
    pub(super) key: Vec<u8>,
    pub(super) name: String,
}

pub(super) fn due_timers<'a>(
    key: &'a [u8],
    timers: &'a KeyTimers,
) -> impl Iterator<Item = DueTimer> + 'a {
    timers
        .iter()
        .map(|(name, timer)| due_timer(key, name, *timer))
}

fn due_timer(key: &[u8], name: &str, timer: SetTimer) -> DueTimer {
    DueTimer {
        clock: timer.clock,
        at_us: timer.at_us,
        key: key.to_vec(),
        name: name.into(),
    }
}

impl ProcessFunctionOperator {
    /// The timers of one clock to fire next, at most one of each key: the callback of one may cancel
    /// the key's others.
    pub(super) fn next_timers(&mut self, clock: TimerClock, limit: usize) -> Vec<DueTimer> {
        let Some(ttl_us) = self.state_ttl_us else {
            return self.due_timers(clock, limit);
        };
        let mut checked = 0;
        while checked < EXPIRY_CHECKS_PER_STEP {
            let due = self.due_timers(clock, limit);
            if due.is_empty() {
                break;
            }
            checked += due.len();
            let live = self.drop_timers_of_expired_keys(due, ttl_us);
            if !live.is_empty() {
                return live;
            }
        }
        Vec::new()
    }

    fn due_timers(&self, clock: TimerClock, limit: usize) -> Vec<DueTimer> {
        let due_by_us = match clock {
            TimerClock::EventTime => (!self.defers_due_work()).then_some(self.watermark_us),
            // In a checkpoint's drain, only `due_timers_before` fires these.
            TimerClock::ProcessingTime => self
                .step_time_us
                .filter(|_| self.has_watermark() && !self.draining),
        };
        let Some(due_by_us) = due_by_us else {
            return Vec::new();
        };
        let mut keys = FxHashSet::default();
        self.timers_of(clock)
            .take_while(|timer| timer.at_us <= due_by_us)
            .filter(|timer| keys.insert(timer.key.as_slice()))
            // PERF: before the next filter, or each step of a catch-up looks through all blocked keys.
            .take(limit)
            .filter(|timer| match clock {
                TimerClock::EventTime => !self.has_rows_before(timer),
                TimerClock::ProcessingTime => !self.has_due_event_time_work(&timer.key),
            })
            .cloned()
            .collect()
    }

    fn timers_of(&self, clock: TimerClock) -> impl Iterator<Item = &DueTimer> {
        let first = DueTimer {
            clock,
            at_us: i64::MIN,
            key: Vec::new(),
            name: String::new(),
        };
        let timers = self.timers.range(first..);
        timers.take_while(move |timer| timer.clock == clock)
    }

    pub(super) fn next_due_event_timer(&self) -> Option<&DueTimer> {
        self.first_event_timer_by(self.watermark_us)
    }

    pub(super) fn first_event_timer_by(&self, watermark_us: i64) -> Option<&DueTimer> {
        let first = self.timers.first()?;
        (first.clock == TimerClock::EventTime && first.at_us <= watermark_us).then_some(first)
    }

    /// Processing-time timers wait for a watermark, the event time of what they write.
    fn has_watermark(&self) -> bool {
        self.watermark_us != i64::MIN
    }

    /// Whether a processing-time timer is due, also if a drain has to leave it: without input, nothing
    /// else starts the next cycle after the checkpoint.
    pub(super) fn has_due_processing_timer(&self) -> bool {
        let first = self.timers_of(TimerClock::ProcessingTime).next();
        first.is_some_and(|timer| self.has_watermark() && timer.at_us <= self.clock.now_us())
    }

    /// The due processing-time timers of the keys that `rows` has, key after key, those of a key in firing
    /// order. They go before these rows, also in a drain, because the rows could otherwise put them off
    /// for ever. Rows that waited arrived behind an earlier watermark and go before such timers.
    pub(super) fn due_timers_before(
        &mut self,
        step: &StepRows,
        rows: Range<usize>,
    ) -> Vec<DueTimer> {
        let Some(now_us) = self.step_time_us else {
            return Vec::new();
        };
        let first = self.timers_of(TimerClock::ProcessingTime).next();
        if first.is_none_or(|timer| timer.at_us > now_us)
            || !self.has_watermark()
            || step
                .waited_behind_us
                .is_some_and(|behind_us| behind_us < self.watermark_us)
        {
            return Vec::new();
        }
        let mut keys = FxHashSet::default();
        let mut timers = Vec::new();
        for key in rows.map(|row| step.keys.row(row).data()) {
            if !keys.insert(key) {
                continue;
            }
            let Some(state) = self.vnodes[self.vnode_for(key)].state.get(key) else {
                continue;
            };
            let first_of_key = timers.len();
            for (name, timer) in &state.timers {
                if timer.clock == TimerClock::ProcessingTime && timer.at_us <= now_us {
                    timers.push(due_timer(key, name, *timer));
                }
            }
            timers[first_of_key..].sort_unstable();
        }
        match self.state_ttl_us {
            Some(ttl_us) => self.drop_timers_of_expired_keys(timers, ttl_us),
            None => timers,
        }
    }

    /// Take the first timer of each key out of `timers`, and those that are no longer set: a callback
    /// can change the key's others, and an expired key has none.
    pub(super) fn take_first_of_keys(&self, timers: &mut Vec<DueTimer>) -> Vec<DueTimer> {
        let mut first_of_keys: Vec<DueTimer> = Vec::new();
        timers.retain(|timer| {
            if first_of_keys
                .last()
                .is_some_and(|last| last.key == timer.key)
            {
                return true;
            }
            if self.is_set(timer) {
                first_of_keys.push(timer.clone());
            }
            false
        });
        first_of_keys
    }

    fn is_set(&self, timer: &DueTimer) -> bool {
        let state = self.vnodes[self.vnode_for(&timer.key)]
            .state
            .get(&timer.key);
        state.is_some_and(|state| {
            state.timers.get(&timer.name)
                == Some(&SetTimer {
                    clock: timer.clock,
                    at_us: timer.at_us,
                })
        })
    }

    /// Fire due timers of both clocks. Each clock has its own limit, so that neither starves.
    pub(super) fn fire_due_timers(&mut self, output: &mut StepOutput) -> Result<(), DbError> {
        let limits = self.descriptor.limits;
        for clock in [TimerClock::EventTime, TimerClock::ProcessingTime] {
            let mut callbacks_left = limits.max_timer_callbacks_per_step;
            while callbacks_left > 0 {
                let timers = self.next_timers(clock, callbacks_left.min(limits.max_batch_rows));
                if timers.is_empty() {
                    break;
                }
                callbacks_left -= timers.len();
                let open = self.open_timers(clock, timers, self.step_time_us)?;
                self.run_native(open, output)?;
            }
        }
        Ok(())
    }

    /// Replace the timers of a key in the index.
    pub(super) fn index_timers(&mut self, open: &OpenKey, timers: &KeyTimers) {
        if let Some(state) = self.vnodes[open.vnode].state.get(&open.key) {
            for timer in due_timers(&open.key, &state.timers) {
                self.timers.remove(&timer);
            }
        }
        self.timers.extend(due_timers(&open.key, timers));
        self.index_ready_key(open, timers);
    }

    /// The clock of a declared timer.
    pub(super) fn timer_clock(&self, name: &str) -> Option<TimerClock> {
        let is_in = |names: &[String]| names.iter().any(|declared| declared == name);
        if is_in(&self.descriptor.timer_names) {
            Some(TimerClock::EventTime)
        } else if is_in(&self.descriptor.processing_time_timer_names) {
            Some(TimerClock::ProcessingTime)
        } else {
            None
        }
    }

    /// Apply one timer change to a copy of its key's timers.
    pub(super) fn change_timer(
        &self,
        open: &OpenCall,
        change: TimerChange,
        timers: &mut KeyTimers,
    ) -> Result<(), DbError> {
        let Some(clock) = self.timer_clock(&change.name) else {
            return Err(DbError::InvalidOperation(format!(
                "process function used undeclared timer '{}'",
                change.name
            )));
        };
        match change.operation {
            TimerOperation::Set { at_us } => {
                let at_us = match (&open.call, clock) {
                    // Catching up over a gap must move forward, or one key could fire forever.
                    (ProcessCall::Timers(fired), _) if open.fired_by == Some(clock) => {
                        if at_us <= fired.times.value(change.activation as usize) {
                            return Err(DbError::InvalidOperation(format!(
                                "process timer '{}' is not later than the timer that set it",
                                change.name
                            )));
                        }
                        at_us
                    }
                    // The output of the key has already reached this watermark, so an earlier firing
                    // would emit rows that are late downstream.
                    (_, TimerClock::EventTime) => {
                        let vnode = open.keys[open.key_index(change.activation as usize)].vnode;
                        let reached_us = open.waited_behind_us;
                        at_us.max(reached_us.unwrap_or_else(|| self.key_watermark_us(vnode)))
                    }
                    (_, TimerClock::ProcessingTime) => at_us,
                };
                timers.insert(change.name, SetTimer { clock, at_us });
            }
            TimerOperation::Cancel => {
                timers.remove(&change.name);
            }
        }
        Ok(())
    }
}
