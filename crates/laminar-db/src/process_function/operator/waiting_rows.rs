//! Rows that a checkpoint's drain took while timers of their keys were due. They are part of the
//! state until those timers have fired.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};

use arrow::array::BooleanArray;
use arrow::compute::{filter_record_batch, not};

use super::input::input_error;
use super::keyed_state::{VnodeKeys, KEY_CHARGE};
use super::open_call::{OpenKey, StepRows};
use super::timers::{has_event_timer_by, DueTimer, KeyTimers};
use super::{ProcessFunctionOperator, NO_STATE};
use crate::error::DbError;

/// The queue entry of a row, and its share of the columns that a checkpoint frame holds.
pub(super) const WAITING_ROW_CHARGE: usize = 48;

/// Rows may take the free state budget divided by this before a drain works them off.
const DEFERRED_DIVISOR: usize = 4;

/// A cut may hold the budget divided by this, which leaves the state room to grow.
const CUT_DIVISOR: usize = 2;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct WaitingRow {
    /// The watermark that the row arrived behind. The timers of its key up to there fire first.
    pub(super) behind_us: i64,
    /// The input columns in Arrow's row format.
    pub(super) columns: Vec<u8>,
}

/// The waiting rows of one vnode by encoded key, in arrival order.
pub(super) type VnodeWaitingRows = BTreeMap<Vec<u8>, VecDeque<WaitingRow>>;

/// How many waiting rows arrived behind each watermark.
#[derive(Clone, Debug, Default)]
pub(super) struct ArrivalWatermarks(BTreeMap<i64, usize>);

impl ArrivalWatermarks {
    pub(super) fn of(waiting: &VnodeWaitingRows) -> Self {
        let mut arrivals = Self::default();
        for row in waiting.values().flatten() {
            arrivals.add(row.behind_us, 1);
        }
        arrivals
    }

    fn add(&mut self, behind_us: i64, rows: usize) {
        *self.0.entry(behind_us).or_default() += rows;
    }

    fn remove(&mut self, behind_us: i64, rows: usize) {
        if let Entry::Occupied(mut count) = self.0.entry(behind_us) {
            *count.get_mut() -= rows;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }

    pub(super) fn add_all(&mut self, other: Self) {
        for (behind_us, rows) in other.0 {
            self.add(behind_us, rows);
        }
    }

    #[cfg(feature = "cluster")]
    pub(super) fn remove_all(&mut self, other: Self) {
        for (behind_us, rows) in other.0 {
            self.remove(behind_us, rows);
        }
    }

    fn lowest(&self) -> Option<i64> {
        self.0.first_key_value().map(|(behind_us, _)| *behind_us)
    }
}

/// A key whose oldest waiting rows go next, because no timer of the key comes before them.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ReadyKey {
    pub(super) behind_us: i64,
    pub(super) key: Vec<u8>,
}

/// The index entry of a key with waiting rows, unless one of its timers comes before them.
pub(super) fn ready_key(
    key: &[u8],
    rows: &VecDeque<WaitingRow>,
    timers: &KeyTimers,
) -> Option<ReadyKey> {
    let behind_us = rows.front()?.behind_us;
    (!has_event_timer_by(timers, behind_us)).then(|| ReadyKey {
        behind_us,
        key: key.to_vec(),
    })
}

impl ProcessFunctionOperator {
    /// Whether due event-time timers or waiting rows go before any new row.
    pub(super) fn due_work_goes_first(&self) -> bool {
        self.has_due_work() && !self.defers_due_work()
    }

    pub(super) fn has_due_work(&self) -> bool {
        self.next_due_event_timer().is_some() || !self.ready_keys.is_empty()
    }

    /// Whether a checkpoint's drain leaves due work for later, so that a long catch-up does not use
    /// up its time. Every checkpoint of the catch-up can add rows, so there is a limit.
    pub(super) fn defers_due_work(&self) -> bool {
        self.draining && self.waiting_bytes <= self.waiting_room / DEFERRED_DIVISOR
    }

    /// Whether the drain must apply waiting rows before the cut. One more step of rows can take them
    /// above any limit.
    pub(super) fn must_apply_rows_before_cut(&self) -> bool {
        self.draining && self.waiting_bytes > self.waiting_room / CUT_DIVISOR && self.has_due_work()
    }

    /// What waiting rows count against the state budget. Rows that the drain applies before the cut
    /// are work in hand, like those of any other step.
    pub(super) fn charged_waiting_bytes(&self) -> usize {
        if self.must_apply_rows_before_cut() {
            self.waiting_room / CUT_DIVISOR
        } else {
            self.waiting_bytes
        }
    }

    /// The watermark that the output must not pass while timers are due or rows wait.
    pub(super) fn due_work_hold_ms(&self) -> Option<i64> {
        // Below a timer's own time, so that a timer downstream cannot fire ahead of its output.
        let timer = self
            .next_due_event_timer()
            .map(|timer| timer.at_us.saturating_sub(1));
        let hold_us = timer.into_iter().chain(self.arrivals.lowest()).min();
        hold_us.map(|at_us| at_us.div_euclid(1_000))
    }

    /// Whether waiting rows of the timer's key go before it, when it is the key's first timer.
    pub(super) fn has_rows_before(&self, timer: &DueTimer) -> bool {
        // PERF: hash the key only while a key is ready.
        !self.ready_keys.is_empty()
            && self.vnodes[self.vnode_for(&timer.key)]
                .waiting
                .get(&timer.key)
                .and_then(VecDeque::front)
                .is_some_and(|row| row.behind_us < timer.at_us)
    }

    /// Whether some key can have due event-time timers or waiting rows.
    fn may_block_rows(&self) -> bool {
        self.waiting_bytes != 0 || self.next_due_event_timer().is_some() || self.has_keys_ahead()
    }

    /// Whether a key has event-time timers or waiting rows that go before its new rows.
    fn blocks_rows(&self, key: &[u8]) -> bool {
        // PERF: hash the key only while some key has such work.
        if !self.may_block_rows() {
            return false;
        }
        let vnode = self.vnode_for(key);
        let VnodeKeys { state, waiting, .. } = &self.vnodes[vnode];
        let timers = state.get(key).map(|state| &state.timers);
        waiting.contains_key(key)
            || timers.is_some_and(|timers| has_event_timer_by(timers, self.key_watermark_us(vnode)))
    }

    /// Whether a key has due event-time timers or ready rows, which go before its processing-time
    /// timers. Those of a key that is ahead do not wait until this node has caught up.
    pub(super) fn has_due_event_time_work(&self, key: &[u8]) -> bool {
        // PERF: hash the key only while some key has such work.
        if !self.has_due_work() {
            return false;
        }
        let VnodeKeys { state, waiting, .. } = &self.vnodes[self.vnode_for(key)];
        let timers = &state.get(key).unwrap_or(&NO_STATE).timers;
        let next_row = waiting.get(key).and_then(VecDeque::front);
        has_event_timer_by(timers, self.watermark_us)
            || next_row.is_some_and(|row| !has_event_timer_by(timers, row.behind_us))
    }

    /// Update the index of ready keys for a key whose timers become `timers`.
    pub(super) fn index_ready_key(&mut self, open: &OpenKey, timers: &KeyTimers) {
        let waiting = &self.vnodes[open.vnode].waiting;
        let Some(front) = waiting.get(&open.key).and_then(VecDeque::front) else {
            return;
        };
        let ready = ReadyKey {
            behind_us: front.behind_us,
            key: open.key.clone(),
        };
        if has_event_timer_by(timers, front.behind_us) {
            self.ready_keys.remove(&ready);
        } else {
            self.ready_keys.insert(ready);
        }
    }

    /// Keep the rows that due timers or older rows of their keys come before, and return the others.
    pub(super) fn keep_blocked_rows(
        &mut self,
        step: StepRows,
    ) -> Result<Option<StepRows>, DbError> {
        if !self.may_block_rows() {
            return Ok(Some(step));
        }
        let waits = step
            .keys
            .iter()
            .map(|key| Some(self.blocks_rows(key.data())))
            .collect::<BooleanArray>();
        if waits.true_count() == 0 {
            return Ok(Some(step));
        }
        self.keep_waiting(&step, &waits)?;
        if waits.false_count() == 0 {
            return Ok(None);
        }
        let rest = not(&waits)
            .and_then(|applies| filter_record_batch(&step.rows, &applies))
            .map_err(|error| input_error(&error))?;
        self.step_rows(rest, step.waited_behind_us).map(Some)
    }

    fn keep_waiting(&mut self, step: &StepRows, waits: &BooleanArray) -> Result<(), DbError> {
        let keys = waits.values().set_indices().map(|row| step.keys.row(row));
        let rows = filter_record_batch(&step.rows, waits)
            .and_then(|rows| self.input_codec.encode(&rows))
            .map_err(|error| input_error(&error))?;
        for (key, columns) in keys.zip(&rows) {
            let key = key.data();
            let vnode = self.vnode_for(key);
            let row = WaitingRow {
                behind_us: self.key_watermark_us(vnode),
                columns: columns.data().to_vec(),
            };
            self.arrivals.add(row.behind_us, 1);
            self.waiting_bytes += self.waiting_row_charge(&row);
            let waiting = &mut self.vnodes[vnode].waiting;
            if let Some(rows) = waiting.get_mut(key) {
                rows.push_back(row);
                continue;
            }
            // Not ready yet: a due timer of the key comes first.
            self.waiting_bytes += waiting_key_charge(key);
            waiting.insert(key.to_vec(), VecDeque::from([row]));
        }
        Ok(())
    }

    /// The oldest rows that are ready, as one step. None while due work is deferred.
    pub(super) fn release_waiting_rows(&mut self) -> Result<Option<StepRows>, DbError> {
        if self.defers_due_work() {
            return Ok(None);
        }
        // Rows that waited share one watermark in a step. It bounds the timers that they set.
        let Some(watermark_us) = self.ready_keys.first().map(|ready| ready.behind_us) else {
            return Ok(None);
        };
        let mut released = Vec::new();
        let mut bytes_left = self.descriptor.limits.max_input_bytes;
        while let Some(ready) = self.ready_keys.pop_first() {
            if ready.behind_us != watermark_us {
                self.ready_keys.insert(ready);
                break;
            }
            if !self.release_rows_of(ready, &mut released, &mut bytes_left) {
                break;
            }
        }
        self.arrivals.remove(watermark_us, released.len());
        let rows = self
            .input_codec
            .columns(released.iter().map(|row| row.columns.as_slice()))
            .map_err(|error| input_error(&error))?;
        self.step_rows(rows, Some(watermark_us)).map(Some)
    }

    /// Take the rows of one key that arrived behind the same watermark. Returns `false` when they
    /// do not all fit into the step.
    fn release_rows_of(
        &mut self,
        ready: ReadyKey,
        released: &mut Vec<WaitingRow>,
        bytes_left: &mut usize,
    ) -> bool {
        let ReadyKey { behind_us, key } = ready;
        let vnode = self.vnode_for(&key);
        let Some(mut rows) = self.vnodes[vnode].waiting.remove(&key) else {
            return true;
        };
        while let Some(row) = rows.pop_front_if(|row| {
            row.behind_us == behind_us
                && released.len() < self.descriptor.limits.max_input_rows
                && (released.is_empty() || self.waiting_row_charge(row) <= *bytes_left)
        }) {
            let charge = self.waiting_row_charge(&row);
            *bytes_left = bytes_left.saturating_sub(charge);
            self.waiting_bytes -= charge;
            released.push(row);
        }
        let is_complete = rows.front().is_none_or(|row| row.behind_us != behind_us);
        if rows.is_empty() {
            self.waiting_bytes -= waiting_key_charge(&key);
        } else {
            let state = self.vnodes[vnode].state.get(&key).unwrap_or(&NO_STATE);
            self.ready_keys
                .extend(ready_key(&key, &rows, &state.timers));
            self.vnodes[vnode].waiting.insert(key, rows);
        }
        is_complete
    }

    /// What the waiting rows of one vnode count against the state budget.
    pub(super) fn waiting_charge(&self, waiting: &VnodeWaitingRows) -> usize {
        waiting
            .iter()
            .map(|(key, rows)| {
                let rows = rows.iter().map(|row| self.waiting_row_charge(row));
                waiting_key_charge(key) + rows.sum::<usize>()
            })
            .sum()
    }

    fn waiting_row_charge(&self, row: &WaitingRow) -> usize {
        self.waiting_row_overhead + row.columns.len()
    }
}

fn waiting_key_charge(key: &[u8]) -> usize {
    KEY_CHARGE + key.len()
}
