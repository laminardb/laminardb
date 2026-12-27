//! Rows that a checkpoint's drain took while timers of their keys were due. They are part of the
//! state until those timers have fired.

use std::collections::{BTreeMap, VecDeque};

use arrow::array::BooleanArray;
use arrow::compute::{filter_record_batch, not};

use super::input::input_error;
use super::keyed_state::KEY_CHARGE;
use super::open_call::StepRows;
use super::timers::{DueKind, DueWork};
use super::ProcessFunctionOperator;
use crate::error::DbError;

/// The queue entry of a row, and its share of the columns that a checkpoint frame holds.
pub(super) const WAITING_ROW_CHARGE: usize = 48;

/// The part of the pipeline's free state budget that rows may take before a drain works them off.
pub(super) const WAITING_BUDGET_DIVISOR: usize = 4;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct WaitingRow {
    /// The watermark that the row arrived behind. The timers of its key up to there fire first.
    pub(super) behind_us: i64,
    /// The input columns in Arrow's row format.
    pub(super) columns: Vec<u8>,
}

/// The waiting rows of one vnode by encoded key, in arrival order.
pub(super) type VnodeWaitingRows = BTreeMap<Vec<u8>, VecDeque<WaitingRow>>;

/// The due work of a key whose first waiting row arrived behind `behind_us`.
pub(super) fn waiting_work(key: &[u8], behind_us: i64, watermark_us: i64) -> DueWork {
    DueWork {
        // A move of vnodes can lower the watermark, and the row must not wait for it to come back.
        at_us: behind_us.min(watermark_us),
        kind: DueKind::WaitingRows,
        key: key.to_vec(),
        timer_name: String::new(),
    }
}

impl ProcessFunctionOperator {
    /// Whether due timers and waiting rows go before any new row.
    pub(super) fn due_work_goes_first(&self) -> bool {
        self.has_due_work() && !self.defers_due_work()
    }

    /// Whether a checkpoint's drain leaves due work for later, so that a long catch-up does not use
    /// up its time. Every checkpoint of the catch-up can add rows, so there is a limit.
    pub(super) fn defers_due_work(&self) -> bool {
        self.draining && self.waiting_bytes <= self.max_waiting_bytes
    }

    /// Keep the rows whose keys have due work, and return the others.
    pub(super) fn keep_rows_behind_timers(
        &mut self,
        step: StepRows,
    ) -> Result<Option<StepRows>, DbError> {
        if !self.has_due_work() {
            return Ok(Some(step));
        }
        let waits = step
            .keys
            .iter()
            .map(|key| Some(self.has_due_work_of(key.data())))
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
        self.step_rows(rest, step.watermark_us).map(Some)
    }

    fn keep_waiting(&mut self, step: &StepRows, waits: &BooleanArray) -> Result<(), DbError> {
        let keys = waits.values().set_indices().map(|row| step.keys.row(row));
        let rows = filter_record_batch(&step.rows, waits)
            .and_then(|rows| self.input_codec.encode(&rows))
            .map_err(|error| input_error(&error))?;
        for (key, columns) in keys.zip(&rows) {
            let key = key.data();
            let row = WaitingRow {
                behind_us: self.watermark_us,
                columns: columns.data().to_vec(),
            };
            self.waiting_bytes += self.waiting_row_charge(&row);
            let vnode = self.vnode_for(key);
            let waiting = &mut self.vnodes[vnode].waiting;
            if let Some(rows) = waiting.get_mut(key) {
                rows.push_back(row);
                continue;
            }
            self.waiting_bytes += waiting_key_charge(key);
            self.due
                .insert(waiting_work(key, row.behind_us, self.watermark_us));
            waiting.insert(key.to_vec(), VecDeque::from([row]));
        }
        Ok(())
    }

    /// The oldest waiting rows that no timer of their keys comes before, as one step.
    pub(super) fn release_waiting_rows(&mut self) -> Result<Option<StepRows>, DbError> {
        if self.waiting_bytes == 0 {
            return Ok(None);
        }
        let limits = self.descriptor.limits;
        // Look past due timers no further than the next step fires them.
        let max_keys = match self.next_due_work().map(|work| work.kind) {
            Some(DueKind::Timer) => limits.max_timer_callbacks_per_step,
            Some(DueKind::WaitingRows) | None => limits.max_input_rows,
        };
        let mut ready = self
            .first_due_of_each_key(max_keys)
            .filter(|work| work.kind == DueKind::WaitingRows)
            .peekable();
        let Some(watermark_us) = ready.peek().map(|work| work.at_us) else {
            return Ok(None);
        };
        // One step has one watermark, which bounds the timers that its rows set.
        let ready = ready
            .take_while(|work| work.at_us == watermark_us)
            .cloned()
            .collect::<Vec<_>>();
        let mut released = Vec::new();
        let mut bytes_left = limits.max_input_bytes;
        for work in ready {
            if !self.release_rows_of(work, &mut released, &mut bytes_left) {
                break;
            }
        }
        let rows = self
            .input_codec
            .columns(released.iter().map(|row| row.columns.as_slice()))
            .map_err(|error| input_error(&error))?;
        self.step_rows(rows, watermark_us).map(Some)
    }

    /// Take the rows of one key that arrived behind the same watermark. Returns `false` when they
    /// do not all fit into the step.
    fn release_rows_of(
        &mut self,
        work: DueWork,
        released: &mut Vec<WaitingRow>,
        bytes_left: &mut usize,
    ) -> bool {
        let vnode = self.vnode_for(&work.key);
        let Some(mut rows) = self.vnodes[vnode].waiting.remove(&work.key) else {
            return true;
        };
        self.due.remove(&work);
        let behind_us = rows.front().map(|row| row.behind_us);
        while let Some(row) = rows.pop_front_if(|row| {
            Some(row.behind_us) == behind_us
                && released.len() < self.descriptor.limits.max_input_rows
                && (released.is_empty() || self.waiting_row_charge(row) <= *bytes_left)
        }) {
            let charge = self.waiting_row_charge(&row);
            *bytes_left = bytes_left.saturating_sub(charge);
            self.waiting_bytes -= charge;
            released.push(row);
        }
        let is_complete = rows.front().map(|row| row.behind_us) != behind_us;
        if let Some(next) = rows.front() {
            let next = waiting_work(&work.key, next.behind_us, self.watermark_us);
            self.due.insert(next);
            self.vnodes[vnode].waiting.insert(work.key, rows);
        } else {
            self.waiting_bytes -= waiting_key_charge(&work.key);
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
