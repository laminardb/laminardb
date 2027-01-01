//! Handler calls: the rows or timers of many keys, with the state of each key.

use std::collections::hash_map::Entry;
use std::ops::Range;

use arrow::array::{AsArray, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::buffer::ScalarBuffer;
use arrow::row::Rows;
use rustc_hash::{FxBuildHasher, FxHashMap};

use super::expiry::is_past_ttl;
use super::timers::{DueTimer, TimerClock};
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{DueTimers, KeyedRows, ProcessCall};

/// The on-time rows of one step, or a part of them, with their encoded keys.
pub(super) struct StepRows {
    pub(super) rows: RecordBatch,
    pub(super) keys: Rows,
    pub(super) event_times: ScalarBuffer<i64>,
    /// The watermark that the rows arrived behind, if they waited.
    pub(super) waited_behind_us: Option<i64>,
}

/// A call whose result is not applied yet.
pub(super) struct OpenCall {
    pub(super) call: ProcessCall,
    /// The key of each state row.
    pub(super) keys: Vec<OpenKey>,
    /// Event time of the latest row of each key, those of this call included. Empty for a timer call
    /// and without a `state_ttl`.
    pub(super) latest_rows: Vec<i64>,
    pub(super) event_times: ScalarBuffer<i64>,
    /// The watermark that the rows of the call arrived behind, if they waited.
    pub(super) waited_behind_us: Option<i64>,
    /// The clock of the timers of a timer call.
    pub(super) fired_by: Option<TimerClock>,
}

pub(super) struct OpenKey {
    pub(super) vnode: usize,
    pub(super) key: Vec<u8>,
}

impl OpenCall {
    pub(super) fn activation_count(&self) -> usize {
        self.event_times.len()
    }

    /// The position in `keys` of an activation's key.
    pub(super) fn key_index(&self, activation: usize) -> usize {
        match &self.call {
            ProcessCall::Rows(rows) => rows.key_indices[activation] as usize,
            ProcessCall::Timers(_) => activation,
        }
    }
}

/// How far the calls for a step's rows have come.
#[derive(Default)]
pub(super) struct RowsProgress {
    next_row: usize,
    /// `None` until it is looked up for the next rows.
    due_before: Option<DueBeforeRows>,
}

/// The due timers that go before the next rows.
struct DueBeforeRows {
    timers: Vec<DueTimer>,
    /// The clock that they were due by. The calls for them and the rows get it too: by a later one,
    /// more timers could be due before the rows.
    now_us: Option<i64>,
}

impl RowsProgress {
    pub(super) fn is_complete(&self, step: &StepRows) -> bool {
        self.next_row == step.rows.num_rows()
    }
}

impl ProcessFunctionOperator {
    /// Open the next call for a step's rows: due processing-time timers of their keys first, then the
    /// rows.
    pub(super) fn open_next_call(
        &mut self,
        step: &StepRows,
        progress: &mut RowsProgress,
    ) -> Result<OpenCall, DbError> {
        let start = progress.next_row;
        let end = start.saturating_add(self.descriptor.limits.max_batch_rows);
        let rows = start..end.min(step.rows.num_rows());
        let due_before = progress.due_before.get_or_insert_with(|| DueBeforeRows {
            timers: self.due_timers_before(step, rows.clone()),
            now_us: self.step_time_us,
        });
        let now_us = due_before.now_us;
        let first_of_keys = self.take_first_of_keys(&mut due_before.timers);
        if !first_of_keys.is_empty() {
            return self.open_timers(TimerClock::ProcessingTime, first_of_keys, now_us);
        }
        let open = self.open_rows(step, rows, now_us)?;
        progress.next_row += open.activation_count();
        progress.due_before = None;
        Ok(open)
    }

    /// Open a call for `rows`. It ends before a row that would find the state of an earlier row of the
    /// call expired.
    fn open_rows(
        &mut self,
        step: &StepRows,
        rows: Range<usize>,
        now_us: Option<i64>,
    ) -> Result<OpenCall, DbError> {
        let Range { start, end } = rows;
        // Room for a call of many keys. One with few keys but many rows should not pay for its rows.
        let expected_keys = (end - start).min(64);
        let mut keys = Vec::with_capacity(expected_keys);
        let mut latest_rows = Vec::new();
        let mut key_indices = Vec::with_capacity(end - start);
        let mut positions = FxHashMap::with_capacity_and_hasher(expected_keys, FxBuildHasher);
        let mut next_index = 0_u32;
        for row in start..end {
            let at_us = step.event_times[row];
            let index = match positions.entry(step.keys.row(row).data()) {
                Entry::Occupied(index) => *index.get(),
                Entry::Vacant(entry) => {
                    let open = self.open_key(entry.key().to_vec());
                    if let Some(ttl_us) = self.state_ttl_us {
                        latest_rows.push(self.expire_before_row(&open, at_us, ttl_us));
                    }
                    keys.push(open);
                    next_index += 1;
                    *entry.insert(next_index - 1)
                }
            };
            if let Some(ttl_us) = self.state_ttl_us {
                let latest_us = &mut latest_rows[index as usize];
                if is_past_ttl(*latest_us, at_us, ttl_us) {
                    break;
                }
                *latest_us = at_us.max(*latest_us);
            }
            key_indices.push(index);
        }
        let state = self.state_before(&keys)?;
        let row_count = key_indices.len();
        // PERF: a slice allocates once for each column, which a step of one row notices.
        let rows = if row_count == step.rows.num_rows() {
            step.rows.clone()
        } else {
            step.rows.slice(start, row_count)
        };
        Ok(OpenCall {
            call: ProcessCall::Rows(KeyedRows {
                rows,
                key_indices,
                state,
                processing_time_us: now_us,
            }),
            keys,
            latest_rows,
            event_times: step.event_times.slice(start, row_count),
            waited_behind_us: step.waited_behind_us,
            fired_by: None,
        })
    }

    /// `timers` holds at most one timer of each key, all of them of `clock`.
    pub(super) fn open_timers(
        &self,
        clock: TimerClock,
        timers: Vec<DueTimer>,
        now_us: Option<i64>,
    ) -> Result<OpenCall, DbError> {
        let names = StringArray::from_iter_values(timers.iter().map(|timer| &timer.name));
        let firing_times = timers
            .iter()
            .map(|timer| timer.at_us)
            .collect::<ScalarBuffer<_>>();
        let mut keys = Vec::with_capacity(timers.len());
        for timer in timers {
            let open = self.open_key(timer.key);
            let is_set = self.key_state(&open).timers.get(&timer.name);
            if is_set.is_none_or(|set| set.clock != clock || set.at_us != timer.at_us) {
                return Err(DbError::StatefulOperatorPartialApply(
                    "process timer index disagrees with managed state".into(),
                ));
            }
            keys.push(open);
        }
        let state = self.state_before(&keys)?;
        let key_columns = self
            .key_codec
            .decode_columns(keys.iter().map(|open| open.key.as_slice()))
            .map_err(|error| DbError::Pipeline(format!("decode process keys: {error}")))?;
        let timers = DueTimers {
            keys: key_columns[0].as_string::<i32>().clone(),
            names,
            times: TimestampMicrosecondArray::new(firing_times, None),
            state,
            processing_time_us: now_us,
            watermark_us: (clock == TimerClock::ProcessingTime).then_some(self.watermark_us),
        };
        Ok(OpenCall {
            keys,
            latest_rows: Vec::new(),
            event_times: timers.event_times().values().clone(),
            waited_behind_us: None,
            fired_by: Some(clock),
            call: ProcessCall::Timers(timers),
        })
    }

    pub(super) fn open_key(&self, key: Vec<u8>) -> OpenKey {
        OpenKey {
            vnode: self.vnode_for(&key),
            key,
        }
    }

    fn state_before(&self, keys: &[OpenKey]) -> Result<RecordBatch, DbError> {
        let values = keys
            .iter()
            .map(|open| self.key_state(open).value.as_slice());
        self.state_codec
            .columns(values)
            .map_err(|error| DbError::Pipeline(format!("decode process state: {error}")))
    }
}
