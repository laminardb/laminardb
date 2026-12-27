//! Handler calls: the rows or timers of many keys, with the state of each key.

use std::ops::Range;

use arrow::array::{AsArray, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::buffer::ScalarBuffer;
use arrow::row::Rows;
use rustc_hash::{FxBuildHasher, FxHashMap};

use super::timers::DueWork;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::process_function::{DueTimers, KeyedRows, ProcessCall};

/// The on-time rows of one step, or a part of them, with their encoded keys.
pub(super) struct StepRows {
    pub(super) rows: RecordBatch,
    pub(super) keys: Rows,
    pub(super) event_times: ScalarBuffer<i64>,
    /// The watermark that the rows arrived behind.
    pub(super) watermark_us: i64,
}

/// A call whose result is not applied yet.
pub(super) struct OpenCall {
    pub(super) call: ProcessCall,
    /// The key of each state row.
    pub(super) keys: Vec<OpenKey>,
    pub(super) event_times: ScalarBuffer<i64>,
    pub(super) watermark_us: i64,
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

impl ProcessFunctionOperator {
    pub(super) fn open_rows(
        &self,
        step: &StepRows,
        range: Range<usize>,
    ) -> Result<OpenCall, DbError> {
        // Room for a call of many keys. One with few keys but many rows should not pay for its rows.
        let expected_keys = range.len().min(64);
        let mut keys = Vec::with_capacity(expected_keys);
        let mut key_indices = Vec::with_capacity(range.len());
        let mut positions = FxHashMap::with_capacity_and_hasher(expected_keys, FxBuildHasher);
        let mut next_index = 0;
        for row in range.clone() {
            let key = step.keys.row(row).data();
            let index = *positions.entry(key).or_insert_with(|| {
                keys.push(self.open_key(key.to_vec()));
                next_index += 1;
                next_index - 1
            });
            key_indices.push(index);
        }
        let state = self.state_before(&keys)?;
        // PERF: a slice allocates once for each column, which a step of one row notices.
        let rows = if range.len() == step.rows.num_rows() {
            step.rows.clone()
        } else {
            step.rows.slice(range.start, range.len())
        };
        Ok(OpenCall {
            call: ProcessCall::Rows(KeyedRows {
                rows,
                key_indices,
                state,
            }),
            keys,
            event_times: step.event_times.slice(range.start, range.len()),
            watermark_us: step.watermark_us,
        })
    }

    /// `timers` holds at most one timer of each key.
    pub(super) fn open_timers(&self, timers: Vec<DueWork>) -> Result<OpenCall, DbError> {
        let names = StringArray::from_iter_values(timers.iter().map(|timer| &timer.timer_name));
        let firing_times = timers
            .iter()
            .map(|timer| timer.at_us)
            .collect::<ScalarBuffer<_>>();
        let mut keys = Vec::with_capacity(timers.len());
        for timer in timers {
            let open = self.open_key(timer.key);
            if self.key_state(&open).timers.get(&timer.timer_name) != Some(&timer.at_us) {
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
        Ok(OpenCall {
            call: ProcessCall::Timers(DueTimers {
                keys: key_columns[0].as_string::<i32>().clone(),
                names,
                times: TimestampMicrosecondArray::new(firing_times.clone(), None),
                state,
            }),
            keys,
            event_times: firing_times,
            watermark_us: self.watermark_us,
        })
    }

    fn open_key(&self, key: Vec<u8>) -> OpenKey {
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
