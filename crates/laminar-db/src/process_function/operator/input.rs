//! Input admission: validated batches, late rows, and deliveries larger than one step.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, TimestampMicrosecondArray};
use arrow::row::{Row, Rows};
#[cfg(feature = "cluster")]
use laminar_core::state::PartitionKeyCodecV1;

use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::ProcessFunctionLimits;

/// An input batch that passed validation, with its encoded keys.
pub(super) struct KeyedInput<'a> {
    pub(super) keys: Rows,
    event_times: &'a TimestampMicrosecondArray,
}

pub(super) struct KeyedRow<'a> {
    pub(super) index: usize,
    pub(super) key: Row<'a>,
    pub(super) event_time_us: i64,
}

impl KeyedInput<'_> {
    /// Rows at or after the watermark, in arrival order.
    pub(super) fn on_time_rows(&self, watermark_us: i64) -> impl Iterator<Item = KeyedRow<'_>> {
        self.keys
            .iter()
            .zip(self.event_times.values())
            .enumerate()
            .filter(move |(_, (_, event_time_us))| **event_time_us >= watermark_us)
            .map(|(index, (key, &event_time_us))| KeyedRow {
                index,
                key,
                event_time_us,
            })
    }

    fn late_rows(&self, watermark_us: i64) -> usize {
        self.event_times
            .values()
            .iter()
            .filter(|event_time_us| **event_time_us < watermark_us)
            .count()
    }

    #[cfg(feature = "cluster")]
    pub(super) fn vnodes(
        &self,
        vnode_count: std::num::NonZeroU32,
    ) -> impl Iterator<Item = u32> + '_ {
        self.keys
            .iter()
            .map(move |key| PartitionKeyCodecV1::vnode_for_encoded(key.data(), vnode_count))
    }
}

/// Input the graph handed over that waits for a later step, with the frontier that arrived
/// behind it.
#[derive(Default)]
pub(super) struct InputBacklog {
    batches: VecDeque<RecordBatch>,
    frontier: InputFrontier,
}

impl InputBacklog {
    pub(super) fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    fn retain(&mut self, input: &[RecordBatch], frontier: InputFrontier) {
        self.batches.extend(input.iter().cloned());
        self.frontier = frontier;
    }

    fn next_step(&mut self, limits: &ProcessFunctionLimits) -> Result<Vec<RecordBatch>, DbError> {
        let mut budget = BatchBudget::step_input(limits);
        let mut step = Vec::new();
        while let Some(batch) = self.batches.pop_front() {
            let taken = budget.charge_prefix(&batch).map_or(0, |prefix| {
                let rows = prefix.num_rows();
                step.push(prefix);
                rows
            });
            if taken < batch.num_rows() {
                self.batches
                    .push_front(batch.slice(taken, batch.num_rows() - taken));
                break;
            }
        }
        if step.is_empty() {
            return Err(DbError::BackpressureFail(
                "one process input row exceeds the step's byte limit".into(),
            ));
        }
        Ok(step)
    }
}

impl ProcessFunctionOperator {
    /// Validate one batch and encode its keys. Lateness is decided when a row is applied.
    pub(super) fn key_input<'a>(&self, batch: &'a RecordBatch) -> Result<KeyedInput<'a>, DbError> {
        if batch.schema_ref().as_ref() != self.descriptor.input_schema.as_ref() {
            return Err(DbError::PipelineTerminal(
                "process function input schema changed after registration".into(),
            ));
        }
        let event_times = batch
            .column(self.time_index)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| {
                DbError::PipelineTerminal("process function has an invalid event-time array".into())
            })?;
        let key_columns = self
            .key_indices
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect::<Vec<_>>();
        if event_times.null_count() != 0
            || key_columns.iter().any(|column| column.null_count() != 0)
        {
            return Err(DbError::PipelineTerminal(
                "process function rejects a null key or a null event time".into(),
            ));
        }
        let keys = self
            .key_codec
            .encode_columns(&key_columns)
            .map_err(|error| {
                DbError::PipelineTerminal(format!("process function key encoding: {error}"))
            })?;
        Ok(KeyedInput { keys, event_times })
    }

    pub(super) fn count_late_rows(&self, input: &KeyedInput<'_>) {
        let late = input.late_rows(self.watermark_us);
        if late > 0 {
            if let Some(dropped) = &self.dropped_input {
                dropped.late_rows.inc_by(late as u64);
            }
        }
    }

    fn fits_one_step(&self, input: &[RecordBatch]) -> bool {
        let mut budget = BatchBudget::step_input(&self.descriptor.limits);
        input.iter().all(|batch| budget.try_charge(batch))
    }

    /// Upper bound of a step's bytes. A slice retains more than its own rows, which the step limit
    /// already bounds.
    #[cfg(feature = "cluster")]
    pub(super) fn step_bytes(&self, step: &[RecordBatch]) -> usize {
        step.iter()
            .map(RecordBatch::get_array_memory_size)
            .sum::<usize>()
            .min(self.descriptor.limits.max_input_bytes)
    }

    /// Apply a delivery, or queue it and apply its first step when it is larger than one.
    pub(super) fn process_delivery(
        &mut self,
        input: &[RecordBatch],
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        if self.fits_one_step(input) {
            return self.process_step(input, frontier);
        }
        #[cfg(feature = "cluster")]
        self.require_execution_current()?;
        self.backlog.retain(input, frontier);
        self.process_earlier_work()
    }

    /// Continue with due timers, a step that waits, or the next step of a large delivery. The
    /// graph may be holding newer input back, so its current frontier must not be applied here.
    pub(super) fn process_earlier_work(&mut self) -> Result<Vec<RecordBatch>, DbError> {
        if self.backlog.is_empty() || self.step_pending() || self.timers_go_first() {
            return self.process_step(&[], self.installed_frontier());
        }
        let step = self.backlog.next_step(&self.descriptor.limits)?;
        let frontier = if self.backlog.is_empty() {
            self.backlog.frontier
        } else {
            self.installed_frontier()
        };
        self.process_step(&step, frontier)
    }

    /// The frontier that leaves this input's progress where the last completed step put it.
    fn installed_frontier(&self) -> InputFrontier {
        #[cfg(feature = "cluster")]
        if let Some(shuffle) = self.shuffle.active() {
            return shuffle.local_frontier();
        }
        InputFrontier::default()
    }
}
