//! Input admission: validated batches, late rows, and deliveries larger than one step.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray, RecordBatch, TimestampMicrosecondArray};
use arrow::compute::kernels::cmp::gt_eq;
use arrow::compute::{concat_batches, filter_record_batch, not};
use arrow::row::Rows;
use arrow_schema::ArrowError;
#[cfg(feature = "cluster")]
use laminar_core::state::PartitionKeyCodecV1;

use super::open_call::StepRows;
use super::step_output::StepOutput;
use super::ProcessFunctionOperator;
use crate::error::DbError;
use crate::operator_graph::InputFrontier;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::schema::has_same_columns;
use crate::process_function::{LateRowPolicy, ProcessFunctionLimits};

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
    /// Check one batch against the descriptor. Lateness is decided when a row is applied. Returns
    /// whether the batch has the declared schema: that of a stream can differ in which columns may
    /// hold a null.
    fn check_input(&self, batch: &RecordBatch) -> Result<bool, DbError> {
        let declared = &self.descriptor.input_schema;
        let has_declared_schema = batch.schema_ref() == declared;
        if !has_declared_schema && !has_same_columns(batch.schema_ref(), declared) {
            return Err(DbError::PipelineTerminal(
                "process function input schema changed after registration".into(),
            ));
        }
        let mut required = self.key_indices.iter().chain([&self.time_index]);
        if required.any(|&index| batch.column(index).null_count() != 0) {
            return Err(DbError::PipelineTerminal(
                "process function rejects a null key or a null event time".into(),
            ));
        }
        Ok(has_declared_schema)
    }

    fn event_times<'a>(&self, rows: &'a RecordBatch) -> &'a TimestampMicrosecondArray {
        rows.column(self.time_index).as_primitive()
    }

    fn encode_keys(&self, batch: &RecordBatch) -> Result<Rows, DbError> {
        let key_columns = self
            .key_indices
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect::<Vec<_>>();
        self.key_codec
            .encode_columns(&key_columns)
            .map_err(|error| {
                DbError::PipelineTerminal(format!("process function key encoding: {error}"))
            })
    }

    #[cfg(feature = "cluster")]
    pub(super) fn row_vnodes(&self, batch: &RecordBatch) -> Result<Vec<u32>, DbError> {
        self.check_input(batch)?;
        let keys = self.encode_keys(batch)?;
        Ok(keys
            .iter()
            .map(|key| PartitionKeyCodecV1::vnode_for_encoded(key.data(), self.vnode_count))
            .collect())
    }

    /// Merge a step's input and drop its late rows, which are counted and may be dead letters.
    pub(super) fn on_time_rows(
        &self,
        input: &[RecordBatch],
        output: &mut StepOutput,
    ) -> Result<Option<StepRows>, DbError> {
        let mut have_declared_schema = true;
        for batch in input {
            have_declared_schema &= self.check_input(batch)?;
        }
        let mut rows = match input {
            [] => return Ok(None),
            [batch] if have_declared_schema => batch.clone(),
            batches => concat_batches(&self.descriptor.input_schema, batches)
                .map_err(|error| input_error(&error))?,
        };
        if let Some(is_on_time) = self.on_time_mask(&rows)? {
            if let Some(counters) = &self.counters {
                counters.late_rows.inc_by(is_on_time.false_count() as u64);
            }
            let writes_letters = self.descriptor.late_row_policy == LateRowPolicy::DeadLetter;
            if let Some(letters) = self.dead_letters.as_ref().filter(|_| writes_letters) {
                let late_rows = not(&is_on_time)
                    .and_then(|is_late| filter_record_batch(&rows, &is_late))
                    .map_err(|error| input_error(&error))?;
                let late_letters = letters.of_late_rows(&late_rows)?;
                output.append_dead_letters(late_letters)?;
            }
            rows = filter_record_batch(&rows, &is_on_time).map_err(|error| input_error(&error))?;
        }
        if rows.num_rows() == 0 {
            return Ok(None);
        }
        self.step_rows(rows, None).map(Some)
    }

    /// Which rows are at or after the watermark of their key, or `None` when all are.
    fn on_time_mask(&self, rows: &RecordBatch) -> Result<Option<BooleanArray>, DbError> {
        let event_times = self.event_times(rows);
        let mut times = event_times.values().iter();
        if times.all(|at| *at >= self.highest_key_watermark_us()) {
            return Ok(None);
        }
        if self.has_keys_ahead() {
            let keys = self.encode_keys(rows)?;
            let is_on_time = keys.iter().zip(event_times.values()).map(|(key, at)| {
                let vnode = self.vnode_for(key.data());
                Some(*at >= self.key_watermark_us(vnode))
            });
            let is_on_time = is_on_time.collect::<BooleanArray>();
            return Ok((is_on_time.false_count() != 0).then_some(is_on_time));
        }
        let watermark = TimestampMicrosecondArray::new_scalar(self.watermark_us);
        let is_on_time = gt_eq(event_times, &watermark).map_err(|error| input_error(&error))?;
        Ok(Some(is_on_time))
    }

    /// Rows of a valid batch with the columns that their calls need.
    pub(super) fn step_rows(
        &self,
        rows: RecordBatch,
        waited_behind_us: Option<i64>,
    ) -> Result<StepRows, DbError> {
        Ok(StepRows {
            keys: self.encode_keys(&rows)?,
            event_times: self.event_times(&rows).values().clone(),
            rows,
            waited_behind_us,
        })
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

    /// Continue with due work, a step that waits, or the next step of a large delivery. The graph
    /// may be holding newer input back, so its current frontier must not be applied here.
    pub(super) fn process_earlier_work(&mut self) -> Result<Vec<RecordBatch>, DbError> {
        if self.backlog.is_empty() || self.step_pending() || self.due_work_goes_first() {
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

pub(super) fn input_error(error: &ArrowError) -> DbError {
    DbError::PipelineTerminal(format!("process function input: {error}"))
}
