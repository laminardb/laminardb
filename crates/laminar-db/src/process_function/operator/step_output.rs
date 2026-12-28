//! The output of finished calls, merged so that a sink that waits for its broker per batch waits once.

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;

use crate::error::DbError;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::ProcessFunctionLimits;

/// Collects the output of the calls that finish in one pass over the operator.
pub(super) struct StepOutput {
    pub(super) main: MergedRows,
    /// The declared named outputs, in the order of the descriptor.
    pub(super) named: Vec<MergedRows>,
    /// Set if the function writes dead letters.
    pub(super) dead_letters: Option<MergedRows>,
}

impl StepOutput {
    /// Append dead letters, which do not count against the limits of a call: a record that fails
    /// must not stop the pipeline for its size.
    pub(super) fn append_dead_letters(&mut self, letters: RecordBatch) -> Result<(), DbError> {
        let output = self.dead_letters.as_mut().ok_or_else(|| {
            DbError::PipelineTerminal("the process function has no dead-letter output".into())
        })?;
        let size = output.group_size.measure(&letters);
        output.append(letters, size)
    }
}

/// Rows of one output. A merged batch stays within the limits of one call, unless a single batch of
/// dead letters is over them.
pub(super) struct MergedRows {
    schema: SchemaRef,
    merged: Vec<RecordBatch>,
    group: Vec<RecordBatch>,
    group_size: BatchBudget,
}

impl MergedRows {
    pub(super) fn new(schema: SchemaRef, limits: &ProcessFunctionLimits) -> Self {
        Self {
            schema,
            merged: Vec::new(),
            group: Vec::new(),
            group_size: BatchBudget::call_output(limits),
        }
    }

    /// Append rows of one call, which `size` was charged for.
    pub(super) fn append(&mut self, rows: RecordBatch, size: BatchBudget) -> Result<(), DbError> {
        if rows.num_rows() == 0 {
            return Ok(());
        }
        if !self.group_size.try_absorb(&size) {
            self.merge_group()?;
            self.group_size = size;
        }
        self.group.push(rows);
        Ok(())
    }

    pub(super) fn into_batches(mut self) -> Result<Vec<RecordBatch>, DbError> {
        if self.merged.is_empty() && self.group.len() < 2 {
            return Ok(self.group);
        }
        self.merge_group()?;
        Ok(self.merged)
    }

    fn merge_group(&mut self) -> Result<(), DbError> {
        if !self.group.is_empty() {
            let batch = concat_batches(&self.schema, &self.group).map_err(|error| {
                DbError::PipelineTerminal(format!(
                    "process function output could not be merged: {error}"
                ))
            })?;
            self.merged.push(batch);
            self.group.clear();
        }
        Ok(())
    }
}
