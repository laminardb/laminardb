//! The output of one step, merged so that a sink that waits for its broker per batch waits once.

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;

use crate::error::DbError;
use crate::process_function::batch_budget::BatchBudget;
use crate::process_function::ProcessFunctionDescriptor;

/// Collects the output of a step's calls. A merged batch stays within the limits of one call.
pub(super) struct StepOutput {
    schema: SchemaRef,
    merged: Vec<RecordBatch>,
    group: Vec<RecordBatch>,
    group_size: BatchBudget,
}

impl StepOutput {
    pub(super) fn new(descriptor: &ProcessFunctionDescriptor) -> Self {
        Self {
            schema: descriptor.output_schema.clone(),
            merged: Vec::new(),
            group: Vec::new(),
            group_size: BatchBudget::call_output(&descriptor.limits),
        }
    }

    /// Append the output of one call, which `size` was charged for.
    pub(super) fn append_call(
        &mut self,
        mut batches: Vec<RecordBatch>,
        size: BatchBudget,
    ) -> Result<(), DbError> {
        if !self.group_size.try_absorb(&size) {
            self.merge_group()?;
            self.group_size = size;
        }
        self.group.append(&mut batches);
        Ok(())
    }

    #[cfg(feature = "process-remote")]
    pub(super) fn fills_batch(&self, rows: usize) -> bool {
        !self.merged.is_empty() || self.group_size.rows() >= rows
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
