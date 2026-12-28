//! Row and byte limits of one step's input and one handler call's output.

use arrow::array::RecordBatch;
use laminar_core::shuffle::logical_batch_bytes;

use super::ProcessFunctionLimits;

/// Rows and bytes charged against one input or output limit pair.
pub(super) struct BatchBudget {
    max_rows: usize,
    max_bytes: usize,
    rows: usize,
    bytes: usize,
}

impl BatchBudget {
    pub(super) fn step_input(limits: &ProcessFunctionLimits) -> Self {
        Self::new(limits.max_input_rows, limits.max_input_bytes)
    }

    pub(super) fn call_output(limits: &ProcessFunctionLimits) -> Self {
        Self::new(limits.max_output_rows, limits.max_output_bytes)
    }

    fn new(max_rows: usize, max_bytes: usize) -> Self {
        Self {
            max_rows,
            max_bytes,
            rows: 0,
            bytes: 0,
        }
    }

    /// Charge a whole batch, or charge nothing and return `false` when it does not fit.
    pub(super) fn try_charge(&mut self, batch: &RecordBatch) -> bool {
        self.try_add(batch.num_rows(), self.charged_bytes(batch))
    }

    /// What `batch` counts against the same limits, also when it is over them.
    pub(super) fn measure(&self, batch: &RecordBatch) -> Self {
        Self {
            rows: batch.num_rows(),
            bytes: self.charged_bytes(batch),
            ..*self
        }
    }

    /// Take over everything that `other` was charged, or nothing when it does not fit.
    pub(super) fn try_absorb(&mut self, other: &Self) -> bool {
        self.try_add(other.rows, other.bytes)
    }

    fn try_add(&mut self, rows: usize, bytes: usize) -> bool {
        let rows = self.rows.saturating_add(rows);
        let bytes = self.bytes.saturating_add(bytes);
        if rows > self.max_rows || bytes > self.max_bytes {
            return false;
        }
        self.rows = rows;
        self.bytes = bytes;
        true
    }

    /// Charge and return the longest prefix found by halving, or `None` when not one row fits.
    pub(super) fn charge_prefix(&mut self, batch: &RecordBatch) -> Option<RecordBatch> {
        let mut rows = batch.num_rows().min(self.max_rows - self.rows);
        while rows > 0 {
            let prefix = batch.slice(0, rows);
            if self.try_charge(&prefix) {
                return Some(prefix);
            }
            rows /= 2;
        }
        None
    }

    fn charged_bytes(&self, batch: &RecordBatch) -> usize {
        // PERF: measuring a slice's own rows costs an allocation per column, so do it only when
        // the whole buffers exceed the batch's even share of the budget.
        let retained = batch.get_array_memory_size();
        let even_share = batch
            .num_rows()
            .saturating_mul(self.max_bytes / self.max_rows);
        if retained <= even_share {
            retained
        } else {
            // Arrow reports the whole buffer for a slice, and for every column that was decoded
            // from one shared buffer.
            logical_batch_bytes(batch).map_or(retained, |bytes| bytes.min(retained))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::StringArray;

    use super::*;

    fn text_rows(rows: usize, width: usize) -> RecordBatch {
        let values = StringArray::from(vec!["x".repeat(width); rows]);
        RecordBatch::try_from_iter([("text", Arc::new(values) as _)]).unwrap()
    }

    #[test]
    fn slices_are_charged_by_their_own_rows() {
        let batch = text_rows(1_024, 64);
        let mut budget = BatchBudget::new(1_024, 128 * 1_024);
        assert!((0..1_024).all(|row| budget.try_charge(&batch.slice(row, 1))));
        assert!(!budget.try_charge(&batch.slice(0, 1)));
    }

    #[test]
    fn a_batch_that_does_not_fit_is_not_charged() {
        let mut budget = BatchBudget::new(4, 1_024);
        assert!(!budget.try_charge(&text_rows(5, 1)));
        assert!(!budget.try_charge(&text_rows(1, 2_048)));
        assert!(budget.try_charge(&text_rows(4, 1)));
    }

    #[test]
    fn a_prefix_stays_inside_both_limits() {
        let batch = text_rows(100, 100);
        let mut by_rows = BatchBudget::new(30, usize::MAX);
        assert_eq!(by_rows.charge_prefix(&batch).unwrap().num_rows(), 30);
        assert!(by_rows.charge_prefix(&batch).is_none());

        let mut by_bytes = BatchBudget::new(100, 3_000);
        let prefix = by_bytes.charge_prefix(&batch).unwrap();
        assert!((1..30).contains(&prefix.num_rows()));
        assert!(BatchBudget::new(100, 50).charge_prefix(&batch).is_none());
    }
}
