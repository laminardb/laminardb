//! Rows that arrive behind their source's watermark.

use std::fmt::Display;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::RecordBatch;
use laminar_connectors::connector::strip_source_row_positions;
use laminar_core::time::{filter_batch_by_timestamp, ThresholdOp};

use super::ConnectorPipelineCallback;
use crate::db::filter_late_rows;
use crate::pipeline::CycleError;

/// A throttled warning makes silent watermark drops diagnosable.
fn warn_late_drops(source: &str, column: &str, watermark_ms: i64, dropped: usize) {
    static THROTTLE: crate::log_throttle::LogThrottle =
        crate::log_throttle::LogThrottle::every(Duration::from_secs(10));
    if !THROTTLE.allow() {
        return;
    }
    tracing::warn!(
        source,
        time_column = column,
        watermark_ms,
        dropped,
        "dropping rows older than the event-time watermark; a future-dated \
         timestamp can advance the watermark and starve the stream"
    );
}

impl ConnectorPipelineCallback {
    /// Return the on-time rows of a batch. The late ones are counted and, for a process function
    /// that writes them to its dead letters, staged in the graph.
    pub(super) fn split_late_rows(
        &mut self,
        source_name: &str,
        batch: &RecordBatch,
    ) -> Result<Option<RecordBatch>, CycleError> {
        let Some(wm_state) = self.watermark_states.get(source_name) else {
            return Ok(Some(batch.clone()));
        };
        // Processing-time watermarks are wall-clock; filtering would drop every real row.
        if wm_state.generator.is_processing_time() {
            return Ok(Some(batch.clone()));
        }
        // The source frontier closes its own windows and join input. The pipeline frontier
        // is also a floor because an idle source may resume after the other inputs advanced.
        let current_wm = wm_state
            .generator
            .current_watermark()
            .max(self.pipeline_watermark.load(Ordering::Acquire));
        #[cfg(feature = "cluster")]
        let current_wm = self.cluster_controller.as_ref().map_or(current_wm, |_| {
            self.decision_bound_source_admission_floor(source_name, current_wm)
        });
        if current_wm == i64::MIN {
            return Ok(Some(batch.clone()));
        }
        let column = &wm_state.column;
        let preparation_failed = |error: &dyn Display| {
            CycleError::Recovery(format!(
                "source '{source_name}' late-row preparation failed for column '{column}': {error}"
            ))
        };
        let on_time = filter_late_rows(batch, column, current_wm)
            .map_err(|error| preparation_failed(&error))?;
        // Null timestamps are data-quality, not lateness, and are counted separately.
        let null_ts = batch
            .column_by_name(column)
            .map_or(0, |times| times.null_count());
        let kept = on_time.as_ref().map_or(0, RecordBatch::num_rows);
        let late = (batch.num_rows() - kept).saturating_sub(null_ts);
        if null_ts > 0 {
            self.prom.events_null_timestamp.inc_by(null_ts as u64);
        }
        if late == 0 {
            return Ok(on_time);
        }
        self.prom.events_dropped.inc_by(late as u64);
        warn_late_drops(source_name, column, current_wm, late);
        if self.graph.takes_late_rows(source_name) {
            let rows =
                strip_source_row_positions(batch).map_err(|error| preparation_failed(&error))?;
            let late_rows = filter_batch_by_timestamp(&rows, column, current_wm, ThresholdOp::Less)
                .map_err(|error| preparation_failed(&error))?;
            if let Some(late_rows) = late_rows {
                self.graph
                    .stage_late_rows(source_name, late_rows)
                    .map_err(|error| preparation_failed(&error))?;
            }
        }
        Ok(on_time)
    }
}
