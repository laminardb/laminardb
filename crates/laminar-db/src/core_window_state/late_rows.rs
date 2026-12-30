//! Rows that arrive after a window they belong to has closed.

use std::sync::Arc;
use std::time::Duration;

use super::CoreWindowState;
use crate::engine_metrics::EngineMetrics;
use crate::log_throttle::LogThrottle;

pub(super) struct LateRows {
    metrics: Option<Arc<EngineMetrics>>,
    unreported: u64,
    warnings: LogThrottle,
}

impl Default for LateRows {
    fn default() -> Self {
        Self {
            metrics: None,
            unreported: 0,
            warnings: LogThrottle::every(Duration::from_secs(10)),
        }
    }
}

impl LateRows {
    /// Count a dropped row, once for each closed window that it belongs to.
    #[inline]
    pub(super) fn count_one(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics.window_late_dropped.inc();
        }
        self.unreported += 1;
    }
}

impl CoreWindowState {
    pub(crate) fn attach_metrics(&mut self, metrics: Option<Arc<EngineMetrics>>) {
        self.late_rows.metrics = metrics;
    }

    /// Warn about the late rows dropped since the last warning, at most every 10 seconds.
    pub(crate) fn warn_late_rows(&mut self, query: &str) {
        let late_rows = &mut self.late_rows;
        if late_rows.unreported == 0 || !late_rows.warnings.allow() {
            return;
        }
        tracing::warn!(
            query,
            watermark_ms = self.high_watermark_ms,
            dropped = std::mem::take(&mut late_rows.unreported),
            "dropped late rows, each counted once for every closed window that it belongs to; if \
             this goes on, check that the window uses the column that the watermark is declared on"
        );
    }
}
