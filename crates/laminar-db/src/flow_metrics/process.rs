//! Dropped input and keyed state of the process functions. Label: `operator`.

use prometheus::{IntCounterVec, IntGaugeVec, Registry};

use super::{labelled_counter, labelled_gauge};
use crate::process_function::{DroppedInputCounters, KeyedStateSize};

pub(crate) struct ProcessFlowMetrics {
    late_rows: IntCounterVec,
    skipped_records: IntCounterVec,
    keys: IntGaugeVec,
    timers: IntGaugeVec,
}

impl ProcessFlowMetrics {
    pub(super) fn new(registry: &Registry) -> Self {
        Self {
            late_rows: labelled_counter(
                registry,
                "process_late_rows_total",
                "Rows a process function dropped because they were older than its watermark",
                "operator",
            ),
            skipped_records: labelled_counter(
                registry,
                "process_skipped_records_total",
                "Rows and timers a process function skipped because its handler reported an error",
                "operator",
            ),
            keys: labelled_gauge(
                registry,
                "process_keys",
                "Keys with state or timers that a process function holds on this node",
                "operator",
            ),
            timers: labelled_gauge(
                registry,
                "process_timers",
                "Timers that a process function holds on this node",
                "operator",
            ),
        }
    }

    pub(crate) fn dropped_input(&self, operator: &str) -> DroppedInputCounters {
        DroppedInputCounters {
            late_rows: self.late_rows.with_label_values(&[operator]),
            skipped_records: self.skipped_records.with_label_values(&[operator]),
        }
    }

    pub(crate) fn observe_state(&self, operator: &str, size: KeyedStateSize) {
        for (gauge, count) in [(&self.keys, size.keys), (&self.timers, size.timers)] {
            gauge
                .with_label_values(&[operator])
                .set(i64::try_from(count).unwrap_or(i64::MAX));
        }
    }

    pub(crate) fn remove_state(&self, operator: &str) {
        for gauge in [&self.keys, &self.timers] {
            let _ = gauge.remove_label_values(&[operator]);
        }
    }
}
