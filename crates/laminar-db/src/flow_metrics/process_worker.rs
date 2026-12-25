//! Calls to the workers of process functions. Label: `operator`.

use prometheus::{HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGaugeVec, Registry};

use super::{labelled_counter, labelled_gauge, register};
use crate::process_function::remote::CallMetrics;

pub(crate) struct ProcessWorkerFlowMetrics {
    call_seconds: HistogramVec,
    calls_in_flight: IntGaugeVec,
    resent_calls: IntCounterVec,
    restarts: IntCounterVec,
}

impl ProcessWorkerFlowMetrics {
    pub(super) fn new(registry: &Registry) -> Self {
        Self {
            call_seconds: register(
                registry,
                HistogramVec::new(
                    HistogramOpts::new(
                        "process_worker_call_seconds",
                        "Time of a worker call, with the wait for a lost worker and sending the call again",
                    )
                    // 0.00025 * 2^17 = 33s covers the longest timeout of 30s.
                    .buckets(prometheus::exponential_buckets(0.00025, 2.0, 18).unwrap()),
                    &["operator"],
                )
                .unwrap(),
            ),
            calls_in_flight: labelled_gauge(
                registry,
                "process_worker_calls_in_flight",
                "Worker calls that wait for an answer",
                "operator",
            ),
            resent_calls: labelled_counter(
                registry,
                "process_worker_resent_calls_total",
                "Worker calls sent again because the worker was lost",
                "operator",
            ),
            restarts: labelled_counter(
                registry,
                "process_worker_restarts_total",
                "Times this process restarted a function's worker",
                "operator",
            ),
        }
    }

    pub(crate) fn calls(&self, operator: &str) -> CallMetrics {
        CallMetrics {
            duration: self.call_seconds.with_label_values(&[operator]),
            in_flight: self.calls_in_flight.with_label_values(&[operator]),
            resent: self.resent_calls.with_label_values(&[operator]),
        }
    }

    pub(crate) fn restarts(&self, operator: &str) -> IntCounter {
        self.restarts.with_label_values(&[operator])
    }
}
