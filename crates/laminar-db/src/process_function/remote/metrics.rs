use prometheus::{Histogram, HistogramTimer, IntCounter, IntGauge};

/// The series of one function's worker.
#[derive(Clone)]
pub(crate) struct WorkerMetrics {
    pub(crate) call_duration: Histogram,
    pub(crate) calls_in_flight: IntGauge,
    pub(crate) resent_calls: IntCounter,
    pub(crate) restarts: IntCounter,
}

/// Measures a call until it is dropped, so a cancelled call counts too.
pub(super) struct CallInFlight {
    _duration: HistogramTimer,
    calls_in_flight: IntGauge,
}

impl WorkerMetrics {
    pub(super) fn start_call(&self) -> CallInFlight {
        self.calls_in_flight.inc();
        CallInFlight {
            _duration: self.call_duration.start_timer(),
            calls_in_flight: self.calls_in_flight.clone(),
        }
    }
}

impl Drop for CallInFlight {
    fn drop(&mut self) {
        self.calls_in_flight.dec();
    }
}
