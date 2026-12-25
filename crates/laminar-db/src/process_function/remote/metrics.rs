use prometheus::{Histogram, HistogramTimer, IntCounter, IntGauge};

/// The worker calls of one function output.
#[derive(Clone)]
pub(crate) struct CallMetrics {
    pub(crate) duration: Histogram,
    pub(crate) in_flight: IntGauge,
    pub(crate) resent: IntCounter,
}

/// Measures a call until it is dropped, so a cancelled call counts too.
pub(super) struct CallInFlight {
    _duration: HistogramTimer,
    in_flight: IntGauge,
}

impl CallMetrics {
    pub(super) fn start_call(&self) -> CallInFlight {
        self.in_flight.inc();
        CallInFlight {
            _duration: self.duration.start_timer(),
            in_flight: self.in_flight.clone(),
        }
    }
}

impl Drop for CallInFlight {
    fn drop(&mut self) {
        self.in_flight.dec();
    }
}
