//! The clock of processing-time timers.

#[cfg(test)]
use std::sync::atomic::{AtomicI64, Ordering};
#[cfg(test)]
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// UTC time in microseconds. It goes back with the host's clock, so that timers then fire late; one
/// that stood still instead would keep back every timer until the host's clock has caught up.
pub(super) enum WallClock {
    System,
    #[cfg(test)]
    Manual(Arc<AtomicI64>),
}

impl WallClock {
    pub(super) fn now_us(&self) -> i64 {
        match self {
            Self::System => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| {
                    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
                }),
            #[cfg(test)]
            Self::Manual(now_us) => now_us.load(Ordering::Relaxed),
        }
    }
}
