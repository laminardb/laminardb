//! How long a process repeats a check that refuses a topology change before it withdraws the change.

use std::time::Duration;

use tokio::time::Instant;

use crate::db::PLANNING_TIMEOUT;

const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub(super) struct RefusedChange {
    /// Unlike the operation ID, never used for another change.
    pub(super) admitted_sequence: u64,
    pub(super) withdraw_at: Instant,
    pub(super) next_check: Instant,
    pause: Duration,
}

impl RefusedChange {
    pub(super) fn new(admitted_sequence: u64, first_check: Instant) -> Self {
        Self {
            admitted_sequence,
            withdraw_at: first_check + PLANNING_TIMEOUT,
            next_check: first_check,
            pause: FIRST_PAUSE,
        }
    }

    /// Plan another check after a refused one that began at `started`, unless it would run past the
    /// time for withdrawing the change.
    pub(super) fn plan_next_check(&mut self, started: Instant) -> bool {
        let now = Instant::now();
        self.next_check = now + self.pause;
        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
        self.next_check + (now - started) < self.withdraw_at
    }
}
