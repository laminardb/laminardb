//! Expiry of keyed state by event time.
//!
//! The event time of a row decides whether it still finds the state of its key, so that a replay
//! gives the same answer wherever the watermark is, unless a timer that goes before the expiry has yet
//! to fire. The watermark only cleans up what no on-time row can find any more.

use super::keyed_state::{KeyState, VnodeKeys};
use super::open_call::OpenKey;
use super::timers::{due_timers, has_event_timer_by, DueTimer, KeyTimers, TimerClock};
use super::ProcessFunctionOperator;

/// Keys that one step checks, unless the function is close to a limit. A gap in event time can
/// expire every key at once.
pub(super) const EXPIRY_CHECKS_PER_STEP: usize = 4_096;

/// What decides when a key expires. Kept only with a `state_ttl`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeyExpiry {
    /// Event time of the latest row that was applied to the key.
    pub(super) latest_row_us: i64,
    /// Time of the key's entry in the index. A later row does not move it: the check does.
    pub(super) check_us: i64,
}

impl KeyExpiry {
    pub(super) fn new(latest_row_us: i64, ttl_us: i64) -> Self {
        Self {
            latest_row_us,
            check_us: latest_row_us.saturating_add(ttl_us),
        }
    }

    fn expires_us(self, ttl_us: i64) -> i64 {
        self.latest_row_us.saturating_add(ttl_us)
    }

    pub(super) fn check(self, key: Vec<u8>) -> ExpiryCheck {
        ExpiryCheck {
            at_us: self.check_us,
            key,
        }
    }
}

/// When to look whether a key has expired.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ExpiryCheck {
    pub(super) at_us: i64,
    pub(super) key: Vec<u8>,
}

/// Whether an event time is at least the TTL after the latest row of a key. The time of the expiry can
/// be past the last timestamp, so this compares the distance.
pub(super) fn is_past_ttl(latest_row_us: i64, by_us: i64, ttl_us: i64) -> bool {
    by_us.saturating_sub(latest_row_us) >= ttl_us
}

impl KeyState {
    /// Whether the key expires by an event time. Its event-time timers until the expiry go first.
    fn has_expired(&self, by_us: i64, ttl_us: i64) -> bool {
        self.expiry.is_some_and(|expiry| {
            is_past_ttl(expiry.latest_row_us, by_us, ttl_us)
                && !has_event_timer_by(&self.timers, expiry.expires_us(ttl_us))
        })
    }
}

impl ProcessFunctionOperator {
    pub(super) fn has_expiry_check_due(&self) -> bool {
        let first = self.expiry_checks.first();
        first.is_some_and(|check| check.at_us <= self.watermark_us)
    }

    /// Remove keys that the watermark has expired. This holds back neither rows nor output nor a cut.
    pub(super) fn remove_expired_keys(&mut self) {
        // A running call holds the state that some of these keys had.
        let Some(ttl_us) = self.state_ttl_us.filter(|_| !self.is_applying()) else {
            return;
        };
        let mut checked = 0;
        // Expired keys must not make a step fail for the function's limits.
        while self.has_expiry_check_due()
            && (checked < EXPIRY_CHECKS_PER_STEP || self.is_half_full())
        {
            if let Some(check) = self.expiry_checks.pop_first() {
                self.check_expiry(check.key, ttl_us);
            }
            checked += 1;
        }
    }

    fn is_half_full(&self) -> bool {
        let limits = &self.descriptor.limits;
        self.key_count > limits.max_keys / 2
            || self.timer_count > limits.max_timers / 2
            || self.state_bytes > self.state_byte_limit() / 2
    }

    /// Remove a key whose check is due, or set the next one.
    fn check_expiry(&mut self, key: Vec<u8>, ttl_us: i64) {
        let watermark_us = self.watermark_us;
        let open = self.open_key(key);
        let VnodeKeys { state, waiting, .. } = &mut self.vnodes[open.vnode];
        let Some(state) = state.get_mut(&open.key) else {
            return;
        };
        // Rows that wait for timers of the key can still need its state.
        if state.has_expired(watermark_us, ttl_us) && !waiting.contains_key(&open.key) {
            self.remove_expired_key(&open);
        } else if let Some(expiry) = &mut state.expiry {
            let expires_us = expiry.expires_us(ttl_us);
            expiry.check_us = expires_us.max(watermark_us.saturating_add(1));
            // No watermark comes after the last timestamp, and a check that stays due would never end.
            if expiry.check_us > watermark_us {
                self.expiry_checks.insert(expiry.check(open.key));
            }
        }
    }

    /// Start the TTL of the keys without one, at the first watermark. They come from a checkpoint that
    /// had neither a TTL nor a watermark.
    pub(super) fn start_missing_ttls(&mut self) {
        let Some(ttl_us) = self.state_ttl_us else {
            return;
        };
        for (key, state) in self.vnodes.iter_mut().flat_map(|keys| &mut keys.state) {
            if state.expiry.is_none() {
                let expiry = KeyExpiry::new(self.watermark_us, ttl_us);
                state.expiry = Some(expiry);
                self.expiry_checks.insert(expiry.check(key.clone()));
            }
        }
    }

    /// Remove a key whose check is still in the index.
    fn expire_early(&mut self, open: &OpenKey) {
        if let Some(expiry) = self.key_state(open).expiry {
            self.expiry_checks.remove(&expiry.check(open.key.clone()));
        }
        self.remove_expired_key(open);
    }

    fn remove_expired_key(&mut self, open: &OpenKey) {
        let Some(state) = self.vnodes[open.vnode].state.remove(&open.key) else {
            return;
        };
        self.state_bytes -= self.charged_bytes(&open.key, &state.value, &state.timers);
        self.key_count -= 1;
        self.timer_count -= state.timers.len();
        for timer in due_timers(&open.key, &state.timers) {
            self.timers.remove(&timer);
        }
        self.index_ready_key(open, &KeyTimers::new());
        if let Some(counters) = &self.counters {
            counters.expired_keys.inc();
        }
    }

    /// Remove the state of a row's key if the row is past its expiry. Returns the event time of the
    /// key's latest row, this one included.
    pub(super) fn expire_before_row(&mut self, open: &OpenKey, at_us: i64, ttl_us: i64) -> i64 {
        let state = self.key_state(open);
        if state.has_expired(at_us, ttl_us) {
            self.expire_early(open);
            return at_us;
        }
        let latest_row_us = state.expiry.map(|expiry| expiry.latest_row_us);
        latest_row_us.map_or(at_us, |latest_us| latest_us.max(at_us))
    }

    /// Leave out the timers of keys that expired before them, and remove those keys.
    pub(super) fn drop_timers_of_expired_keys(
        &mut self,
        timers: Vec<DueTimer>,
        ttl_us: i64,
    ) -> Vec<DueTimer> {
        let mut live = Vec::with_capacity(timers.len());
        for timer in timers {
            let open = self.open_key(timer.key);
            let event_time_us = match timer.clock {
                TimerClock::EventTime => timer.at_us,
                TimerClock::ProcessingTime => self.key_watermark_us(open.vnode),
            };
            if self.key_state(&open).has_expired(event_time_us, ttl_us) {
                self.expire_early(&open);
            } else {
                live.push(DueTimer {
                    key: open.key,
                    ..timer
                });
            }
        }
        live
    }
}
