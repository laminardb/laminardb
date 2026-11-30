//! What a stream's settings and state let a replay source promise.
//!
//! The server skips silently past messages that retention removed before a reader reached them,
//! and filtered readers see sequence gaps anyway, so a gap proves nothing. The checks therefore
//! rest on two facts: a stream that removes messages only from its head (limits retention, no
//! per-subject limit, no rollups), and a first sequence that never decreases. Under them, a
//! position at or above the stream's first sequence still holds every message after it.

use std::time::Duration;

use async_nats::jetstream::stream::{self, RetentionPolicy};
use time::OffsetDateTime;

use super::cursor::{ReplayPosition, StreamIncarnation};
use crate::error::ConnectorError;

/// How far the clocks of a stream's servers and the source's node may disagree. Each server of a
/// stream with replicas expires messages by its own clock, while the source's checks read the
/// stream leader and its consumer may read another server, so the source stays this far from
/// `max_age`.
const SERVER_CLOCK_MARGIN: Duration = Duration::from_secs(10);

/// The stream's identity and the range of sequences it holds, read in one request.
#[derive(Debug, Clone)]
pub(super) struct StreamState {
    pub(super) incarnation: StreamIncarnation,
    pub(super) first_sequence: u64,
    pub(super) last_sequence: u64,
    /// `max_age` of a stream with replicas.
    pub(super) replicated_max_age: Option<Duration>,
}

/// Refuse a stream whose server removes messages other than from its head: on such a stream a
/// message after the cursor can vanish unread with no sign in the stream's state.
pub(super) fn admit_settings(config: &stream::Config) -> Result<(), ConnectorError> {
    let reason = match config.retention {
        RetentionPolicy::Interest | RetentionPolicy::WorkQueue => {
            "its retention removes a message once it is read"
        }
        RetentionPolicy::Limits if config.max_messages_per_subject > 0 => {
            "max_msgs_per_subject removes older messages of a subject before they are read"
        }
        RetentionPolicy::Limits if config.allow_rollup => {
            "allow_rollup_hdrs lets a publisher remove unread messages"
        }
        RetentionPolicy::Limits if config.allow_message_ttl => {
            "allow_msg_ttl lets a message expire before older ones are read"
        }
        RetentionPolicy::Limits
            if replicated_max_age(config)
                .is_some_and(|max_age| max_age <= SERVER_CLOCK_MARGIN * 2) =>
        {
            "its servers expire messages by their own clocks, and max_age leaves no message \
             twenty seconds clear of expiry"
        }
        RetentionPolicy::Limits => return Ok(()),
    };
    Err(ConnectorError::ConfigurationError(format!(
        "[LDB-5049] consumer.mode=replay cannot read stream '{}': {reason}",
        config.name
    )))
}

impl StreamState {
    /// The state in `info`, refusing settings under which the server removes unread messages by
    /// itself.
    pub(super) fn from_info(info: &stream::Info) -> Result<Self, ConnectorError> {
        admit_settings(&info.config)?;
        Ok(Self {
            incarnation: StreamIncarnation {
                name: info.config.name.clone(),
                created_unix_nanos: info.created.unix_timestamp_nanos(),
            },
            first_sequence: info.state.first_sequence,
            last_sequence: info.state.last_sequence,
            replicated_max_age: replicated_max_age(&info.config),
        })
    }

    /// Refuse a position that retention has passed: messages after it may be gone unread.
    pub(super) fn require_retained(&self, position: ReplayPosition) -> Result<(), ConnectorError> {
        match position {
            ReplayPosition::Next(next) if self.first_sequence > next => {
                Err(ConnectorError::InvalidState {
                    expected: format!(
                        "stream '{}' to retain sequence {next}, the replay position",
                        self.incarnation.name
                    ),
                    actual: format!(
                        "retention removed it: the stream starts at sequence {}",
                        self.first_sequence
                    ),
                })
            }
            ReplayPosition::Retained | ReplayPosition::Next(_) => Ok(()),
        }
    }

    /// Refuse a fetch that began at `started_at` when retention passed a sequence it did not
    /// deliver. Sequences delivered one after another from `started_at` were read before
    /// retention removed them; sequences below it were read before the fetch.
    pub(super) fn require_fetch_retained(
        &self,
        started_at: ReplayPosition,
        delivered: impl IntoIterator<Item = u64>,
    ) -> Result<(), ConnectorError> {
        let ReplayPosition::Next(mut covered) = started_at else {
            return Ok(());
        };
        for sequence in delivered {
            if sequence < covered {
                continue;
            }
            if sequence != covered {
                break;
            }
            covered += 1;
        }
        self.require_retained(ReplayPosition::Next(covered))
    }

    /// Refuse a fetch from `started_at` whose oldest message at or after it, published at
    /// `oldest`, is within the margin of `max_age`: the server the consumer reads may have
    /// removed it unread while the leader still holds it.
    pub(super) fn require_clear_of_age_limit(
        &self,
        started_at: u64,
        oldest: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<(), ConnectorError> {
        let Some(max_age) = self.replicated_max_age else {
            return Ok(());
        };
        if !near_age_limit(max_age, oldest, now) {
            return Ok(());
        }
        Err(ConnectorError::InvalidState {
            expected: format!(
                "the messages of stream '{}' from sequence {started_at}, the replay position, \
                 more than {SERVER_CLOCK_MARGIN:?} from its max_age of {max_age:?}",
                self.incarnation.name
            ),
            actual: format!(
                "the oldest is within {SERVER_CLOCK_MARGIN:?} of expiry; each server of the \
                 stream expires messages by its own clock, so the server the consumer reads may \
                 have removed it unread"
            ),
        })
    }
}

/// `max_age` of a stream with replicas, whose servers expire messages by their own clocks.
fn replicated_max_age(config: &stream::Config) -> Option<Duration> {
    (config.num_replicas > 1 && !config.max_age.is_zero()).then_some(config.max_age)
}

/// The publish time after which a message stays more than twice the margin from `max_age` at
/// `now`. A start that has read nothing reads from it, and a reader whose last message was
/// published before it looks up the age of the oldest unread one: each leader stamps a message with
/// its own clock, so a later sequence may carry a time up to the clocks' difference earlier.
pub(super) fn clear_of_expiry_after(max_age: Duration, now: OffsetDateTime) -> OffsetDateTime {
    now - max_age.saturating_sub(SERVER_CLOCK_MARGIN * 2)
}

/// Whether, on a stream with replicas and `replicated_max_age`, the messages after one published
/// at `reference` need the age of the oldest unread one. Without a reference, they do.
pub(super) fn may_near_age_limit(
    replicated_max_age: Option<Duration>,
    reference: Option<OffsetDateTime>,
    now: OffsetDateTime,
) -> bool {
    replicated_max_age.is_some_and(|max_age| {
        reference.is_none_or(|published| published <= clear_of_expiry_after(max_age, now))
    })
}

fn near_age_limit(max_age: Duration, published: OffsetDateTime, now: OffsetDateTime) -> bool {
    now - published >= max_age.saturating_sub(SERVER_CLOCK_MARGIN)
}
