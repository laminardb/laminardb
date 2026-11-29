//! What a stream's settings and state let a replay source promise.
//!
//! The server skips silently past messages that retention removed before a reader reached them,
//! and filtered readers see sequence gaps anyway, so a gap proves nothing. The checks therefore
//! rest on two facts: a stream that removes messages only from its head (limits retention, no
//! per-subject limit, no rollups), and a first sequence that never decreases. Under them, a
//! position at or above the stream's first sequence still holds every message after it.

use async_nats::jetstream::stream::{self, RetentionPolicy};

use super::cursor::{ReplayPosition, StreamIncarnation};
use crate::error::ConnectorError;
use crate::nats::setup::classify_stream_info_error;

/// The stream's identity and the range of sequences it holds, read in one request.
#[derive(Debug, Clone)]
pub(super) struct StreamState {
    pub(super) incarnation: StreamIncarnation,
    pub(super) first_sequence: u64,
    pub(super) last_sequence: u64,
}

/// Read the stream's state. A transient error may succeed when retried; any other means the
/// stream is gone or no longer removes messages only from its head.
pub(super) async fn observe(
    stream: &async_nats::jetstream::stream::Stream,
) -> Result<StreamState, ConnectorError> {
    let info = stream
        .get_info()
        .await
        .map_err(|error| classify_stream_info_error(&error, &stream.cached_info().config.name))?;
    StreamState::from_info(&info)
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
        })
    }

    /// Refuse a cursor written for another stream or another incarnation of this one.
    pub(super) fn require_incarnation(
        &self,
        expected: &StreamIncarnation,
    ) -> Result<(), ConnectorError> {
        if self.incarnation == *expected {
            return Ok(());
        }
        let actual = if self.incarnation.name == expected.name {
            "it was deleted and recreated"
        } else {
            "the source reads another stream"
        };
        Err(ConnectorError::InvalidState {
            expected: format!(
                "stream '{}' created at {} ns",
                expected.name, expected.created_unix_nanos
            ),
            actual: format!(
                "stream '{}' created at {} ns: {actual}",
                self.incarnation.name, self.incarnation.created_unix_nanos
            ),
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
    /// retention removed them.
    pub(super) fn require_fetch_retained(
        &self,
        started_at: ReplayPosition,
        delivered: impl IntoIterator<Item = u64>,
    ) -> Result<(), ConnectorError> {
        let ReplayPosition::Next(mut covered) = started_at else {
            return Ok(());
        };
        for sequence in delivered {
            if sequence != covered {
                break;
            }
            covered += 1;
        }
        self.require_retained(ReplayPosition::Next(covered))
    }
}
