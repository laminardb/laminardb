//! The replay cursor: which stream incarnation a source reads and where it reads next.

use crate::checkpoint::SourceCheckpoint;
use crate::error::ConnectorError;

const CONNECTOR: &str = "nats";
const NEXT_SEQUENCE_KEY: &str = "next_sequence";
const START_KEY: &str = "start";
const RETAINED_START: &str = "retained";
const STREAM_KEY: &str = "stream";
const STREAM_CREATED_KEY: &str = "stream_created";

/// One incarnation of a stream. A deleted and recreated stream restarts at sequence 1, so its
/// creation time tells the two apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StreamIncarnation {
    pub(super) name: String,
    pub(super) created_unix_nanos: i128,
}

impl StreamIncarnation {
    /// The source's one input channel: the incarnation it reads.
    pub(super) fn channel(&self) -> Vec<u8> {
        format!("{}@{}", self.name, self.created_unix_nanos).into_bytes()
    }
}

/// Where a replay source reads next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplayPosition {
    /// The oldest message the stream retains when reading begins. A `deliver.policy=all` start
    /// stays here until it reads a message: nothing has been read, so nothing can be missed.
    Retained,
    /// Every message matching the filter with a lower stream sequence has been read.
    Next(u64),
}

impl ReplayPosition {
    /// The position after one more read or scanned-through sequence.
    pub(super) fn past(self, sequence: u64) -> Self {
        let next = sequence.saturating_add(1);
        match self {
            Self::Next(current) if current >= next => self,
            Self::Retained | Self::Next(_) => Self::Next(next),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ReplayCursor {
    pub(super) stream: StreamIncarnation,
    pub(super) position: ReplayPosition,
}

impl ReplayCursor {
    pub(super) fn to_checkpoint(&self) -> SourceCheckpoint {
        let mut checkpoint = SourceCheckpoint::new();
        match self.position {
            ReplayPosition::Retained => checkpoint.set_offset(START_KEY, RETAINED_START),
            ReplayPosition::Next(sequence) => {
                checkpoint.set_offset(NEXT_SEQUENCE_KEY, sequence.to_string());
            }
        }
        checkpoint.set_metadata("connector", CONNECTOR);
        checkpoint.set_metadata(STREAM_KEY, &self.stream.name);
        checkpoint.set_metadata(
            STREAM_CREATED_KEY,
            self.stream.created_unix_nanos.to_string(),
        );
        checkpoint
            .set_input_channels(vec![self.stream.channel()])
            .expect("a stream incarnation is a non-empty channel identity");
        checkpoint
    }

    /// Decode a cursor; the caller checks its stream against the stream it opened.
    pub(super) fn from_checkpoint(checkpoint: &SourceCheckpoint) -> Result<Self, ConnectorError> {
        let invalid = || ConnectorError::InvalidState {
            expected: "a NATS replay cursor".into(),
            actual: format!(
                "offsets {:?}, metadata {:?}",
                checkpoint.offsets(),
                checkpoint.metadata()
            ),
        };
        if checkpoint.get_metadata("connector") != Some(CONNECTOR) {
            return Err(invalid());
        }
        let name = checkpoint.get_metadata(STREAM_KEY).ok_or_else(invalid)?;
        let created_unix_nanos = checkpoint
            .get_metadata(STREAM_CREATED_KEY)
            .and_then(|created| created.parse::<i128>().ok())
            .ok_or_else(invalid)?;
        let position = match (
            checkpoint.get_offset(NEXT_SEQUENCE_KEY),
            checkpoint.get_offset(START_KEY),
        ) {
            (Some(next), None) => next
                .parse::<u64>()
                .ok()
                .filter(|next| *next > 0)
                .map(ReplayPosition::Next),
            (None, Some(RETAINED_START)) => Some(ReplayPosition::Retained),
            _ => None,
        }
        .ok_or_else(invalid)?;
        Ok(Self {
            stream: StreamIncarnation {
                name: name.to_owned(),
                created_unix_nanos,
            },
            position,
        })
    }
}
