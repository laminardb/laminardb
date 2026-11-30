//! The replay cursor: which stream incarnation a source reads and where it reads next, for the
//! whole filter or, with `splits`, for each channel.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use crate::checkpoint::SourceCheckpoint;
use crate::error::ConnectorError;

const CONNECTOR: &str = "nats";
const NEXT_SEQUENCE_KEY: &str = "next_sequence";
const START_KEY: &str = "start";
const RETAINED_START: &str = "retained";
const STREAM_KEY: &str = "stream";
const STREAM_CREATED_KEY: &str = "stream_created";
const SPLITS_KEY: &str = "splits";
const PARTITION_DESTINATION_KEY: &str = "partition_destination";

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

    /// Refuse a cursor written for `cursor`, another stream or another incarnation of this one.
    pub(super) fn require(&self, cursor: &Self) -> Result<(), ConnectorError> {
        if self == cursor {
            return Ok(());
        }
        let actual = if self.name == cursor.name {
            "it was deleted and recreated"
        } else {
            "the source reads another stream"
        };
        Err(ConnectorError::InvalidState {
            expected: format!(
                "stream '{}' created at {} ns",
                cursor.name, cursor.created_unix_nanos
            ),
            actual: format!(
                "stream '{}' created at {} ns: {actual}",
                self.name, self.created_unix_nanos
            ),
        })
    }
}

/// Where a replay source reads next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplayPosition {
    /// The oldest message the stream retains when reading begins. A `deliver.policy=all` start
    /// stays here until a fetch delivers a match or an idle scan moves past the stream's end:
    /// nothing has been read before it.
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

    /// Whether the message at `sequence` lies below the position, so it was read already.
    pub(super) fn has_passed(self, sequence: u64) -> bool {
        matches!(self, Self::Next(next) if sequence < next)
    }

    /// Store under the offset keys of `channel`, or of the whole filter without one.
    fn write(self, checkpoint: &mut SourceCheckpoint, channel: Option<u32>) {
        match self {
            Self::Retained => checkpoint.set_offset(offset_key(START_KEY, channel), RETAINED_START),
            Self::Next(sequence) => {
                checkpoint.set_offset(offset_key(NEXT_SEQUENCE_KEY, channel), sequence.to_string());
            }
        }
    }

    /// The one position stored under the offset keys of `channel`.
    fn read(checkpoint: &SourceCheckpoint, channel: Option<u32>) -> Option<Self> {
        match (
            checkpoint.get_offset(&offset_key(NEXT_SEQUENCE_KEY, channel)),
            checkpoint.get_offset(&offset_key(START_KEY, channel)),
        ) {
            (Some(next), None) => next
                .parse::<u64>()
                .ok()
                .filter(|next| *next > 0)
                .map(Self::Next),
            (None, Some(RETAINED_START)) => Some(Self::Retained),
            _ => None,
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
        let mut checkpoint = stream_checkpoint(&self.stream);
        self.position.write(&mut checkpoint, None);
        checkpoint
            .set_input_channels(vec![self.stream.channel()])
            .expect("a stream incarnation is a non-empty channel identity");
        checkpoint
    }

    /// Decode a cursor; the caller checks its stream against the stream it opened.
    pub(super) fn from_checkpoint(checkpoint: &SourceCheckpoint) -> Result<Self, ConnectorError> {
        let invalid = || invalid_cursor("a NATS replay cursor", checkpoint);
        if checkpoint.get_metadata(SPLITS_KEY).is_some() {
            return Err(ConnectorError::ConfigurationError(
                "the NATS checkpoint was written with splits; the source has none".into(),
            ));
        }
        let stream = checkpoint_stream(checkpoint).ok_or_else(invalid)?;
        let position = ReplayPosition::read(checkpoint, None).ok_or_else(invalid)?;
        Ok(Self { stream, position })
    }
}

/// The stream, partition layout and channel count every position of a split cursor belongs to.
pub(super) struct SplitLayout<'a> {
    pub(super) stream: &'a StreamIncarnation,
    pub(super) partition_destination: &'a str,
    pub(super) splits: NonZeroU32,
}

impl SplitLayout<'_> {
    /// A cursor of `positions`, one per channel this node reads; the caller binds its channels.
    pub(super) fn checkpoint(&self, positions: &BTreeMap<u32, ReplayPosition>) -> SourceCheckpoint {
        let mut checkpoint = stream_checkpoint(self.stream);
        checkpoint.set_metadata(SPLITS_KEY, self.splits.to_string());
        checkpoint.set_metadata(PARTITION_DESTINATION_KEY, self.partition_destination);
        for (channel, position) in positions {
            position.write(&mut checkpoint, Some(*channel));
        }
        checkpoint
    }

    /// Every channel's position in a cursor that covers all of them: a single-node checkpoint or
    /// a cluster cut merged from every participant. `channels` are the channel identities.
    pub(super) fn positions(
        &self,
        checkpoint: &SourceCheckpoint,
        channels: &[Vec<u8>],
    ) -> Result<Vec<ReplayPosition>, ConnectorError> {
        let invalid = || invalid_cursor("a NATS split replay cursor", checkpoint);
        let splits = checkpoint.get_metadata(SPLITS_KEY);
        if splits != Some(self.splits.to_string().as_str()) {
            return Err(ConnectorError::ConfigurationError(format!(
                "the NATS checkpoint has {} splits, the source is configured with {}",
                splits.unwrap_or("no"),
                self.splits
            )));
        }
        self.stream
            .require(&checkpoint_stream(checkpoint).ok_or_else(invalid)?)?;
        let destination = checkpoint.get_metadata(PARTITION_DESTINATION_KEY);
        if destination != Some(self.partition_destination) {
            return Err(ConnectorError::InvalidState {
                expected: format!(
                    "positions over the partitions '{}' of stream '{}'",
                    self.partition_destination, self.stream.name
                ),
                actual: format!(
                    "the checkpoint holds positions over '{}': the subject transform changed",
                    destination.unwrap_or("none")
                ),
            });
        }
        if checkpoint.input_channels() != Some(channels)
            || checkpoint.offsets().len() != channels.len()
        {
            return Err(invalid());
        }
        (0..self.splits.get())
            .map(|channel| ReplayPosition::read(checkpoint, Some(channel)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)
    }
}

/// `base` for the whole filter, `base.<channel>` for one channel of a split.
fn offset_key(base: &str, channel: Option<u32>) -> String {
    match channel {
        None => base.to_owned(),
        Some(channel) => format!("{base}.{channel}"),
    }
}

fn stream_checkpoint(stream: &StreamIncarnation) -> SourceCheckpoint {
    let mut checkpoint = SourceCheckpoint::new();
    checkpoint.set_metadata("connector", CONNECTOR);
    checkpoint.set_metadata(STREAM_KEY, &stream.name);
    checkpoint.set_metadata(STREAM_CREATED_KEY, stream.created_unix_nanos.to_string());
    checkpoint
}

fn checkpoint_stream(checkpoint: &SourceCheckpoint) -> Option<StreamIncarnation> {
    if checkpoint.get_metadata("connector") != Some(CONNECTOR) {
        return None;
    }
    Some(StreamIncarnation {
        name: checkpoint.get_metadata(STREAM_KEY)?.to_owned(),
        created_unix_nanos: checkpoint
            .get_metadata(STREAM_CREATED_KEY)?
            .parse::<i128>()
            .ok()?,
    })
}

fn invalid_cursor(expected: &str, checkpoint: &SourceCheckpoint) -> ConnectorError {
    ConnectorError::InvalidState {
        expected: expected.into(),
        actual: format!(
            "offsets {:?}, metadata {:?}",
            checkpoint.offsets(),
            checkpoint.metadata()
        ),
    }
}
