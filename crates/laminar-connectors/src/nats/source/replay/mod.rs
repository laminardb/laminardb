//! Replay mode: the source's checkpoints own its position, a stream sequence, and every open
//! reads from it through a new ephemeral consumer that sends no acks. Nothing is held on the
//! broker, so any node may read the stream and a stale reader's output cannot commit.
//!
//! The cursor is scanned-through: every message matching the filter below it has been returned
//! in a batch. A reader moves it past each message it hands over and, on an idle stream, past
//! sequences it has proven hold no match. After every fetch the reader checks that retention has
//! not passed the position the fetch started from, so a reader that fell behind retention faults
//! instead of skipping. With `splits`, each channel of the stream's subject partitions has its own
//! reader and position.

mod cursor;
mod history;
mod partitions;
mod reader;
mod split;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_nats::jetstream;
use bytes::Bytes;
use laminar_core::checkpoint::AssignmentDrainId;
use tokio::sync::Notify;
use tracing::warn;

use super::configuration::{filter_subjects, map_deliver_policy};
use super::{only_split_replay_drains, open_stream};
use crate::checkpoint::SourceCheckpoint;
use crate::connector::split_ownership::SplitAssignment;
use crate::connector::{
    ConnectorTaskOwner, SourceBatch, SourceDrainSettlement, SourceRowPositions,
};
use crate::error::{ConnectorError, SerdeError};
use crate::nats::config::{DeliverPolicy, NatsSourceConfig};
use crate::nats::metrics::NatsSourceMetrics;
use crate::nats::setup::classify_create_consumer_error;
use crate::serde::{Format, RecordDeserializer};

use cursor::{ReplayCursor, ReplayPosition};
use history::StreamState;
use partitions::StreamPartitions;
use reader::{close_readers, consumer_config, ChannelReader, ReaderSettings, Taken};
use split::SplitInput;

/// Where a replay session starts and, in a cluster, which channels it may read.
pub(super) struct ReplayStart<'a> {
    /// A committed or sealed cursor; without one the configured `deliver.policy` applies.
    pub(super) cursor: Option<&'a SourceCheckpoint>,
    pub(super) source_name: &'a str,
    pub(super) assignment: Option<SplitAssignment>,
}

/// Where a session's channels start.
#[derive(Clone, Copy)]
enum StartFrom<'a> {
    /// The configured `deliver.policy`, the same for every channel.
    Configured(ReplayPosition),
    /// Where a committed or sealed cursor left each channel.
    Cursor(&'a SourceCheckpoint),
}

/// A replay source's open stream: its readers and the cursor of what they handed over.
pub(super) struct ReplaySession {
    deserializer: Box<dyn RecordDeserializer>,
    settings: Arc<ReaderSettings>,
    input: ReplayInput,
}

enum ReplayInput {
    /// The whole filter on one channel, index 0.
    Single {
        position: ReplayPosition,
        reader: ChannelReader,
    },
    /// One channel per subject partition.
    Split(Box<SplitInput>),
}

impl ReplaySession {
    pub(super) async fn open(
        cfg: &NatsSourceConfig,
        start: ReplayStart<'_>,
        deserializer: Box<dyn RecordDeserializer>,
        owner: &ConnectorTaskOwner,
        data_ready: &Arc<Notify>,
        metrics: &NatsSourceMetrics,
    ) -> Result<Self, ConnectorError> {
        let stream = open_stream(cfg, owner).await?;
        let state = StreamState::from_info(stream.cached_info())?;
        let partitions = cfg
            .splits
            .map(|splits| {
                StreamPartitions::of_stream(
                    &stream.cached_info().config,
                    splits,
                    &filter_subjects(cfg),
                )
            })
            .transpose()?
            .map(Arc::new);
        let from = match start.cursor {
            None => StartFrom::Configured(configured_position(cfg, &stream, &state).await?),
            Some(checkpoint) => StartFrom::Cursor(checkpoint),
        };
        let settings = Arc::new(ReaderSettings {
            stream,
            incarnation: state.incarnation.clone(),
            partitions: partitions.clone(),
            data_ready: Arc::clone(data_ready),
            metrics: metrics.clone(),
            batch_size: cfg.fetch_batch,
            max_wait: cfg.fetch_max_wait,
            lag_poll_interval: cfg.lag_poll_interval,
            replicated_max_age: state.replicated_max_age,
        });
        let input = match partitions {
            None => {
                let position = match from {
                    StartFrom::Configured(position) => position,
                    StartFrom::Cursor(checkpoint) => restored_cursor(&state, checkpoint)?.position,
                };
                state.require_retained(position)?;
                let reader = settings.spawn(filter_subjects(cfg), position, owner)?;
                ReplayInput::Single { position, reader }
            }
            Some(partitions) => {
                let mut split = SplitInput::restore(
                    start.source_name,
                    &state,
                    partitions,
                    from,
                    start.assignment,
                )?;
                split.sync_readers(&settings, owner)?;
                ReplayInput::Split(Box::new(split))
            }
        };
        Ok(Self {
            deserializer,
            settings,
            input,
        })
    }

    pub(super) fn checkpoint(&self) -> SourceCheckpoint {
        match &self.input {
            ReplayInput::Single { position, .. } => ReplayCursor {
                stream: self.settings.incarnation.clone(),
                position: *position,
            }
            .to_checkpoint(),
            ReplayInput::Split(split) => split.checkpoint(),
        }
    }

    /// Hand over up to `max_records` messages of one channel as one row each, moving the
    /// channel's position past them only once the batch is built.
    pub(super) fn poll(
        &mut self,
        max_records: usize,
        schema: &SchemaRef,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        let Some((channel, taken)) = self.take(max_records)? else {
            return Ok(None);
        };
        let records: Vec<&[u8]> = taken.payloads.iter().map(Bytes::as_ref).collect();
        let rows = self.decode(&records, &taken.sequences, schema)?;
        let batch = match &mut self.input {
            ReplayInput::Single { position, .. } => {
                let channel = self.settings.incarnation.channel();
                let rows = SourceBatch::positioned(
                    rows,
                    SourceRowPositions::of_sequences(&channel, &taken.sequences)?,
                )?;
                *position = taken.position;
                rows
            }
            ReplayInput::Split(split) => {
                let rows = SourceBatch::positioned(
                    rows,
                    SourceRowPositions::of_sequences(split.channel(channel), &taken.sequences)?,
                )?;
                split.advance(channel, taken.position)?;
                if split.is_cluster() {
                    rows.with_checkpoint(split.checkpoint())
                } else {
                    rows
                }
            }
        };
        self.settings.metrics.record_poll(
            records.len() as u64,
            records.iter().map(|record| record.len() as u64).sum(),
        );
        Ok(Some(batch))
    }

    fn take(&mut self, max_records: usize) -> Result<Option<(u32, Taken)>, ConnectorError> {
        match &mut self.input {
            ReplayInput::Single { position, reader } => {
                let taken = reader.take(*position, max_records)?;
                if taken.payloads.is_empty() {
                    *position = taken.position;
                    return Ok(None);
                }
                Ok(Some((0, taken)))
            }
            ReplayInput::Split(split) => split.take(max_records),
        }
    }

    /// Whether the owned channels follow the published assignment; always on one channel.
    pub(super) fn ready(&self) -> Result<bool, ConnectorError> {
        match &self.input {
            ReplayInput::Single { .. } => Ok(true),
            ReplayInput::Split(split) => split.ready(),
        }
    }

    pub(super) fn drive(&mut self, owner: &ConnectorTaskOwner) {
        if let ReplayInput::Split(split) = &mut self.input {
            split.drive(&self.settings, owner);
        }
    }

    pub(super) fn begin_drain(&mut self, round: AssignmentDrainId) -> Result<(), ConnectorError> {
        self.split_mut()?.begin_drain(round)
    }

    pub(super) fn drain_ready(&mut self, round: AssignmentDrainId) -> Result<bool, ConnectorError> {
        self.split_mut()?.drain_ready(round)
    }

    pub(super) fn finish_drain(
        &mut self,
        settlement: &SourceDrainSettlement,
        owner: &ConnectorTaskOwner,
    ) -> Result<(), ConnectorError> {
        let ReplayInput::Split(split) = &mut self.input else {
            return Err(only_split_replay_drains());
        };
        split.finish_drain(settlement, &self.settings, owner)
    }

    fn split_mut(&mut self) -> Result<&mut SplitInput, ConnectorError> {
        match &mut self.input {
            ReplayInput::Split(split) => Ok(split),
            ReplayInput::Single { .. } => Err(only_split_replay_drains()),
        }
    }

    fn decode(
        &self,
        records: &[&[u8]],
        sequences: &[u64],
        schema: &SchemaRef,
    ) -> Result<RecordBatch, ConnectorError> {
        match self.deserializer.format() {
            // These decoders turn each payload into exactly one row, so a batch whose row count
            // matches has its rows in message order.
            Format::Json | Format::Raw => {
                let batch = self
                    .deserializer
                    .deserialize_batch(records, schema)
                    .map_err(|error| self.decode_failure(records, sequences, schema, &error))?;
                if batch.num_rows() != records.len() {
                    return Err(one_row_per_message(format!(
                        "{} rows from {} messages",
                        batch.num_rows(),
                        records.len()
                    )));
                }
                Ok(batch)
            }
            // Other decoders read one payload at a time anyway; check each.
            _ => self.decode_each(records, sequences, schema),
        }
    }

    fn decode_each(
        &self,
        records: &[&[u8]],
        sequences: &[u64],
        schema: &SchemaRef,
    ) -> Result<RecordBatch, ConnectorError> {
        let mut batches = Vec::with_capacity(records.len());
        for (record, sequence) in records.iter().zip(sequences) {
            let batch = self
                .deserializer
                .deserialize(record, schema)
                .map_err(|error| self.undecodable(&format!("sequence {sequence}"), &error))?;
            if batch.num_rows() != 1 {
                return Err(one_row_per_message(format!(
                    "sequence {sequence} decoded to {} rows",
                    batch.num_rows()
                )));
            }
            batches.push(batch);
        }
        arrow_select::concat::concat_batches(schema, &batches)
            .map_err(|error| ConnectorError::Internal(format!("concatenate NATS rows: {error}")))
    }

    /// Name the first message that does not decode.
    fn decode_failure(
        &self,
        records: &[&[u8]],
        sequences: &[u64],
        schema: &SchemaRef,
        error: &SerdeError,
    ) -> ConnectorError {
        let failed = records
            .iter()
            .zip(sequences)
            .find(|(record, _)| self.deserializer.deserialize(record, schema).is_err())
            .map_or_else(
                || "a batch".to_owned(),
                |(_, sequence)| format!("sequence {sequence}"),
            );
        self.undecodable(&failed, error)
    }

    /// Replay reads an undecodable message again on every recovery, so the source stops until an
    /// operator removes it or starts a pipeline after it.
    fn undecodable(&self, failed: &str, error: &SerdeError) -> ConnectorError {
        ConnectorError::InvalidState {
            expected: format!(
                "decodable messages in stream '{}'",
                self.settings.incarnation.name
            ),
            actual: format!("{failed} does not decode: {error}"),
        }
    }

    pub(super) async fn close(self) {
        match self.input {
            ReplayInput::Single { reader, .. } => close_readers([reader]).await,
            ReplayInput::Split(split) => close_readers(split.into_readers()).await,
        }
    }
}

fn restored_cursor(
    state: &StreamState,
    checkpoint: &SourceCheckpoint,
) -> Result<ReplayCursor, ConnectorError> {
    let cursor = ReplayCursor::from_checkpoint(checkpoint)?;
    state.incarnation.require(&cursor.stream)?;
    Ok(cursor)
}

/// The position a source starts sealed from, resolved from the stream's state alone. `all` seals
/// the stream's first sequence, so installation refuses it once retention has passed it. On a
/// stream with replicas and `max_age` that sequence may already be gone from some servers, and
/// the time that would place a start clear of them resolves only by creating a consumer.
fn sealed_position(
    cfg: &NatsSourceConfig,
    state: &StreamState,
) -> Result<ReplayPosition, ConnectorError> {
    match cfg.deliver_policy {
        DeliverPolicy::All if state.replicated_max_age.is_some() => Err(super::err(
            "[LDB-5057] a NATS source added to a running cluster cannot start from \
             deliver.policy=all on a stream with replicas and max_age: its oldest messages may \
             already be gone from some of the stream's servers",
        )),
        DeliverPolicy::All => Ok(ReplayPosition::Next(state.first_sequence.max(1))),
        DeliverPolicy::New => Ok(ReplayPosition::Next(state.last_sequence + 1)),
        DeliverPolicy::ByStartSequence => {
            Ok(ReplayPosition::Next(cfg.start_sequence.unwrap_or(1).max(1)))
        }
        DeliverPolicy::ByStartTime => Err(super::err(
            "[LDB-5057] a NATS source added to a running cluster cannot start from \
             deliver.policy=by_start_time: a time resolves to a sequence only by creating a \
             consumer",
        )),
    }
}

/// The configured start of a source with no cursor. A start time resolves to the sequence the
/// server starts a consumer created with it from.
async fn configured_position(
    cfg: &NatsSourceConfig,
    stream: &jetstream::stream::Stream,
    state: &StreamState,
) -> Result<ReplayPosition, ConnectorError> {
    match cfg.deliver_policy {
        DeliverPolicy::All => return Ok(ReplayPosition::Retained),
        DeliverPolicy::New | DeliverPolicy::ByStartSequence => {
            return sealed_position(cfg, state);
        }
        DeliverPolicy::ByStartTime => {}
    }
    let probe = stream
        .create_consumer(consumer_config(
            &filter_subjects(cfg),
            map_deliver_policy(cfg)?,
        ))
        .await
        .map_err(|error| classify_create_consumer_error(&error, "replay start probe"))?;
    let start = probe.cached_info().delivered.stream_sequence + 1;
    let name = probe.cached_info().name.clone();
    if let Err(error) = stream.delete_consumer(&name).await {
        warn!(%error, "NATS replay start probe was not deleted; the server removes it when idle");
    }
    Ok(ReplayPosition::Next(start))
}

/// The cursor a source added to a running cluster starts from.
pub(super) async fn resolve_sealed_start(
    cfg: &NatsSourceConfig,
    owner: &ConnectorTaskOwner,
) -> Result<SourceCheckpoint, ConnectorError> {
    let stream = open_stream(cfg, owner).await?;
    let state = StreamState::from_info(stream.cached_info())?;
    let cursor = ReplayCursor {
        position: sealed_position(cfg, &state)?,
        stream: state.incarnation.clone(),
    };
    state.require_retained(cursor.position)?;
    Ok(cursor.to_checkpoint())
}

/// Refuse a sealed cursor whose stream was recreated or whose position retention passed.
pub(super) async fn validate_sealed_start(
    cfg: &NatsSourceConfig,
    owner: &ConnectorTaskOwner,
    checkpoint: &SourceCheckpoint,
) -> Result<(), ConnectorError> {
    let stream = open_stream(cfg, owner).await?;
    let state = StreamState::from_info(stream.cached_info())?;
    let cursor = restored_cursor(&state, checkpoint)?;
    state.require_retained(cursor.position)
}

fn one_row_per_message(actual: String) -> ConnectorError {
    ConnectorError::InvalidState {
        expected: "one row per message in consumer.mode=replay".into(),
        actual,
    }
}
