//! Replay mode: the source's checkpoints own its position, a stream sequence, and every open
//! reads from it through a new ephemeral consumer that sends no acks. Nothing is held on the
//! broker, so any node may read the stream and a stale reader's output cannot commit.
//!
//! The cursor is scanned-through: every message matching the filter below it has been returned
//! in a batch. A reader moves it past each message it hands over and, on an idle stream, past
//! sequences it has proven hold no match (see [`ReplayReader::scan_idle`]). After every fetch the
//! reader checks that retention has not passed the position the fetch started from, so a reader
//! that fell behind retention faults instead of skipping.

mod cursor;
mod history;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_nats::jetstream::consumer::{self, pull, DeliverPolicy as NatsDeliverPolicy};
use async_nats::jetstream::stream::{ConsumerError, ConsumerErrorKind, RawMessageErrorKind};
use async_nats::jetstream::{self, ErrorCode};
use bytes::Bytes;
use crossfire::{mpsc, AsyncRx, MAsyncTx, TryRecvError};
use futures_util::StreamExt;
use tokio::sync::{watch, Notify};
use tracing::warn;

use super::configuration::{filter_subjects, map_deliver_policy};
use super::{
    entropy_now, fetch_backoff, open_stream, poll_consumer_lag, shutdown_requested, TaskWait,
    TrackedTask, CLOSE_DRAIN_TIMEOUT,
};
use crate::checkpoint::SourceCheckpoint;
use crate::connector::{ConnectorTaskOwner, SourceBatch, SourceRowPositions};
use crate::error::{ConnectorError, SerdeError};
use crate::nats::config::{DeliverPolicy, NatsSourceConfig};
use crate::nats::metrics::NatsSourceMetrics;
use crate::nats::setup::classify_create_consumer_error;
use crate::serde::{Format, RecordDeserializer};

use cursor::{ReplayCursor, ReplayPosition};
use history::StreamState;

/// A consumer the reader stops fetching from (after a restart or a gap) is removed by the
/// server once it has been idle this long.
const CONSUMER_INACTIVE_THRESHOLD: Duration = Duration::from_secs(30);
/// Fetch failures in a row after which the reader replaces its consumer.
const RECREATE_AFTER_FAILURES: u32 = 3;
/// How long the reader waits to delete a consumer it stopped reading.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(2);

/// One item the reader hands over, in stream order.
enum ReplayItem {
    Message {
        sequence: u64,
        payload: Bytes,
    },
    /// No message matching the filter lies at or below this sequence beyond those handed over.
    ScannedThrough(u64),
    Fault(ConnectorError),
}

/// A replay source's open stream: the reader task and the cursor of what it handed over.
pub(super) struct ReplaySession {
    deserializer: Box<dyn RecordDeserializer>,
    rx: AsyncRx<mpsc::Array<ReplayItem>>,
    shutdown: watch::Sender<bool>,
    reader: TrackedTask,
    cursor: ReplayCursor,
}

impl ReplaySession {
    /// Open at `cursor`, a committed or sealed cursor, or at the configured `deliver.policy`.
    pub(super) async fn open(
        cfg: &NatsSourceConfig,
        cursor: Option<&SourceCheckpoint>,
        deserializer: Box<dyn RecordDeserializer>,
        owner: &ConnectorTaskOwner,
        data_ready: &Arc<Notify>,
        metrics: &NatsSourceMetrics,
    ) -> Result<Self, ConnectorError> {
        let stream = open_stream(cfg, owner).await?;
        let state = StreamState::from_info(stream.cached_info())?;
        let cursor = match cursor {
            None => ReplayCursor {
                stream: state.incarnation.clone(),
                position: configured_position(cfg, &stream, &state).await?,
            },
            Some(checkpoint) => restored_cursor(&state, checkpoint)?,
        };
        state.require_retained(cursor.position)?;

        let (tx, rx) = mpsc::bounded_async::<ReplayItem>(cfg.fetch_batch * 2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let reader = ReplayReader {
            stream,
            incarnation: cursor.stream.clone(),
            filters: filter_subjects(cfg),
            position: cursor.position,
            tx,
            shutdown: shutdown_rx,
            data_ready: Arc::clone(data_ready),
            metrics: metrics.clone(),
            batch_size: cfg.fetch_batch,
            max_wait: cfg.fetch_max_wait,
            lag_poll_interval: cfg.lag_poll_interval,
        };
        let reader = TrackedTask::spawn(owner, "jetstream-replay-reader", reader.run())?;
        Ok(Self {
            deserializer,
            rx,
            shutdown,
            reader,
            cursor,
        })
    }

    pub(super) fn checkpoint(&self) -> SourceCheckpoint {
        self.cursor.to_checkpoint()
    }

    /// Hand over up to `max_records` messages as one row each, moving the cursor past them only
    /// once the batch is built.
    pub(super) fn poll(
        &mut self,
        max_records: usize,
        schema: &SchemaRef,
        metrics: &NatsSourceMetrics,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        let mut position = self.cursor.position;
        let mut sequences = Vec::new();
        let mut payloads: Vec<Bytes> = Vec::new();
        let mut reader_stopped = false;
        while payloads.len() < max_records {
            match self.rx.try_recv() {
                Ok(ReplayItem::Message { sequence, payload }) => {
                    position = position.past(sequence);
                    sequences.push(sequence);
                    payloads.push(payload);
                }
                Ok(ReplayItem::ScannedThrough(sequence)) => position = position.past(sequence),
                Ok(ReplayItem::Fault(error)) => return Err(error),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    reader_stopped = true;
                    break;
                }
            }
        }
        if payloads.is_empty() {
            self.cursor.position = position;
            if reader_stopped {
                return Err(ConnectorError::ReadError(
                    "NATS replay reader task terminated unexpectedly".into(),
                ));
            }
            return Ok(None);
        }
        let records: Vec<&[u8]> = payloads.iter().map(Bytes::as_ref).collect();
        let batch = self.decode(&records, &sequences, schema)?;
        self.cursor.position = position;
        metrics.record_poll(
            records.len() as u64,
            records.iter().map(|record| record.len() as u64).sum(),
        );
        Ok(Some(batch))
    }

    fn decode(
        &self,
        records: &[&[u8]],
        sequences: &[u64],
        schema: &SchemaRef,
    ) -> Result<SourceBatch, ConnectorError> {
        let batch = match self.deserializer.format() {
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
                batch
            }
            // Other decoders read one payload at a time anyway; check each.
            _ => self.decode_each(records, sequences, schema)?,
        };
        let channel = self.cursor.stream.channel();
        SourceBatch::positioned(
            batch,
            SourceRowPositions::of_sequences(&channel, sequences)?,
        )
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
            expected: format!("decodable messages in stream '{}'", self.cursor.stream.name),
            actual: format!("{failed} does not decode: {error}"),
        }
    }

    pub(super) async fn close(mut self) {
        let deadline = tokio::time::Instant::now() + CLOSE_DRAIN_TIMEOUT;
        self.shutdown.send_replace(true);
        match self.reader.wait_until(deadline).await {
            TaskWait::Completed(Ok(())) => {}
            TaskWait::Completed(Err(error)) => {
                warn!(%error, "NATS replay reader task failed while closing");
            }
            TaskWait::TimedOut => warn!(
                "NATS replay reader exceeded its close deadline; its tracked reaper retains \
                 shutdown ownership"
            ),
        }
    }
}

impl Drop for ReplaySession {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        self.reader.retire();
    }
}

fn restored_cursor(
    state: &StreamState,
    checkpoint: &SourceCheckpoint,
) -> Result<ReplayCursor, ConnectorError> {
    let cursor = ReplayCursor::from_checkpoint(checkpoint)?;
    state.require_incarnation(&cursor.stream)?;
    Ok(cursor)
}

/// The position a source starts sealed from, resolved from the stream's state alone. `all` seals
/// the stream's first sequence, so installation refuses it once retention has passed it.
fn sealed_position(
    cfg: &NatsSourceConfig,
    state: &StreamState,
) -> Result<ReplayPosition, ConnectorError> {
    match cfg.deliver_policy {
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

fn start_policy(position: ReplayPosition) -> NatsDeliverPolicy {
    match position {
        ReplayPosition::Retained => NatsDeliverPolicy::All,
        ReplayPosition::Next(start_sequence) => {
            NatsDeliverPolicy::ByStartSequence { start_sequence }
        }
    }
}

/// An ephemeral consumer that sends no acks, with one replica in memory: it holds nothing the
/// source relies on, since the source keeps its own position.
fn consumer_config(filters: &[String], deliver_policy: NatsDeliverPolicy) -> pull::Config {
    pull::Config {
        filter_subjects: filters.to_vec(),
        deliver_policy,
        ack_policy: consumer::AckPolicy::None,
        inactive_threshold: CONSUMER_INACTIVE_THRESHOLD,
        memory_storage: true,
        num_replicas: 1,
        ..Default::default()
    }
}

fn one_row_per_message(actual: String) -> ConnectorError {
    ConnectorError::InvalidState {
        expected: "one row per message in consumer.mode=replay".into(),
        actual,
    }
}

fn is_consumer_limit(error: &ConsumerError) -> bool {
    matches!(
        error.kind(),
        ConsumerErrorKind::JetStream(error)
            if error.error_code() == ErrorCode::MAXIMUM_CONSUMERS_LIMIT
    )
}

/// How a consumer's reads ended.
enum ReadEnd {
    /// Replace the consumer at the reader's position.
    Recreate,
    Shutdown,
}

/// The messages one fetch delivered, and whether the consumer delivered them without a gap.
struct Fetched {
    messages: Vec<(u64, Bytes)>,
    intact: bool,
}

/// One fetch. A delivery error or a consumer-sequence gap ends it as not intact; the
/// messages before it stand.
async fn fetch(
    consumer: &consumer::Consumer<pull::Config>,
    batch_size: usize,
    max_wait: Duration,
    next_consumer_sequence: &mut u64,
) -> Result<Fetched, ConnectorError> {
    let mut batch = consumer
        .fetch()
        .max_messages(batch_size)
        .expires(max_wait)
        .messages()
        .await
        .map_err(|error| ConnectorError::ReadError(format!("NATS replay fetch: {error}")))?;
    let mut messages = Vec::with_capacity(batch_size);
    while let Some(delivery) = batch.next().await {
        let delivered = delivery.ok().and_then(|message| {
            let info = message.info().ok()?;
            let sequences = (info.consumer_sequence, info.stream_sequence);
            Some((sequences, message.message.payload))
        });
        match delivered {
            Some(((consumer_sequence, stream_sequence), payload))
                if consumer_sequence == *next_consumer_sequence =>
            {
                *next_consumer_sequence += 1;
                messages.push((stream_sequence, payload));
            }
            _ => {
                return Ok(Fetched {
                    messages,
                    intact: false,
                })
            }
        }
    }
    Ok(Fetched {
        messages,
        intact: true,
    })
}

struct ReplayReader {
    stream: jetstream::stream::Stream,
    incarnation: cursor::StreamIncarnation,
    filters: Vec<String>,
    /// What this reader has handed over, scanned-through; a new consumer starts here.
    position: ReplayPosition,
    tx: MAsyncTx<mpsc::Array<ReplayItem>>,
    shutdown: watch::Receiver<bool>,
    data_ready: Arc<Notify>,
    metrics: NatsSourceMetrics,
    batch_size: usize,
    max_wait: Duration,
    /// `Duration::ZERO` disables the lag poll.
    lag_poll_interval: Duration,
}

impl ReplayReader {
    async fn run(mut self) {
        let mut failures = 0u32;
        while !shutdown_requested(&self.shutdown) {
            let config = consumer_config(&self.filters, start_policy(self.position));
            let created = tokio::select! {
                biased;
                _ = self.shutdown.changed() => return,
                created = self.stream.create_consumer(config) => created,
            };
            let consumer = match created {
                Ok(consumer) => consumer,
                Err(error) => {
                    // A stream at its consumer limit frees a slot once an earlier consumer, of
                    // this source or another, is deleted or expires.
                    let at_limit = is_consumer_limit(&error);
                    let error = classify_create_consumer_error(&error, "replay consumer");
                    if !error.is_transient() && !at_limit {
                        self.hand_over(ReplayItem::Fault(error)).await;
                        return;
                    }
                    warn!(%error, "NATS replay consumer creation failed; retrying");
                    failures += 1;
                    if !self.back_off(failures).await {
                        return;
                    }
                    continue;
                }
            };
            let end = self.read(&consumer).await;
            self.release(&consumer).await;
            match end {
                Ok(ReadEnd::Recreate) => {}
                Ok(ReadEnd::Shutdown) => return,
                Err(fault) => {
                    self.hand_over(ReplayItem::Fault(fault)).await;
                    return;
                }
            }
        }
    }

    /// Fetch from `consumer` until it must be replaced. Errors are faults: the stream no longer
    /// holds what the position promises.
    async fn read(
        &mut self,
        consumer: &consumer::Consumer<pull::Config>,
    ) -> Result<ReadEnd, ConnectorError> {
        let mut next_consumer_sequence = 1u64;
        let mut failures = 0u32;
        let mut last_lag_poll = Instant::now();
        loop {
            let started_at = self.position;
            let fetch = fetch(
                consumer,
                self.batch_size,
                self.max_wait,
                &mut next_consumer_sequence,
            );
            let fetched = tokio::select! {
                biased;
                _ = self.shutdown.changed() => return Ok(ReadEnd::Shutdown),
                fetched = fetch => fetched,
            };
            let fetched = match fetched {
                Ok(fetched) => fetched,
                Err(error) => {
                    self.metrics.record_fetch_error();
                    warn!(%error, "NATS replay fetch failed");
                    failures += 1;
                    if failures >= RECREATE_AFTER_FAILURES || !self.back_off(failures).await {
                        return Ok(ReadEnd::Recreate);
                    }
                    continue;
                }
            };
            // A consumer sends no message twice, so delivered messages that cannot be checked are
            // read again by the consumer that replaces this one, from the unmoved position.
            let state = match history::observe(&self.stream).await {
                Ok(state) => state,
                Err(error) if error.is_transient() => {
                    warn!(%error, "NATS replay stream check failed; replacing the consumer");
                    self.back_off(1).await;
                    return Ok(ReadEnd::Recreate);
                }
                Err(error) => return Err(error),
            };
            state.require_incarnation(&self.incarnation)?;
            state.require_fetch_retained(
                started_at,
                fetched.messages.iter().map(|(sequence, _)| *sequence),
            )?;
            failures = 0;
            if fetched.messages.is_empty() {
                if fetched.intact && !self.scan_idle(&state).await? {
                    return Ok(ReadEnd::Shutdown);
                }
            } else if !self.forward(fetched.messages).await? {
                return Ok(ReadEnd::Shutdown);
            }
            if !fetched.intact {
                return Ok(ReadEnd::Recreate);
            }
            poll_consumer_lag(
                consumer,
                self.lag_poll_interval,
                &mut last_lag_poll,
                &self.metrics,
            )
            .await;
        }
    }

    /// Hand over messages in order; `false` once the source stopped listening.
    async fn forward(&mut self, messages: Vec<(u64, Bytes)>) -> Result<bool, ConnectorError> {
        for (sequence, payload) in messages {
            if let ReplayPosition::Next(next) = self.position {
                if sequence < next {
                    return Err(ConnectorError::Internal(format!(
                        "NATS replay consumer delivered sequence {sequence} below position {next}"
                    )));
                }
            }
            self.position = self.position.past(sequence);
            if !self
                .hand_over(ReplayItem::Message { sequence, payload })
                .await
            {
                return Ok(false);
            }
        }
        self.data_ready.notify_one();
        Ok(true)
    }

    /// On a fetch that found nothing, move the position past the stream's end when no match
    /// lies there. `state` was read after the fetch; a lookup from the position finds no match;
    /// a second read shows retention has not passed the position. Then every sequence up to
    /// `state.last_sequence` existed during the lookup and none matched. `false` once the
    /// source stopped listening.
    async fn scan_idle(&mut self, state: &StreamState) -> Result<bool, ConnectorError> {
        let ReplayPosition::Next(next) = self.position else {
            // Reading has begun and found nothing that matches: from here on retention may not
            // pass the stream's first sequence unread.
            let below = state.first_sequence.saturating_sub(1);
            self.position = self.position.past(below);
            return Ok(self.hand_over(ReplayItem::ScannedThrough(below)).await);
        };
        if state.last_sequence < next {
            return Ok(true);
        }
        for filter in &self.filters {
            let lookup = self
                .stream
                .raw_message_builder()
                .sequence(next)
                .next_by_subject(filter.clone())
                .send()
                .await;
            match lookup {
                Err(error) if error.kind() == RawMessageErrorKind::NoMessageFound => {}
                Ok(_) | Err(_) => return Ok(true),
            }
        }
        let after = match history::observe(&self.stream).await {
            Ok(after) => after,
            Err(error) if error.is_transient() => return Ok(true),
            Err(error) => return Err(error),
        };
        after.require_incarnation(&self.incarnation)?;
        if after.first_sequence > next {
            return Ok(true);
        }
        self.position = self.position.past(state.last_sequence);
        Ok(self
            .hand_over(ReplayItem::ScannedThrough(state.last_sequence))
            .await)
    }

    /// Delete a consumer this reader stopped reading, so it holds no consumer slot of the stream
    /// until the server expires it.
    async fn release(&self, consumer: &consumer::Consumer<pull::Config>) {
        let name = &consumer.cached_info().name;
        match tokio::time::timeout(RELEASE_TIMEOUT, self.stream.delete_consumer(name)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => warn!(%error, "NATS replay consumer was not deleted"),
            Err(_) => warn!("NATS replay consumer deletion timed out"),
        }
    }

    /// `false` once the source stopped listening.
    async fn hand_over(&mut self, item: ReplayItem) -> bool {
        tokio::select! {
            biased;
            _ = self.shutdown.changed() => false,
            sent = self.tx.send(item) => sent.is_ok(),
        }
    }

    /// `false` once shutdown was requested.
    async fn back_off(&mut self, failures: u32) -> bool {
        tokio::select! {
            biased;
            _ = self.shutdown.changed() => false,
            () = tokio::time::sleep(fetch_backoff(failures, entropy_now())) => true,
        }
    }
}
