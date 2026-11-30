//! A channel's reader: the connector's own fetch loop over an ephemeral consumer, which hands
//! messages and scanned-through positions over in stream order through a bounded queue.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_nats::jetstream::consumer::{self, pull, DeliverPolicy as NatsDeliverPolicy};
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::{
    ConsumerError, ConsumerErrorKind, RawMessageError, RawMessageErrorKind,
};
use async_nats::jetstream::{self, ErrorCode};
use bytes::Bytes;
use crossfire::{mpsc, AsyncRx, MAsyncTx, TryRecvError};
use futures_util::StreamExt;
use time::OffsetDateTime;
use tokio::sync::{watch, Notify};
use tracing::warn;

use super::super::{
    entropy_now, fetch_backoff, poll_consumer_lag, shutdown_requested, TaskWait, TrackedTask,
    CLOSE_DRAIN_TIMEOUT,
};
use super::cursor::{ReplayPosition, StreamIncarnation};
use super::history::{clear_of_expiry_after, may_near_age_limit, StreamState};
use super::partitions::StreamPartitions;
use crate::connector::ConnectorTaskOwner;
use crate::error::ConnectorError;
use crate::nats::metrics::{ConsumerLagShare, NatsSourceMetrics};
use crate::nats::setup::{classify_create_consumer_error, classify_stream_info_error};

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

/// What every reader of a session reads with.
pub(super) struct ReaderSettings {
    pub(super) stream: jetstream::stream::Stream,
    pub(super) incarnation: StreamIncarnation,
    /// The partitions a split source opened the stream with; every stream check requires them
    /// unchanged.
    pub(super) partitions: Option<Arc<StreamPartitions>>,
    pub(super) data_ready: Arc<Notify>,
    pub(super) metrics: NatsSourceMetrics,
    pub(super) batch_size: usize,
    pub(super) max_wait: Duration,
    /// `Duration::ZERO` disables the lag poll.
    pub(super) lag_poll_interval: Duration,
    /// `max_age` of the stream when it has replicas, as the session opened it.
    pub(super) replicated_max_age: Option<Duration>,
}

impl ReaderSettings {
    /// Start reading the messages matching `filters` from `position`.
    pub(super) fn spawn(
        self: &Arc<Self>,
        filters: Vec<String>,
        position: ReplayPosition,
        owner: &ConnectorTaskOwner,
    ) -> Result<ChannelReader, ConnectorError> {
        let (tx, rx) = mpsc::bounded_async::<ReplayItem>(self.batch_size * 2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let reader = ReplayReader {
            settings: Arc::clone(self),
            filters,
            position,
            tx,
            shutdown: shutdown_rx,
            lag: self.metrics.consumer_lag_share(),
            replicated_max_age: self.replicated_max_age,
            last_published: None,
        };
        let task = TrackedTask::spawn(owner, "jetstream-replay-reader", reader.run())?;
        Ok(ChannelReader { rx, shutdown, task })
    }

    /// Read the stream's state and require the stream the session opened, still partitioned as
    /// it was. A transient error may succeed when retried; any other means the stream is gone,
    /// recreated, no longer removes messages only from its head, or repartitioned.
    async fn observe(&self) -> Result<StreamState, ConnectorError> {
        let info = self
            .stream
            .get_info()
            .await
            .map_err(|error| classify_stream_info_error(&error, &self.incarnation.name))?;
        let state = StreamState::from_info(&info)?;
        state.incarnation.require(&self.incarnation)?;
        if let Some(partitions) = &self.partitions {
            partitions.require_unchanged(&info.config)?;
        }
        Ok(state)
    }

    /// The first message at or after `sequence` whose subject matches `subject`, read on the
    /// stream leader.
    async fn next_message(
        &self,
        sequence: u64,
        subject: &str,
    ) -> Result<Option<StreamMessage>, RawMessageError> {
        let lookup = self
            .stream
            .raw_message_builder()
            .sequence(sequence)
            .next_by_subject(subject)
            .send()
            .await;
        match lookup {
            Ok(message) => Ok(Some(message)),
            Err(error) if error.kind() == RawMessageErrorKind::NoMessageFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// A reader task and the queue of what it hands over. Dropping it stops the task, which deletes
/// its consumer.
pub(super) struct ChannelReader {
    rx: AsyncRx<mpsc::Array<ReplayItem>>,
    shutdown: watch::Sender<bool>,
    task: TrackedTask,
}

/// What one poll took from a reader's queue: the messages and the position past them.
pub(super) struct Taken {
    pub(super) position: ReplayPosition,
    pub(super) sequences: Vec<u64>,
    pub(super) payloads: Vec<Bytes>,
}

impl ChannelReader {
    /// Take up to `max_records` messages handed over after `position`.
    pub(super) fn take(
        &self,
        mut position: ReplayPosition,
        max_records: usize,
    ) -> Result<Taken, ConnectorError> {
        let mut sequences = Vec::new();
        let mut payloads = Vec::new();
        while payloads.len() < max_records {
            match self.rx.try_recv() {
                Ok(ReplayItem::Message { sequence, payload }) => {
                    position = position.past(sequence);
                    sequences.push(sequence);
                    payloads.push(payload);
                }
                Ok(ReplayItem::ScannedThrough(sequence)) => position = position.past(sequence),
                Ok(ReplayItem::Fault(error)) => return Err(error),
                Err(TryRecvError::Disconnected) if payloads.is_empty() => {
                    return Err(ConnectorError::ReadError(
                        "NATS replay reader task terminated unexpectedly".into(),
                    ));
                }
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        Ok(Taken {
            position,
            sequences,
            payloads,
        })
    }
}

impl Drop for ChannelReader {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
    }
}

/// Stop every reader, then wait for each within one close deadline.
pub(super) async fn close_readers(readers: impl IntoIterator<Item = ChannelReader>) {
    let deadline = tokio::time::Instant::now() + CLOSE_DRAIN_TIMEOUT;
    let mut readers: Vec<ChannelReader> = readers.into_iter().collect();
    for reader in &readers {
        reader.shutdown.send_replace(true);
    }
    for reader in &mut readers {
        match reader.task.wait_until(deadline).await {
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

/// Where a consumer created `now` starts. One that has read nothing starts at the oldest message
/// the stream retains, except on a stream with replicas and `max_age`, where a message that close to
/// expiry may already be gone from the server the consumer reads: it starts after the messages
/// within twice the clock margin of `max_age`.
pub(super) fn start_policy(
    position: ReplayPosition,
    replicated_max_age: Option<Duration>,
    now: OffsetDateTime,
) -> NatsDeliverPolicy {
    match (position, replicated_max_age) {
        (ReplayPosition::Retained, None) => NatsDeliverPolicy::All,
        (ReplayPosition::Retained, Some(max_age)) => NatsDeliverPolicy::ByStartTime {
            start_time: clear_of_expiry_after(max_age, now),
        },
        (ReplayPosition::Next(start_sequence), _) => {
            NatsDeliverPolicy::ByStartSequence { start_sequence }
        }
    }
}

/// An ephemeral consumer that sends no acks, with one replica in memory: it holds nothing the
/// source relies on, since the source keeps its own position.
pub(super) fn consumer_config(
    filters: &[String],
    deliver_policy: NatsDeliverPolicy,
) -> pull::Config {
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
    /// When the stream stored the last of `messages`.
    last_published: Option<OffsetDateTime>,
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
    let mut last_published = None;
    while let Some(delivery) = batch.next().await {
        let delivered = delivery.ok().and_then(|message| {
            let info = message.info().ok()?;
            let sequences = (info.consumer_sequence, info.stream_sequence);
            Some((sequences, info.published, message.message.payload))
        });
        match delivered {
            Some(((consumer_sequence, stream_sequence), published, payload))
                if consumer_sequence == *next_consumer_sequence =>
            {
                *next_consumer_sequence += 1;
                messages.push((stream_sequence, payload));
                last_published = Some(published);
            }
            _ => {
                return Ok(Fetched {
                    messages,
                    intact: false,
                    last_published,
                })
            }
        }
    }
    Ok(Fetched {
        messages,
        intact: true,
        last_published,
    })
}

struct ReplayReader {
    settings: Arc<ReaderSettings>,
    filters: Vec<String>,
    /// What this reader has handed over, scanned-through; a new consumer starts here.
    position: ReplayPosition,
    tx: MAsyncTx<mpsc::Array<ReplayItem>>,
    shutdown: watch::Receiver<bool>,
    lag: ConsumerLagShare,
    /// `max_age` of the stream when it has replicas, as last read.
    replicated_max_age: Option<Duration>,
    /// When the stream stored the last message this reader handed over.
    last_published: Option<OffsetDateTime>,
}

impl ReplayReader {
    async fn run(mut self) {
        let mut failures = 0u32;
        while !shutdown_requested(&self.shutdown) {
            let start = start_policy(
                self.position,
                self.replicated_max_age,
                OffsetDateTime::now_utc(),
            );
            let config = consumer_config(&self.filters, start);
            let created = tokio::select! {
                biased;
                _ = self.shutdown.changed() => return,
                created = self.settings.stream.create_consumer(config) => created,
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
                self.settings.batch_size,
                self.settings.max_wait,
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
                    self.settings.metrics.record_fetch_error();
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
            let state = match self.check_fetch(started_at, &fetched).await {
                Ok(state) => state,
                Err(error) if error.is_transient() => {
                    warn!(%error, "NATS replay stream check failed; replacing the consumer");
                    self.back_off(1).await;
                    return Ok(ReadEnd::Recreate);
                }
                Err(error) => return Err(error),
            };
            self.replicated_max_age = state.replicated_max_age;
            failures = 0;
            if fetched.messages.is_empty() {
                if fetched.intact && !self.scan_idle(&state).await? {
                    return Ok(ReadEnd::Shutdown);
                }
            } else if !self.forward(fetched.messages).await {
                return Ok(ReadEnd::Shutdown);
            }
            self.last_published = fetched.last_published.or(self.last_published);
            if !fetched.intact {
                return Ok(ReadEnd::Recreate);
            }
            if let Some(lag) = poll_consumer_lag(
                consumer,
                self.settings.lag_poll_interval,
                &mut last_lag_poll,
            )
            .await
            {
                self.lag.set(lag);
            }
        }
    }

    /// Hand over messages in order; `false` once the source stopped listening. A server starts a
    /// consumer after the last message its copy of the stream holds when the start sequence lies
    /// beyond it, so a consumer created on a replica that lags the stream leader can deliver
    /// messages below the position, which were read already.
    async fn forward(&mut self, messages: Vec<(u64, Bytes)>) -> bool {
        for (sequence, payload) in messages {
            if self.position.has_passed(sequence) {
                continue;
            }
            self.position = self.position.past(sequence);
            if !self
                .hand_over(ReplayItem::Message { sequence, payload })
                .await
            {
                return false;
            }
        }
        self.settings.data_ready.notify_one();
        true
    }

    /// On a fetch that found nothing, move the position past the stream's end when no match
    /// lies there. `state` was read after the fetch; a lookup from the position finds no match;
    /// a second read shows retention has not passed the position. Then every sequence up to
    /// `state.last_sequence` existed during the lookup and none matched. A start that has read
    /// nothing scans from the oldest message the stream holds and needs no second read: what
    /// retention removed before reading began was never part of it. `false` once the source
    /// stopped listening.
    async fn scan_idle(&mut self, state: &StreamState) -> Result<bool, ConnectorError> {
        let next = match self.position {
            ReplayPosition::Next(next) => next,
            ReplayPosition::Retained => state.first_sequence.max(1),
        };
        if state.last_sequence < next {
            return Ok(true);
        }
        for filter in &self.filters {
            match self.settings.next_message(next, filter).await {
                Ok(None) => {}
                Ok(Some(_)) | Err(_) => return Ok(true),
            }
        }
        if let ReplayPosition::Next(next) = self.position {
            let after = match self.settings.observe().await {
                Ok(after) => after,
                Err(error) if error.is_transient() => return Ok(true),
                Err(error) => return Err(error),
            };
            if after.first_sequence > next {
                return Ok(true);
            }
        }
        self.position = self.position.past(state.last_sequence);
        Ok(self
            .hand_over(ReplayItem::ScannedThrough(state.last_sequence))
            .await)
    }

    /// Check a fetch from `started_at` against the stream leader before its messages are handed
    /// over: the stream is the one the session opened, retention has not passed a message the
    /// fetch did not deliver, and on a stream with replicas and `max_age` the oldest unread message
    /// is clear of expiry. The age lookup comes before the stream read: a message the leader
    /// removes after the lookup fails the age check, and one it removed before fails the
    /// retention check.
    async fn check_fetch(
        &self,
        started_at: ReplayPosition,
        fetched: &Fetched,
    ) -> Result<StreamState, ConnectorError> {
        let oldest_unread = match started_at {
            ReplayPosition::Next(next)
                if fetched
                    .messages
                    .iter()
                    .any(|(sequence, _)| *sequence >= next)
                    && may_near_age_limit(
                        self.replicated_max_age,
                        self.last_published,
                        OffsetDateTime::now_utc(),
                    ) =>
            {
                self.settings
                    .next_message(next, ">")
                    .await
                    .map_err(|error| {
                        ConnectorError::ReadError(format!("NATS replay age lookup: {error}"))
                    })?
                    .map(|message| (next, message.time))
            }
            ReplayPosition::Next(_) | ReplayPosition::Retained => None,
        };
        let state = self.settings.observe().await?;
        state.require_fetch_retained(
            started_at,
            fetched.messages.iter().map(|(sequence, _)| *sequence),
        )?;
        if let Some((next, published)) = oldest_unread {
            state.require_clear_of_age_limit(next, published, OffsetDateTime::now_utc())?;
        }
        Ok(state)
    }

    /// Delete a consumer this reader stopped reading, so it holds no consumer slot of the stream
    /// until the server expires it.
    async fn release(&self, consumer: &consumer::Consumer<pull::Config>) {
        let name = &consumer.cached_info().name;
        match tokio::time::timeout(RELEASE_TIMEOUT, self.settings.stream.delete_consumer(name))
            .await
        {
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
