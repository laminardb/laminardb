//! NATS source: a `JetStream` durable pull consumer with bounded asynchronous acknowledgement,
//! or core subscribe (at-most-once). Messages are acknowledged only after successful
//! deserialization; these modes stay ephemeral and do not couple broker acks to checkpoints.
//! `consumer.mode=replay` instead keeps the stream position in the source's checkpoints, so the
//! source is replayable.

use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_schema::SchemaRef;
use async_nats::jetstream::{self, consumer::pull};
use async_trait::async_trait;
use bytes::Bytes;
use crossfire::{mpsc, AsyncRx, TryRecvError};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use super::config::{
    build_connect_options, AckPolicy, ConsumerMode, DeliverPolicy, Mode, NatsSourceConfig,
};
use super::metrics::NatsSourceMetrics;
use super::setup::{
    classify_connect_error, classify_create_consumer_error, classify_get_stream_error,
    classify_subscribe_error, track_connection_tasks,
};
use crate::checkpoint::SourceCheckpoint;
use crate::config::ConnectorConfig;
use crate::connector::split_ownership::{SplitAssignment, SPLIT_ROUTE};
use crate::connector::{
    ConnectorTaskGuard, ConnectorTaskOwner, ConnectorTaskTracker, DeliveryGuarantee, SourceBatch,
    SourceChannelPlacement, SourceConnector, SourceConsistency, SourceContract, SourceDrainRequest,
    SourceDrainSettlement, SourceInputMode, SourcePosition, SourceRowPositionCapability,
    SourceStart, SourceTopology,
};
use crate::error::ConnectorError;
use crate::serde::{self, RecordDeserializer};

mod acked;
mod acks;
mod configuration;
mod replay;
use acked::{CoreReader, JsReader};
use acks::{enqueue_acks, AckRuntime};
use configuration::build_pull_config;
use replay::{ReplaySession, ReplayStart};

const CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// `ack` is `Some` only on the `JetStream` path.
struct Incoming {
    payload: Bytes,
    ack: Option<jetstream::Message>,
}

/// An open source: acknowledging (durable `JetStream` consumer or core subscribe) or replaying.
enum Session {
    Acked(Running),
    Replay(ReplaySession),
}

struct Running {
    deserializer: Box<dyn RecordDeserializer>,
    rx: Option<AsyncRx<mpsc::Array<Incoming>>>,
    shutdown: watch::Sender<bool>,
    reader: TrackedTask,
    ack_runtime: Option<AckRuntime>,
}

struct TrackedTask {
    handle: Option<JoinHandle<()>>,
    reaper_guard: Option<ConnectorTaskGuard>,
    name: &'static str,
}

enum TaskWait {
    Completed(Result<(), tokio::task::JoinError>),
    TimedOut,
}

impl TrackedTask {
    fn spawn(
        owner: &ConnectorTaskOwner,
        name: &'static str,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Result<Self, ConnectorError> {
        let task_guard = owner.track().ok_or_else(|| {
            ConnectorError::Internal("NATS source task generation is already retired".into())
        })?;
        let reaper_guard = owner.track().ok_or_else(|| {
            ConnectorError::Internal("NATS source task generation is already retired".into())
        })?;
        let handle = tokio::spawn(async move {
            let _task_guard = task_guard;
            future.await;
        });
        Ok(Self {
            handle: Some(handle),
            reaper_guard: Some(reaper_guard),
            name,
        })
    }

    async fn wait_until(&mut self, deadline: tokio::time::Instant) -> TaskWait {
        let Some(handle) = self.handle.as_mut() else {
            return TaskWait::Completed(Ok(()));
        };
        match tokio::time::timeout_at(deadline, handle).await {
            Ok(result) => {
                self.handle.take();
                self.reaper_guard.take();
                TaskWait::Completed(result)
            }
            Err(_) => TaskWait::TimedOut,
        }
    }

    fn retire(&mut self) {
        let Some(handle) = self.handle.take() else {
            self.reaper_guard.take();
            return;
        };
        let reaper_guard = self.reaper_guard.take();
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // Runtime destruction drops the task future and its task guard. That guard is the
            // completion proof; a join task is useful for cleanup but is not itself the proof.
            drop(handle);
            drop(reaper_guard);
            return;
        };
        let name = self.name;
        drop(runtime.spawn(async move {
            let _reaper_guard = reaper_guard;
            if let Err(error) = handle.await {
                debug!(task = name, %error, "retired NATS source task reaped");
            }
        }));
    }
}

impl Drop for TrackedTask {
    fn drop(&mut self) {
        self.retire();
    }
}

impl Running {
    fn request_shutdown(&self) {
        self.shutdown.send_replace(true);
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // Drop is the final backstop for a cancelled startup/close future. Tasks retain their
        // generation guards until they actually exit; the reapers retain the join handles.
        self.request_shutdown();
        self.rx.take();
        if let Some(ack_runtime) = self.ack_runtime.as_mut() {
            ack_runtime.request_shutdown();
            ack_runtime.task.retire();
        }
        self.reader.retire();
    }
}

/// NATS source — core and `JetStream` modes.
pub struct NatsSource {
    schema: SchemaRef,
    config: Option<NatsSourceConfig>,
    data_ready: Arc<Notify>,
    metrics: NatsSourceMetrics,
    session: Option<Session>,
    /// Cluster ownership, installed before `start` for a replay source with `splits`.
    assignment: Option<SplitAssignment>,
    task_owner: ConnectorTaskOwner,
    task_tracker: ConnectorTaskTracker,
}

impl NatsSource {
    /// Metrics register on `registry` if provided.
    #[must_use]
    pub fn new(schema: SchemaRef, registry: Option<&prometheus::Registry>) -> Self {
        let (task_owner, task_tracker) = ConnectorTaskOwner::new();
        Self {
            schema,
            config: None,
            data_ready: Arc::new(Notify::new()),
            metrics: NatsSourceMetrics::new(registry),
            session: None,
            assignment: None,
            task_owner,
            task_tracker,
        }
    }

    /// Available after [`SourceConnector::start`].
    #[must_use]
    pub fn config(&self) -> Option<&NatsSourceConfig> {
        self.config.as_ref()
    }

    /// Snapshot accessor for the prometheus-backed metrics struct.
    #[must_use]
    pub fn metrics_handle(&self) -> &NatsSourceMetrics {
        &self.metrics
    }

    async fn open_jetstream(
        &mut self,
        cfg: &NatsSourceConfig,
        deserializer: Box<dyn RecordDeserializer>,
    ) -> Result<(), ConnectorError> {
        let consumer_name = cfg
            .consumer
            .as_deref()
            .ok_or_else(|| err("consumer name missing after validation"))?;
        let pull_cfg = build_pull_config(cfg, consumer_name)?;
        let stream = open_stream(cfg, &self.task_owner).await?;
        let consumer = stream
            .create_consumer(pull_cfg)
            .await
            .map_err(|error| classify_create_consumer_error(&error, consumer_name))?;

        let (tx, rx) = mpsc::bounded_async::<Incoming>(cfg.fetch_batch * 2);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let requires_ack = cfg.ack_policy == AckPolicy::Explicit;
        let ack_runtime = if requires_ack {
            Some(AckRuntime::spawn(
                cfg,
                self.metrics.clone(),
                &self.task_owner,
            )?)
        } else {
            None
        };

        let reader = JsReader {
            consumer,
            tx,
            shutdown: shutdown_rx,
            consecutive_errors: Arc::new(AtomicU32::new(0)),
            data_ready: Arc::clone(&self.data_ready),
            metrics: self.metrics.clone(),
            batch_size: cfg.fetch_batch,
            max_wait: cfg.fetch_max_wait,
            lag_poll_interval: cfg.lag_poll_interval,
            requires_ack,
        };
        let reader = TrackedTask::spawn(&self.task_owner, "jetstream-reader", reader.run())?;

        self.session = Some(Session::Acked(Running {
            deserializer,
            rx: Some(rx),
            shutdown,
            reader,
            ack_runtime,
        }));
        Ok(())
    }

    async fn open_core(
        &mut self,
        cfg: &NatsSourceConfig,
        deserializer: Box<dyn RecordDeserializer>,
    ) -> Result<(), ConnectorError> {
        let client = connect(cfg, &self.task_owner).await?;
        let subject = cfg
            .subject
            .clone()
            .ok_or_else(|| err("subject missing after validation"))?;
        let subscriber = if let Some(group) = cfg.queue_group.as_deref() {
            client
                .queue_subscribe(subject, group.to_string())
                .await
                .map_err(|error| classify_subscribe_error(&error, "NATS queue subscribe"))?
        } else {
            client
                .subscribe(subject)
                .await
                .map_err(|error| classify_subscribe_error(&error, "NATS subscribe"))?
        };

        let (tx, rx) = mpsc::bounded_async::<Incoming>(cfg.fetch_batch * 2);
        let (shutdown, shutdown_rx) = watch::channel(false);

        let reader = CoreReader {
            subscriber,
            tx,
            shutdown: shutdown_rx,
            data_ready: Arc::clone(&self.data_ready),
        };
        let reader = TrackedTask::spawn(&self.task_owner, "core-reader", reader.run())?;

        self.session = Some(Session::Acked(Running {
            deserializer,
            rx: Some(rx),
            shutdown,
            reader,
            ack_runtime: None,
        }));
        Ok(())
    }
}

#[async_trait]
impl SourceConnector for NatsSource {
    fn terminal_task_tracker(&self) -> Option<ConnectorTaskTracker> {
        Some(self.task_tracker.clone())
    }

    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        explicit: Option<SchemaRef>,
    ) -> Result<crate::schema::resolution::SchemaBinding, ConnectorError> {
        let parsed = NatsSourceConfig::from_config(config)?;
        crate::serde::schema_contract::reader_binding(config, parsed.format, explicit)
    }

    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        // `splits` is valid only in replay mode, whatever mode the configuration names.
        if config.get("splits").is_some() {
            NatsSourceConfig::from_config(config)?;
        }
        // An empty configuration asks about the started source; any other describes itself.
        let consumer_mode = match config.get("consumer.mode") {
            Some(value) => value.parse::<ConsumerMode>()?,
            None if config.properties().is_empty() => self
                .config
                .as_ref()
                .map_or(ConsumerMode::Durable, |config| config.consumer_mode),
            None => ConsumerMode::Durable,
        };
        if consumer_mode == ConsumerMode::Replay {
            let splits = if config.properties().is_empty() {
                self.config.as_ref().and_then(|config| config.splits)
            } else {
                NatsSourceConfig::from_config(config)?.splits
            };
            // Replay restarts at a committed stream sequence and holds nothing on the broker,
            // so any node may read the stream, or with `splits` any channel of it. A cursor
            // covers exactly the messages its batches returned, one row each, and a resume reads
            // the messages after it in stream order, so the cut is exact on one node and across
            // nodes.
            let replayable = |topology| {
                SourceContract::new(
                    SourceConsistency::Replayable,
                    topology,
                    SourceInputMode::AppendOnly,
                )
                .with_row_positions(SourceRowPositionCapability::OrderedDeterministic)
                .with_exact_delivery_certification()
                .with_cluster_exact_delivery_certification()
            };
            return Ok(match splits {
                Some(channels) => {
                    replayable(SourceTopology::Splittable).with_placement(SourceChannelPlacement {
                        channels,
                        route: SPLIT_ROUTE,
                    })
                }
                None => replayable(SourceTopology::Singleton).with_cluster_singleton_placement(),
            });
        }
        let format = match config.get("format") {
            Some(value) => serde::Format::parse(value)
                .map_err(|error| ConnectorError::ConfigurationError(error.to_string()))?,
            None => self
                .config
                .as_ref()
                .map_or(serde::Format::Json, |config| config.format),
        };
        let input_mode = if format == serde::Format::Debezium {
            SourceInputMode::KeyedUpsert
        } else {
            SourceInputMode::AppendOnly
        };

        // Neither core NATS nor a durable consumer can rewind an abandoned checkpoint attempt:
        // the broker owns the position and advances it by acks.
        Ok(SourceContract::new(
            SourceConsistency::Ephemeral,
            SourceTopology::Singleton,
            input_mode,
        ))
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        // A cluster placement closes a replay source when another node takes it over, and
        // starts it again if it comes back.
        if self.session.is_some() {
            return Err(ConnectorError::InvalidState {
                expected: "a created or closed NATS source".into(),
                actual: "an open NATS source".into(),
            });
        }
        let (config, position, _) = request.into_parts();
        let config = &config;
        let cfg = NatsSourceConfig::from_config(config)?;
        if cfg.consumer_mode == ConsumerMode::Durable {
            if matches!(&position, SourcePosition::Initialized { .. }) {
                return Err(ConnectorError::ConfigurationError(
                    "NATS starts sealed only with consumer.mode=replay".into(),
                ));
            }
            if let SourcePosition::Resume { attempt, .. } = position {
                return Err(ConnectorError::ConfigurationError(format!(
                    "a NATS durable consumer cannot resume checkpoint attempt {attempt:?}; \
                     consumer.mode=replay can"
                )));
            }
        }
        // Keep the candidate schema local until network admission succeeds so
        // cancelling start leaves the existing instance unchanged.
        let explicit = config
            .arrow_schema()
            .or_else(|| (!self.schema.fields().is_empty()).then(|| self.schema.clone()));
        let binding = crate::serde::schema_contract::reader_binding(config, cfg.format, explicit)?;
        if config
            .schema_binding()
            .is_some_and(|expected| expected.logical != binding.logical)
        {
            return Err(ConnectorError::SchemaMismatch(
                "NATS reader differs from its committed contract".into(),
            ));
        }
        let candidate_schema = Arc::new(binding.logical);
        let deserializer = serde::create_deserializer(cfg.format)
            .map_err(|e| err(&format!("deserializer for format {:?}: {e}", cfg.format)))?;
        if self.assignment.is_some() && cfg.splits.is_none() {
            return Err(err(
                "only a NATS replay source with splits takes a cluster vnode assignment",
            ));
        }
        match (cfg.mode, cfg.consumer_mode) {
            (Mode::JetStream, ConsumerMode::Replay) => {
                let cursor = match &position {
                    SourcePosition::Initial => None,
                    SourcePosition::Initialized { .. } if cfg.splits.is_some() => {
                        return Err(no_sealed_split_start());
                    }
                    SourcePosition::Initialized { checkpoint }
                    | SourcePosition::Resume { checkpoint, .. } => Some(checkpoint),
                };
                let start = ReplayStart {
                    cursor,
                    source_name: config
                        .get("laminar.source.name")
                        .filter(|name| !name.is_empty())
                        .unwrap_or("nats"),
                    assignment: self.assignment.clone(),
                };
                let session = ReplaySession::open(
                    &cfg,
                    start,
                    deserializer,
                    &self.task_owner,
                    &self.data_ready,
                    &self.metrics,
                )
                .await?;
                self.session = Some(Session::Replay(session));
            }
            (Mode::JetStream, ConsumerMode::Durable) => {
                self.open_jetstream(&cfg, deserializer).await?;
            }
            (Mode::Core, _) => self.open_core(&cfg, deserializer).await?,
        }
        self.schema = candidate_schema;
        self.config = Some(cfg);
        Ok(())
    }

    async fn poll_batch(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        let running = match self.session.as_mut() {
            None => return Ok(None),
            Some(Session::Replay(session)) => {
                return session.poll(max_records, &self.schema);
            }
            Some(Session::Acked(running)) => running,
        };

        let mut payloads: Vec<Bytes> = Vec::new();
        let mut new_acks: Vec<jetstream::Message> = Vec::new();
        let mut reader_disconnected = false;

        while payloads.len() < max_records {
            let incoming = match running
                .rx
                .as_mut()
                .expect("running NATS source owns its receiver")
                .try_recv()
            {
                Ok(m) => m,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    reader_disconnected = true;
                    break;
                }
            };
            payloads.push(incoming.payload);
            if let Some(msg) = incoming.ack {
                new_acks.push(msg);
            }
        }

        if payloads.is_empty() {
            if reader_disconnected {
                return Err(ConnectorError::ReadError(
                    "NATS reader task terminated unexpectedly".into(),
                ));
            }
            return Ok(None);
        }

        let records: Vec<&[u8]> = payloads.iter().map(Bytes::as_ref).collect();
        let bytes_total: u64 = records.iter().map(|r| r.len() as u64).sum();
        // Deserialize before scheduling acks: on failure the handles drop unacked and the broker
        // redelivers after ack_wait. Ack enqueue is non-blocking to keep this poll path bounded.
        let batch = running
            .deserializer
            .deserialize_batch(&records, &self.schema)
            .map_err(|e| err(&format!("deserialize batch: {e}")))?;

        enqueue_acks(running.ack_runtime.as_ref(), new_acks, &self.metrics);

        self.metrics
            .record_poll(batch.num_rows() as u64, bytes_total);

        Ok(Some(SourceBatch::new(batch)))
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        match &self.session {
            Some(Session::Replay(session)) => session.checkpoint(),
            // Acknowledging sessions expose no recovery cursor: acks are delivery progress, not
            // checkpoint-owned state.
            Some(Session::Acked(_)) | None => SourceCheckpoint::new(),
        }
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        let mut running = match self.session.take() {
            None => return Ok(()),
            Some(Session::Replay(session)) => {
                session.close().await;
                return Ok(());
            }
            Some(Session::Acked(running)) => running,
        };
        let close_deadline = tokio::time::Instant::now() + CLOSE_DRAIN_TIMEOUT;
        running.request_shutdown();
        match running.reader.wait_until(close_deadline).await {
            TaskWait::Completed(Ok(())) => {}
            TaskWait::Completed(Err(error)) => {
                warn!(%error, "NATS reader task failed while closing");
            }
            TaskWait::TimedOut => warn!(
                "NATS reader exceeded its close deadline; its tracked reaper retains shutdown ownership"
            ),
        }
        // Drop unread messages only after the reader has stopped. Their unacked JetStream
        // handles remain eligible for broker redelivery.
        running.rx.take();

        if let Some(mut ack_runtime) = running.ack_runtime.take() {
            ack_runtime.request_shutdown();
            match ack_runtime.task.wait_until(close_deadline).await {
                TaskWait::Completed(Ok(())) => {}
                TaskWait::Completed(Err(error)) => {
                    warn!(%error, "NATS ack worker failed while closing");
                    self.metrics.record_abandoned_acks();
                }
                TaskWait::TimedOut => {
                    warn!(
                        "NATS ack worker exceeded its close deadline; its tracked reaper retains shutdown ownership"
                    );
                }
            }
        }
        Ok(())
    }

    fn try_checkpoint(&self) -> Result<Option<SourceCheckpoint>, ConnectorError> {
        if self.checkpoint_ready()? {
            Ok(Some(self.checkpoint()))
        } else {
            Ok(None)
        }
    }

    fn checkpoint_ready(&self) -> Result<bool, ConnectorError> {
        match &self.session {
            Some(Session::Replay(session)) => session.ready(),
            Some(Session::Acked(_)) | None => Ok(true),
        }
    }

    fn drive_control_plane(&mut self) {
        if let Some(Session::Replay(session)) = &mut self.session {
            session.drive(&self.task_owner);
        }
    }

    fn begin_drain(
        &mut self,
        request: &SourceDrainRequest,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        self.replay_mut()?.begin_drain(request.round)
    }

    fn poll_drain_ready(
        &mut self,
        round: laminar_core::checkpoint::AssignmentDrainId,
    ) -> Result<bool, ConnectorError> {
        self.replay_mut()?.drain_ready(round)
    }

    async fn finish_drain(
        &mut self,
        settlement: SourceDrainSettlement,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        let Some(Session::Replay(session)) = &mut self.session else {
            return Err(only_split_replay_drains());
        };
        session.finish_drain(&settlement, &self.task_owner)
    }

    fn set_vnode_assignment(
        &mut self,
        source_identity: &str,
        registry: Arc<laminar_core::state::VnodeRegistry>,
        self_id: laminar_core::state::NodeId,
    ) -> Result<(), ConnectorError> {
        self.assignment = Some(SplitAssignment::new(source_identity, registry, self_id)?);
        Ok(())
    }

    fn data_ready_notify(&self) -> Option<Arc<Notify>> {
        Some(Arc::clone(&self.data_ready))
    }

    /// Only `consumer.mode=replay` starts sealed; resolving a durable source's start fails.
    fn supports_initialized_start(&self) -> bool {
        true
    }

    async fn resolve_initial_position(
        &mut self,
        config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
    ) -> Result<SourceCheckpoint, ConnectorError> {
        replay::resolve_sealed_start(&replay_config(config)?, &self.task_owner).await
    }

    async fn validate_initial_position(
        &mut self,
        config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
        checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        replay::validate_sealed_start(&replay_config(config)?, &self.task_owner, checkpoint).await
    }
}

impl NatsSource {
    fn replay_mut(&mut self) -> Result<&mut ReplaySession, ConnectorError> {
        match &mut self.session {
            Some(Session::Replay(session)) => Ok(session),
            Some(Session::Acked(_)) | None => Err(only_split_replay_drains()),
        }
    }
}

fn only_split_replay_drains() -> ConnectorError {
    err("only an open NATS replay source with splits drains")
}

fn no_sealed_split_start() -> ConnectorError {
    err("a NATS source with splits has no sealed topology startup contract")
}

fn replay_config(config: &ConnectorConfig) -> Result<NatsSourceConfig, ConnectorError> {
    let cfg = NatsSourceConfig::from_config(config)?;
    if cfg.consumer_mode != ConsumerMode::Replay {
        return Err(err(
            "a NATS source added to a running cluster needs consumer.mode=replay",
        ));
    }
    if cfg.splits.is_some() {
        return Err(no_sealed_split_start());
    }
    Ok(cfg)
}

// ── helpers ──

fn err(msg: &str) -> ConnectorError {
    ConnectorError::ConfigurationError(msg.to_string())
}

/// Connect and look up the configured stream.
async fn open_stream(
    cfg: &NatsSourceConfig,
    owner: &ConnectorTaskOwner,
) -> Result<jetstream::stream::Stream, ConnectorError> {
    let name = cfg
        .stream
        .as_deref()
        .ok_or_else(|| err("stream name missing after validation"))?;
    jetstream::new(connect(cfg, owner).await?)
        .get_stream(name)
        .await
        .map_err(|error| classify_get_stream_error(&error, name))
}

/// The consumer's pending message count once `interval` has passed since `last_poll`; a zero
/// interval disables the poll.
async fn poll_consumer_lag(
    consumer: &jetstream::consumer::Consumer<pull::Config>,
    interval: Duration,
    last_poll: &mut Instant,
) -> Option<u64> {
    if interval.is_zero() || last_poll.elapsed() < interval {
        return None;
    }
    *last_poll = Instant::now();
    match consumer.get_info().await {
        Ok(info) => Some(info.num_pending),
        Err(error) => {
            warn!(%error, "NATS consumer info failed; skipping lag update");
            None
        }
    }
}

async fn connect(
    cfg: &NatsSourceConfig,
    owner: &ConnectorTaskOwner,
) -> Result<async_nats::Client, ConnectorError> {
    track_connection_tasks(build_connect_options(&cfg.auth, &cfg.tls)?, owner, "source")?
        .connect(&cfg.servers)
        .await
        .map_err(|error| classify_connect_error(&error))
}

fn map_ack_policy(p: AckPolicy) -> async_nats::jetstream::consumer::AckPolicy {
    use async_nats::jetstream::consumer::AckPolicy as Nats;
    match p {
        AckPolicy::Explicit => Nats::Explicit,
        AckPolicy::None => Nats::None,
    }
}

/// 500ms, 1s, 2s, 4s, cap 5s.
fn fetch_backoff_base(consecutive_errors: u32) -> Duration {
    let exp = consecutive_errors.saturating_sub(1).min(4);
    let ms = 500u64.saturating_mul(1u64 << exp);
    Duration::from_millis(ms.min(5000))
}

/// `base ± 20%`. Tests pass a fixed `entropy` seed.
fn with_jitter(base: Duration, entropy: u64) -> Duration {
    let base_ms = u64::try_from(base.as_millis()).unwrap_or(u64::MAX);
    let range = (base_ms / 5).max(1); // 20%
    let window = range * 2 + 1;
    let offset = entropy % window;
    let jittered = base_ms.saturating_add(offset).saturating_sub(range);
    Duration::from_millis(jittered)
}

fn fetch_backoff(consecutive_errors: u32, entropy: u64) -> Duration {
    with_jitter(fetch_backoff_base(consecutive_errors), entropy)
}

/// Wall-clock nanos for `with_jitter`. `Instant::now().elapsed()` is ~0
/// and produces correlated jitter across tasks.
#[allow(clippy::cast_possible_truncation)]
fn entropy_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn shutdown_requested(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

#[cfg(test)]
mod tests;
