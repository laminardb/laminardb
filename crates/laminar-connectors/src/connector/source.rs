//! Source startup, drain, polling, recovery, and assignment protocol.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use tokio::sync::Notify;

use crate::checkpoint::SourceCheckpoint;
use crate::config::ConnectorConfig;
use crate::error::ConnectorError;

use super::{
    ConnectorCancellationPolicy, ConnectorTaskTracker, DeliveryGuarantee, SourceBatch,
    SourceContract,
};

/// Intake behavior when a source temporarily has no exact checkpoint cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceCheckpointUnavailablePolicy {
    /// Hold intake until control-plane reconciliation makes the cursor available.
    HoldIntake,
    /// Poll at most one batch before retrying a retained barrier.
    ///
    /// Sources using this policy must bind every returned batch to its exact
    /// current cursor and stop at the first completed replay-unit boundary.
    PollToReplayBoundary,
}

/// Atomic startup position for a source connector.
///
/// A resume request carries both the durable checkpoint attempt and the
/// connector checkpoint captured by that attempt. Connectors must install the
/// position before `start` returns and before `poll_batch` can emit records.
#[derive(Debug, Clone)]
pub enum SourcePosition {
    /// Start from the connector's configured deterministic initial position.
    Initial,
    /// Install the complete unowned cursor sealed for a new topology source.
    /// This boundary is not processed history and carries no checkpoint attempt or
    /// acknowledgement. Only connectors with a certified sealed-start contract accept it.
    /// The caller must retain intake until the committed topology's coordinated Release.
    Initialized {
        /// Exact global cursor, validated and filtered by current source ownership at startup.
        checkpoint: SourceCheckpoint,
    },
    /// Resume from an exact durable engine checkpoint.
    Resume {
        /// Checkpoint attempt that owns the connector state.
        attempt: laminar_core::checkpoint::CheckpointAttempt,
        /// Connector cursor captured by `attempt`.
        checkpoint: SourceCheckpoint,
    },
}

/// Whether this process still holds its cluster process lease.
///
/// A connector whose upstream allows one holder at a time (a replication slot) checks it before
/// it opens a session or ends another holder's: a process whose lease expired has been fenced, and
/// another node may already own the source. The check is synchronous, so it holds right after a
/// pause.
#[derive(Clone)]
pub struct ProcessLeaseCheck(Arc<dyn Fn() -> bool + Send + Sync>);

impl ProcessLeaseCheck {
    /// A lease that is live while `is_live` returns true.
    pub fn new(is_live: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(is_live))
    }

    /// Whether the lease is still live.
    #[must_use]
    pub fn is_live(&self) -> bool {
        (self.0)()
    }
}

impl std::fmt::Debug for ProcessLeaseCheck {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProcessLeaseCheck")
            .finish_non_exhaustive()
    }
}

/// What a replay after a failure owes the output the failed attempt emitted after the last
/// committed checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplayRequirement {
    /// An at-least-once sink that applies changes by key may read the source, directly or
    /// through streams. It keeps what the failed attempt wrote, so a replay must repeat that
    /// output: a different one can leave a row the sink never deletes.
    #[default]
    RepeatOutput,
    /// Every reader restores from the checkpoint, discards uncommitted output, or appends changes
    /// as a log, so a replay need only continue from the checkpoint.
    FromCheckpoint,
}

/// Complete source startup request.
///
/// Startup is intentionally a single operation so a connector cannot become
/// externally active between opening resources and restoring its position.
#[derive(Debug, Clone)]
pub struct SourceStart {
    /// Fully resolved connector configuration.
    config: ConnectorConfig,
    /// Configured, sealed new-source, or exact recovery position.
    position: SourcePosition,
    /// Pipeline-wide delivery guarantee used for fail-closed cursor policy.
    delivery: DeliveryGuarantee,
    /// The cluster process lease; `None` outside a cluster.
    process_lease: Option<ProcessLeaseCheck>,
    /// What a replay owes output emitted after the last committed checkpoint.
    replay_requirement: ReplayRequirement,
}

impl SourceStart {
    /// Construct a source startup request before any connector I/O.
    ///
    /// # Errors
    /// Returns a configuration error for a noncanonical resume, unsupported initialized delivery,
    /// or an already-owned initialization.
    pub fn new(
        config: ConnectorConfig,
        position: SourcePosition,
        delivery: DeliveryGuarantee,
    ) -> Result<Self, ConnectorError> {
        if matches!(
            &position,
            SourcePosition::Resume { attempt, .. } if !attempt.is_canonical()
        ) {
            return Err(ConnectorError::ConfigurationError(
                "source resume must use one nonzero canonical checkpoint ID".into(),
            ));
        }
        if matches!(&position, SourcePosition::Initialized { .. })
            && delivery == DeliveryGuarantee::BestEffort
        {
            return Err(ConnectorError::ConfigurationError(
                "sealed topology initialization requires at-least-once or certified exactly-once source delivery".into(),
            ));
        }
        if matches!(&position, SourcePosition::Initialized { checkpoint }
            if checkpoint.assignment_version().is_some())
        {
            return Err(ConnectorError::ConfigurationError(
                "sealed source initialization must be an unowned global cursor".into(),
            ));
        }
        Ok(Self {
            config,
            position,
            delivery,
            process_lease: None,
            replay_requirement: ReplayRequirement::default(),
        })
    }

    /// Run the source under a cluster process lease.
    #[must_use]
    pub fn with_process_lease(mut self, lease: ProcessLeaseCheck) -> Self {
        self.process_lease = Some(lease);
        self
    }

    /// Run the source under the replay requirement its readers set.
    #[must_use]
    pub fn with_replay_requirement(mut self, requirement: ReplayRequirement) -> Self {
        self.replay_requirement = requirement;
        self
    }

    /// The same request, starting at `position` instead.
    ///
    /// # Errors
    /// Returns the error [`Self::new`] returns for `position`.
    pub fn with_position(self, position: SourcePosition) -> Result<Self, ConnectorError> {
        let (process_lease, replay_requirement) = (self.process_lease, self.replay_requirement);
        let mut start = Self::new(self.config, position, self.delivery)?;
        start.process_lease = process_lease;
        start.replay_requirement = replay_requirement;
        Ok(start)
    }

    /// The cluster process lease the source runs under, if any.
    #[must_use]
    pub fn process_lease(&self) -> Option<&ProcessLeaseCheck> {
        self.process_lease.as_ref()
    }

    /// What a replay owes output emitted after the last committed checkpoint.
    #[must_use]
    pub fn replay_requirement(&self) -> ReplayRequirement {
        self.replay_requirement
    }

    /// Consume the request into connector-owned startup inputs.
    #[must_use]
    pub fn into_parts(self) -> (ConnectorConfig, SourcePosition, DeliveryGuarantee) {
        (self.config, self.position, self.delivery)
    }

    #[cfg(feature = "kafka")]
    pub(crate) fn initialized_checkpoint(&self) -> Option<(&ConnectorConfig, &SourceCheckpoint)> {
        match &self.position {
            SourcePosition::Initialized { checkpoint } => Some((&self.config, checkpoint)),
            SourcePosition::Initial | SourcePosition::Resume { .. } => None,
        }
    }
}

/// Exact cluster transition for which a source must stop advancing input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceDrainRequest {
    /// Compact predecessor/target/leader identity.
    pub round: laminar_core::checkpoint::AssignmentDrainId,
}

impl SourceDrainRequest {
    /// Construct a canonical source drain request.
    ///
    /// # Errors
    /// Returns an error when the transition identity is not canonical.
    pub fn new(round: laminar_core::checkpoint::AssignmentDrainId) -> Result<Self, ConnectorError> {
        if !round.is_canonical() {
            return Err(ConnectorError::ConfigurationError(
                "source drain round is not canonical".into(),
            ));
        }
        Ok(Self { round })
    }
}

/// Terminal resolution of one exact source drain round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceDrainOutcome {
    /// The target assignment committed and the source may adopt its target input ownership.
    Commit,
    /// The transition aborted and the source must resume from the predecessor cut.
    Abort,
}

/// Exact round resolution delivered to a source connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceDrainResolution {
    /// Round being resolved.
    pub round: laminar_core::checkpoint::AssignmentDrainId,
    /// Durable transition outcome.
    pub outcome: SourceDrainOutcome,
}

/// A drain resolution with what the source adopts: a commit carries the source's merged cursor
/// at the committed handoff cut, an abort carries nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceDrainSettlement {
    resolution: SourceDrainResolution,
    committed: Option<(
        laminar_core::checkpoint::CheckpointAttempt,
        Arc<SourceCheckpoint>,
    )>,
}

impl SourceDrainSettlement {
    /// The target committed at the `handoff` checkpoint; channels this node acquires resume from
    /// `committed`, the cursor every participant merged into that checkpoint, not from this
    /// node's own history.
    #[must_use]
    pub fn commit(
        round: laminar_core::checkpoint::AssignmentDrainId,
        handoff: laminar_core::checkpoint::CheckpointAttempt,
        committed: Arc<SourceCheckpoint>,
    ) -> Self {
        Self {
            resolution: SourceDrainResolution {
                round,
                outcome: SourceDrainOutcome::Commit,
            },
            committed: Some((handoff, committed)),
        }
    }

    /// The transition aborted; the source resumes from its own predecessor cut.
    #[must_use]
    pub fn abort(round: laminar_core::checkpoint::AssignmentDrainId) -> Self {
        Self {
            resolution: SourceDrainResolution {
                round,
                outcome: SourceDrainOutcome::Abort,
            },
            committed: None,
        }
    }

    /// The round and outcome this settlement resolves.
    #[must_use]
    pub fn resolution(&self) -> SourceDrainResolution {
        self.resolution
    }

    /// The committed handoff cursor; present exactly when the drain commits.
    #[must_use]
    pub fn committed(&self) -> Option<&Arc<SourceCheckpoint>> {
        self.committed.as_ref().map(|(_, committed)| committed)
    }

    /// The handoff checkpoint the committed cursor belongs to.
    #[must_use]
    pub fn handoff(&self) -> Option<laminar_core::checkpoint::CheckpointAttempt> {
        self.committed.as_ref().map(|(handoff, _)| *handoff)
    }
}

/// Trait for source connectors that read data from external systems.
///
/// Source connectors operate in Ring 1 and push data into Ring 0 via
/// the streaming `Source<ArrowRecord>::push_arrow()` API.
///
/// # Lifecycle
///
/// 1. `start()` — atomically install the configured or recovered cursor and initialize the reader
/// 2. `poll_batch()` — read batches in a loop
/// 3. `checkpoint()` — capture the current connector cursor
/// 4. `close()` — clean shutdown
#[async_trait]
pub trait SourceConnector: Send {
    /// Deadline behavior required by the underlying client implementation.
    ///
    /// Retirement is the conservative default: a new connector must not be
    /// reused after cancellation until every lifecycle future has been audited.
    fn cancellation_policy(&self) -> ConnectorCancellationPolicy {
        ConnectorCancellationPolicy::RetireConnector
    }

    /// Observe detached tasks whose lifetime may outlast this connector value.
    ///
    /// A connector that spawns detached work must retain the matching
    /// [`crate::connector::ConnectorTaskOwner`] and move a guard into every task. The runtime can
    /// then wait for true terminal completion after dropping the connector.
    fn terminal_task_tracker(&self) -> Option<ConnectorTaskTracker> {
        None
    }

    /// Opens the source and establishes its initial or resumed position as one
    /// indivisible lifecycle transition.
    ///
    /// Implementations must not emit records or expose an externally active
    /// consumer before the requested position has been applied successfully.
    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError>;

    /// Whether atomic `start` validates and installs `SourcePosition::Initialized` without
    /// resolving its boundary again or acknowledging pre-boundary input. Discovery/validation
    /// hooks alone do not certify startup. The runtime rejects unrecognized implementations
    /// before I/O; this capability is neither topology authority nor actor readiness.
    fn supports_initialized_start(&self) -> bool {
        false
    }

    /// `Ok(None)` = no data currently available; runtime retries after a delay.
    /// `max_records` is the normal batching target. A source may exceed it only
    /// when one upstream atomic replay unit cannot be split without making its
    /// checkpoint cursor invalid. Such sources must enforce independent hard
    /// record and byte limits and fail before retained data can grow unbounded.
    ///
    /// The runtime may cancel this future at a shutdown or authority deadline.
    /// [`ConnectorCancellationPolicy::CancelSafe`] implementations must not
    /// advance external or checkpoint-visible position across an `.await`
    /// unless dropping the future there preserves replay of every
    /// not-yet-returned record. Stage work privately, then advance the cursor
    /// and return without another cancellation point. The conservative
    /// [`ConnectorCancellationPolicy::RetireConnector`] policy instead makes
    /// the complete connector generation terminal after cancellation.
    async fn poll_batch(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError>;

    /// Resolve an immutable reader contract before activation. Metadata adapters must
    /// override this hook to retain native identity/definitions and validate projections.
    /// The default preserves explicit columns and reuses pre-open discovery for fixed schemas.
    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        explicit: Option<SchemaRef>,
    ) -> Result<crate::schema::resolution::SchemaBinding, ConnectorError> {
        use crate::schema::resolution::{logical_binding, SchemaDirection, SchemaOrigin};
        if let Some(schema) = explicit {
            return logical_binding(
                config,
                SchemaDirection::Source,
                SchemaOrigin::Explicit,
                &schema,
            );
        }
        self.discover_schema(config.properties()).await?;
        logical_binding(
            config,
            SchemaDirection::Source,
            SchemaOrigin::BuiltIn,
            &self.schema(),
        )
    }

    /// Resolve the source schema from the connector and format properties before
    /// DDL reaches the planner. Implementations that perform network I/O must
    /// bound it with a timeout. Return `Err(ConnectorError::…)` on failure so
    /// the runtime can surface the cause to DDL — do not log and swallow.
    async fn discover_schema(
        &mut self,
        _properties: &std::collections::HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Resolve a complete, unowned initial cursor without starting or consuming the source.
    /// The topology control path seals the first successful vector and reuses it on every retry.
    /// Implementations must bound metadata I/O and task ownership, avoid group joins, external
    /// acknowledgements and resource creation, and return the existing connector cursor encoding.
    /// The cursor is not a checkpoint of processed data or an intake permit. Ordinary startup and
    /// recovery keep their current policy until target installation explicitly consumes this cut.
    ///
    /// # Errors
    /// Rejects configurations without a certified initialization contract, and an external system
    /// that cannot keep `delivery`: the source could not start once the topology change commits.
    /// The default fails closed; adding a connector requires an implementation and
    /// recovery/activation evidence.
    async fn resolve_initial_position(
        &mut self,
        _config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
    ) -> Result<SourceCheckpoint, ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "connector has no sealed topology initialization contract".into(),
        ))
    }

    /// Read-only validation of a previously sealed global new-source cursor.
    /// Must preserve its numeric boundary and create no active reader, acknowledgement or sink effect.
    /// Connectors must reject a changed inventory or expired position rather than silently reset.
    /// This is preparation only; startup must validate again under final installation authority.
    async fn validate_initial_position(
        &mut self,
        _config: &ConnectorConfig,
        _delivery: DeliveryGuarantee,
        _checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "connector has no sealed topology cursor validation contract".into(),
        ))
    }

    /// Arrow schema of records this source produces. An empty schema before `start` means the
    /// connector learns it only from its configuration when it starts.
    fn schema(&self) -> SchemaRef;

    /// Returned checkpoint must contain enough info to resume from the
    /// current position after a restart.
    ///
    /// The runtime asks at barrier and drain captures, and after a batch that carries no cursor
    /// of its own ([`SourceBatch::with_checkpoint`]). A connector that binds a cursor to every
    /// batch may therefore treat this call as a capture, as IBM MQ does to seal its unit of work.
    fn checkpoint(&self) -> SourceCheckpoint;

    /// Atomically attempt to capture a source cursor. `Ok(None)` means a
    /// transient control-plane publication is not reconciled yet; the runtime
    /// retains the barrier and retries without advancing it.
    ///
    /// # Errors
    /// Returns a connector error when the source cannot produce a valid cursor for the current
    /// ownership/configuration state.
    fn try_checkpoint(&self) -> Result<Option<SourceCheckpoint>, ConnectorError> {
        Ok(Some(self.checkpoint()))
    }

    /// Choose how the runtime progresses after [`Self::try_checkpoint`] returns `Ok(None)`.
    ///
    /// The default holds intake because polling across an unreconciled
    /// control-plane cursor could move data past the retained barrier.
    /// The result must remain stable after the connector starts.
    fn checkpoint_unavailable_policy(&self) -> SourceCheckpointUnavailablePolicy {
        SourceCheckpointUnavailablePolicy::HoldIntake
    }

    /// Whether this source's data-plane cursor is reconciled with the current
    /// control-plane ownership publication. The runtime does not poll records
    /// or admit checkpoint barriers while this is false.
    ///
    /// Non-partitioned and local sources are always ready. Cluster-aware
    /// sources override this with a lock-free version fence.
    ///
    /// # Errors
    /// Returns a connector error when control-plane reconciliation detects invalid or lost
    /// ownership state that cannot be retried safely.
    fn checkpoint_ready(&self) -> Result<bool, ConnectorError> {
        Ok(true)
    }

    /// Start or advance connector-side control-plane work needed to become
    /// [`checkpoint_ready`](Self::checkpoint_ready). Called even while data
    /// polling and barriers are fenced.
    fn drive_control_plane(&mut self) {}

    /// Stop advancing external input for an exact cluster transition.
    ///
    /// Implementations start the provider operation without blocking and later expose readiness
    /// through [`Self::poll_drain_ready`]. `deadline` is the engine-owned absolute deadline for
    /// this drain attempt; provider retries must not continue beyond it. Actor-only sources are
    /// fenced by the engine and never call this hook; assignment-scoped sources must implement it
    /// explicitly.
    ///
    /// # Errors
    /// Returns an error when the provider cannot start this exact drain round.
    fn begin_drain(
        &mut self,
        _request: &SourceDrainRequest,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "assignment-scoped source does not implement provider drain".into(),
        ))
    }

    /// Whether the exact provider FIFO boundary has been consumed.
    ///
    /// Returns `false` while the reader is still pausing or while pre-boundary payloads remain.
    ///
    /// # Errors
    /// Returns an error when drain progress cannot be observed safely.
    fn poll_drain_ready(
        &mut self,
        _round: laminar_core::checkpoint::AssignmentDrainId,
    ) -> Result<bool, ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "assignment-scoped source does not expose provider drain readiness".into(),
        ))
    }

    /// Resolve an exact drain after target commit or abort.
    ///
    /// An abort must rewind any client-delivered but engine-unaccepted records before resuming.
    /// A commit must reconcile target ownership before clearing its post-cut filter, and must
    /// position every channel it acquires from the settlement's committed cursor: the donor may
    /// have read far past anything this node remembers.
    /// `deadline` is the engine-owned absolute deadline for the complete resolution; provider
    /// retries and blocking client calls must be bounded by its remaining time.
    async fn finish_drain(
        &mut self,
        _settlement: SourceDrainSettlement,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "assignment-scoped source does not implement provider drain resolution".into(),
        ))
    }

    /// Install the cluster vnode assignment for a source that advertises
    /// [`crate::connector::SourceTopology::Splittable`]. The source identity is the stable,
    /// canonical catalog object name and must be part of any external split
    /// mapping ABI.
    ///
    /// Embedded, single-node, singleton, and node-local sources are not sent
    /// this hook. The default fails closed so an extension cannot advertise
    /// splittable placement while every cluster node reads the full input.
    ///
    /// # Errors
    /// Returns a configuration error unless the connector implements exact
    /// vnode-scoped input ownership.
    fn set_vnode_assignment(
        &mut self,
        _source_identity: &str,
        _registry: Arc<laminar_core::state::VnodeRegistry>,
        _self_id: laminar_core::state::NodeId,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "source advertises splittable placement but does not implement vnode assignment".into(),
        ))
    }

    /// Close the connection and release resources.
    async fn close(&mut self) -> Result<(), ConnectorError>;

    /// Returns a [`Notify`] handle that is signalled when new data is available.
    ///
    /// When `Some`, the pipeline coordinator awaits the notification instead of
    /// polling on a timer, eliminating idle CPU usage. Push-driven sources should
    /// return `Some` and call `notify.notify_one()` when data arrives.
    ///
    /// The default implementation returns `None`, which causes the pipeline to
    /// fall back to timer-based polling (suitable for batch/file sources).
    fn data_ready_notify(&self) -> Option<Arc<Notify>> {
        None
    }

    /// Declare recovery and placement semantics for this exact configuration.
    /// This hook must be deterministic, configuration-only, and free of external I/O;
    /// admission and checkpoint identity inspect it before `start()`.
    ///
    /// # Errors
    ///
    /// Returns an error when the concrete configuration cannot provide a valid
    /// recovery, placement, or input contract.
    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError>;

    /// Return connector-owned semantic options for durable recovery identity.
    ///
    /// The hook must be deterministic, configuration-only, and free of external
    /// I/O. `Some` replaces the raw property map in the pipeline identity;
    /// `None` asks the runtime to use its conservative sanitized-property
    /// fallback. A connector may omit operational endpoints or credentials only
    /// when its checkpoint independently binds the exact external object.
    ///
    /// # Errors
    ///
    /// Returns a configuration error when the semantic identity cannot be
    /// derived from the supplied source configuration.
    fn recovery_identity_options(
        &self,
        _config: &ConnectorConfig,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, ConnectorError> {
        Ok(None)
    }

    /// How far the upstream of a source configured by `config` has been written, for reads
    /// that must include it. Configuration only, no external I/O. The default, `None`, means the
    /// connector cannot tell, and such reads are refused.
    ///
    /// # Errors
    ///
    /// Returns a configuration error when `config` is invalid for this connector.
    fn recency(
        &self,
        _config: &ConnectorConfig,
    ) -> Result<Option<Arc<dyn super::SourceRecency>>, ConnectorError> {
        Ok(None)
    }

    /// Acknowledge that `epoch` has been durably committed.
    ///
    /// Called after the manifest and exact engine commit decision are durable. Coordinated
    /// external sink publication may complete asynchronously afterward. The `checkpoint` is the exact
    /// per-source `SourceCheckpoint` that was persisted into the manifest
    /// for this epoch — sources can rely on it to advance external offset
    /// state (broker group offsets, lookup-DB cursors, ack tokens) using
    /// values that match what's durable.
    ///
    /// May be called with an empty `checkpoint` for timer-driven commits
    /// where no per-source state was captured; implementations should
    /// treat that as a no-op for any externally-visible advancement.
    ///
    /// Idempotent — a retry after cancellation is legal.
    ///
    /// # Errors
    ///
    /// The epoch is already durable and cannot be rolled back. During normal processing an error
    /// faults replay-capable pipelines so recovery retries the advisory upstream commit; during
    /// shutdown it is logged and the durable `LaminarDB` checkpoint remains authoritative.
    async fn notify_epoch_committed(
        &mut self,
        _epoch: u64,
        _checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }
}
