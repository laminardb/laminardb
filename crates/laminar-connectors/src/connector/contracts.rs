//! Source and sink delivery, topology, and changelog contracts.

use std::str::FromStr;

/// Delivery guarantee level for the pipeline.
///
/// Configures the expected end-to-end delivery semantics. The pipeline
/// validates at startup that all sources and sinks meet the requirements
/// for the chosen guarantee level.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryGuarantee {
    /// Best effort: no replay contract. Intended for bare-metal/embedded
    /// low-latency pipelines that explicitly accept loss on failure.
    #[default]
    BestEffort,
    /// At-least-once: records may be replayed on recovery. Requires
    /// checkpointing and replayable sources.
    AtLeastOnce,
    /// Exactly-once: no duplicates or losses. Requires all sources to
    /// support replay, all sinks to support exactly-once, and checkpoint
    /// to be enabled.
    ExactlyOnce,
}

impl std::fmt::Display for DeliveryGuarantee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeliveryGuarantee::BestEffort => write!(f, "best-effort"),
            DeliveryGuarantee::AtLeastOnce => write!(f, "at-least-once"),
            DeliveryGuarantee::ExactlyOnce => write!(f, "exactly-once"),
        }
    }
}

impl FromStr for DeliveryGuarantee {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().replace('-', "_").as_str() {
            "best_effort" | "besteffort" | "none" => Ok(Self::BestEffort),
            "at_least_once" | "atleastonce" => Ok(Self::AtLeastOnce),
            "exactly_once" | "exactlyonce" => Ok(Self::ExactlyOnce),
            other => Err(format!("unknown delivery guarantee: '{other}'")),
        }
    }
}

/// Recovery semantics provided by a source.
///
/// This is deliberately a small, ordered set of operational contracts rather
/// than a collection of independent capability flags. A source must advertise
/// the strongest contract its implementation can actually uphold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceConsistency {
    /// Events cannot be reconstructed after the runtime has accepted them.
    #[default]
    Ephemeral,
    /// A persisted source position can be used to reproduce accepted events.
    Replayable,
    /// Replay is supported, and upstream progress/resources advance only when
    /// the corresponding `LaminarDB` checkpoint is durably committed.
    CommitCoupled,
}

impl SourceConsistency {
    /// Whether a persisted source position can be replayed after recovery.
    #[must_use]
    pub const fn supports_replay(self) -> bool {
        !matches!(self, Self::Ephemeral)
    }

    /// Whether checkpoint commits are required for safe upstream progress.
    #[must_use]
    pub const fn requires_checkpointing(self) -> bool {
        matches!(self, Self::CommitCoupled)
    }
}

/// How a source may be placed across runtime nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceTopology {
    /// Exactly one runtime instance owns the source.
    #[default]
    Singleton,
    /// Input partitions can be assigned independently across runtime nodes.
    Splittable,
    /// Each runtime node receives a distinct, node-local input stream.
    NodeLocalIngress,
}

/// Where the state a source resumes from lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceLocality {
    /// Upstream or the committed checkpoint holds it, so any node can resume the source.
    #[default]
    Portable,
    /// A receive journal on the local disk of the node that runs the source.
    LocalJournal,
    /// Input files on the local filesystem of the node that runs the source.
    LocalFiles,
}

/// Fixed input channels of a split source, each read by the owner of the vnode the engine's
/// channel route gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
pub struct SourceChannelPlacement {
    /// Number of input channels, fixed for the life of the pipeline.
    pub channels: std::num::NonZeroU32,
    /// Route from a channel index to its vnode.
    pub route: laminar_core::state::SourceChannelRoute,
}

/// Update model emitted by a configured source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceInputMode {
    /// Every row is an insertion.
    #[default]
    AppendOnly,
    /// Current row images and deletes are reconciled by the declared primary key.
    KeyedUpsert,
    /// Decoded rows carry a non-null, non-zero `Int64` `__weight` column.
    FullChangelog,
}

/// Whether a source emits an ordered deterministic position for every decoded row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceRowPositionCapability {
    /// The source does not provide row positions.
    #[default]
    Unavailable,
    /// Every emitted row carries a replay position. Within one source run, `(order_key,
    /// sub_offset)` is nondecreasing per partition across batches; recovery may restart from an
    /// earlier position. Replaying an equal position must produce the same logical row and
    /// mutation. This does not define the merge order of independent partitions. A watermark on
    /// such a source follows each partition as an input channel, so every checkpoint must name
    /// the partitions its rows use as its input channels.
    OrderedDeterministic,
}

/// Row order and batch boundaries reproduced when resuming a source cursor.
///
/// This is separate from row positions and delivery guarantees. The runtime must enforce
/// the declared batch boundaries before relying on them for input/timer replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceReplayOrder {
    /// The source does not promise a replay order.
    #[default]
    Unspecified,
    /// One physical input channel reproduces the same ordered suffix from a committed cursor,
    /// including the order of different keys. Poll size and timing must not reorder rows, and
    /// recovery must retain the channel identity. Independent-channel merging is excluded;
    /// this raw row-order promise does not reproduce watermark cuts.
    SingleChannel,
    /// One global physical channel, with the same ordered rows in the same nonempty batches
    /// after a committed cursor. Poll limits and timing must not change batch membership.
    /// The channel may move between nodes under splittable placement; independent channels
    /// are excluded. Deterministic row positions and bounded atomic batches are required.
    ///
    /// Process-function execution treats each batch as one input/watermark cut. The engine
    /// derives event-time progress from that batch and excludes external and wall-clock
    /// advancement. Transport batching may change within a cut without changing its end.
    SingleChannelFixedBatches,
}

/// Complete source admission contract for a concrete connector configuration.
///
/// Cluster topology certificates hash this serialization, so a new field serializes only when it
/// differs from its default, and a released connector's hashed fields keep their values; otherwise
/// nodes refuse every change certified before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[allow(clippy::struct_excessive_bools)] // Independent certifications, two of them unhashed.
pub struct SourceContract {
    /// Recovery and external-progress semantics.
    pub consistency: SourceConsistency,
    /// Valid runtime placement model.
    pub topology: SourceTopology,
    /// Update model produced after connector decoding.
    pub input_mode: SourceInputMode,
    /// Deterministic per-row position support.
    pub row_positions: SourceRowPositionCapability,
    /// Order reproduced from a persisted cursor; unspecified unless explicitly declared.
    pub replay_order: SourceReplayOrder,
    /// Where the state the source resumes from lives; portable unless explicitly declared.
    pub locality: SourceLocality,
    /// Channels the engine places on vnodes; absent for a source that is not split or that
    /// places its own input partitions.
    pub placement: Option<SourceChannelPlacement>,
    exact_delivery_certified: bool,
    cluster_exact_delivery_certified: bool,
    cluster_singleton_placement: bool,
    /// Wording only: topology digests hash this contract, and certified migrations must still
    /// match after the message changes.
    #[serde(skip)]
    cluster_singleton_refusal: Option<&'static str>,
    /// Exactly-once certification granted after released cluster topologies hashed this
    /// connector's contract; unhashed, so their migrations still restore.
    #[serde(skip)]
    unhashed_exact_delivery_certified: bool,
    /// Cluster exactly-once certification granted the same way.
    #[serde(skip)]
    unhashed_cluster_exact_delivery_certified: bool,
}

impl SourceContract {
    /// Construct a source contract from its recovery, placement, and update dimensions.
    /// Exactly-once certification defaults to fail-closed.
    #[must_use]
    pub const fn new(
        consistency: SourceConsistency,
        topology: SourceTopology,
        input_mode: SourceInputMode,
    ) -> Self {
        Self {
            consistency,
            topology,
            input_mode,
            row_positions: SourceRowPositionCapability::Unavailable,
            replay_order: SourceReplayOrder::Unspecified,
            locality: SourceLocality::Portable,
            placement: None,
            exact_delivery_certified: false,
            cluster_exact_delivery_certified: false,
            cluster_singleton_placement: false,
            cluster_singleton_refusal: None,
            unhashed_exact_delivery_certified: false,
            unhashed_cluster_exact_delivery_certified: false,
        }
    }

    /// Declare the source's per-row position contract.
    #[must_use]
    pub const fn with_row_positions(mut self, capability: SourceRowPositionCapability) -> Self {
        self.row_positions = capability;
        self
    }

    /// Declare the row order reproduced from a committed cursor. Connector implementations
    /// must uphold this for the exact configuration, independently of poll size and timing.
    #[must_use]
    pub const fn with_replay_order(mut self, order: SourceReplayOrder) -> Self {
        self.replay_order = order;
        self
    }

    /// Declare where the state the source resumes from lives.
    #[must_use]
    pub const fn with_locality(mut self, locality: SourceLocality) -> Self {
        self.locality = locality;
        self
    }

    /// Declare the fixed input channels the engine places on vnodes.
    #[must_use]
    pub const fn with_placement(mut self, placement: SourceChannelPlacement) -> Self {
        self.placement = Some(placement);
        self
    }

    /// Whether the declared source shape supports replay at fixed batch boundaries.
    /// The runtime must also enforce one physical channel and reproduce its watermark cuts.
    #[must_use]
    pub const fn supports_fixed_batch_replay(self) -> bool {
        self.supports_replay()
            && matches!(
                self.topology,
                SourceTopology::Singleton | SourceTopology::Splittable
            )
            && matches!(self.input_mode, SourceInputMode::AppendOnly)
            && matches!(
                self.row_positions,
                SourceRowPositionCapability::OrderedDeterministic
            )
            && matches!(
                self.replay_order,
                SourceReplayOrder::SingleChannelFixedBatches
            )
    }

    /// Mark a built-in connector whose exact-delivery suite is an engine release gate. Hashed: a
    /// connector released without it uses [`Self::with_unhashed_exact_delivery_certification`].
    ///
    /// Certification asserts that the source's barrier cut is exact: a restart from the cut reads
    /// every change after it once and none before it. A cut may still fall between the changes of
    /// one upstream transaction.
    #[must_use]
    pub(crate) const fn with_exact_delivery_certification(mut self) -> Self {
        self.exact_delivery_certified = true;
        self
    }

    /// [`Self::with_exact_delivery_certification`] for a connector whose contract released cluster
    /// topologies hashed before it was certified: the hashed contract stays as they certified it.
    #[cfg(feature = "mongodb-cdc")]
    #[must_use]
    pub(crate) const fn with_unhashed_exact_delivery_certification(mut self) -> Self {
        self.unhashed_exact_delivery_certified = true;
        self
    }

    /// Whether this source is certified for exactly-once delivery.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_exact_delivery_certified(self) -> bool {
        self.exact_delivery_certified || self.unhashed_exact_delivery_certified
    }

    /// Mark a built-in connector whose multi-node exact-delivery suite is an engine release gate.
    /// Hashed: a connector released without it uses
    /// [`Self::with_unhashed_cluster_exact_delivery_certification`]. Cluster exactly-once also
    /// requires exactly-once certification.
    #[must_use]
    pub(crate) const fn with_cluster_exact_delivery_certification(mut self) -> Self {
        self.cluster_exact_delivery_certified = true;
        self
    }

    /// Cluster twin of [`Self::with_unhashed_exact_delivery_certification`].
    #[cfg(feature = "mongodb-cdc")]
    #[must_use]
    pub(crate) const fn with_unhashed_cluster_exact_delivery_certification(mut self) -> Self {
        self.unhashed_cluster_exact_delivery_certified = true;
        self
    }

    /// Whether this source is certified for exactly-once delivery across cluster nodes.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_cluster_exact_delivery_certified(self) -> bool {
        self.cluster_exact_delivery_certified || self.unhashed_cluster_exact_delivery_certified
    }

    /// Mark a built-in singleton connector that one cluster node at a time may run: it can be
    /// closed on one node and started with `Resume` on another, and it acknowledges upstream only
    /// in `notify_epoch_committed`. A node keeps one instance, so a closed instance must start
    /// again when the source comes back, keeping its terminal task tracker. Its positioned rows,
    /// if any, share one partition: the engine renames it to the source's one input channel.
    #[must_use]
    pub(crate) const fn with_cluster_singleton_placement(mut self) -> Self {
        self.cluster_singleton_placement = true;
        self
    }

    /// Whether the engine may place this singleton source on one cluster node at a time.
    #[doc(hidden)]
    #[must_use]
    pub const fn supports_cluster_singleton_placement(self) -> bool {
        self.cluster_singleton_placement
    }

    /// Name the setting that keeps this singleton configuration out of a cluster, for admission
    /// to report in place of its generic refusal.
    #[cfg(feature = "mongodb-cdc")]
    #[must_use]
    pub(crate) const fn with_cluster_singleton_refusal(mut self, refusal: &'static str) -> Self {
        self.cluster_singleton_refusal = Some(refusal);
        self
    }

    /// Why the engine may not place this singleton source in a cluster, when the connector says.
    #[doc(hidden)]
    #[must_use]
    pub const fn cluster_singleton_refusal(self) -> Option<&'static str> {
        self.cluster_singleton_refusal
    }

    /// Whether a persisted source position can be replayed after recovery.
    #[must_use]
    pub const fn supports_replay(self) -> bool {
        self.consistency.supports_replay()
    }

    /// Whether checkpoint commits are required for safe upstream progress.
    #[must_use]
    pub const fn requires_checkpointing(self) -> bool {
        self.consistency.requires_checkpointing()
    }
}

/// Durability protocol provided by a sink.
///
/// This describes externally observable behaviour, not an implementation
/// detail such as whether the client library buffers or retries writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkConsistency {
    /// An accepted write can be lost when the connector or peer fails.
    #[default]
    Ephemeral,
    /// Successful writes are durably acknowledged, but replay may duplicate
    /// them because visibility is not coupled to a `LaminarDB` checkpoint.
    DurableAtLeastOnce,
    /// Output can be staged and made visible by the checkpoint commit
    /// protocol. This is necessary, but not sufficient, for exactly-once
    /// certification: namespaces and recovery cursors must also be fenced.
    CheckpointCommittable,
}

/// How a sink may be placed across runtime nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkTopology {
    /// Only one fenced runtime writer may target the configured destination.
    #[default]
    Singleton,
    /// Independent runtime writers can safely target the destination.
    MultiWriter,
    /// Writers may run on every node while each destination key, named by
    /// [`SinkConnector::destination_key`](super::SinkConnector::destination_key), is written by
    /// one node at a time: writes for one key from two nodes would land in no defined order.
    KeyPartitioned,
    /// Each runtime node owns a distinct local egress endpoint or audience.
    NodeLocalEgress,
}

/// The strongest input update model a configured sink understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkInputMode {
    /// Inserts only; retractions or deletes would be lost.
    #[default]
    AppendOnly,
    /// Rows are reconciled by a configured key, but the connector does not
    /// consume a native full-changelog envelope.
    KeyedUpsert,
    /// Inserts, updates, and deletes/retractions are represented faithfully.
    FullChangelog,
}

impl SinkInputMode {
    /// Whether this mode can faithfully consume a full Z-set changelog,
    /// including deletes/retractions.
    #[must_use]
    pub const fn accepts_full_changelog(self) -> bool {
        matches!(self, Self::FullChangelog)
    }
}

/// Complete sink admission contract for a concrete connector configuration.
///
/// Cluster topology certificates hash this serialization, so a new field serializes only when it
/// differs from its default; otherwise nodes refuse every change certified before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize)]
pub struct SinkContract {
    /// Durability and checkpoint-commit semantics.
    pub consistency: SinkConsistency,
    /// Valid runtime placement model.
    pub topology: SinkTopology,
    /// Strongest supported input update model.
    pub input_mode: SinkInputMode,
    /// True only for a built-in sink whose immutable phase-one and fenced
    /// external cursor protocol is certified for multi-node exact delivery.
    cluster_exact_delivery_certified: bool,
    /// The sink appends each change as a row with its weight instead of applying it by key.
    appends_changes: bool,
}

impl SinkContract {
    /// Construct a sink contract from its three explicit dimensions.
    #[must_use]
    pub const fn new(
        consistency: SinkConsistency,
        topology: SinkTopology,
        input_mode: SinkInputMode,
    ) -> Self {
        Self {
            consistency,
            topology,
            input_mode,
            cluster_exact_delivery_certified: false,
            appends_changes: false,
        }
    }

    /// Mark a sink that appends each change as a row with its weight, as a log, instead of
    /// applying it by key. Only meaningful with [`SinkInputMode::FullChangelog`].
    #[must_use]
    pub const fn with_appended_changes(mut self) -> Self {
        self.appends_changes = true;
        self
    }

    /// Whether the sink applies changes to rows by key (upserts and deletes) rather than
    /// appending every change; see [`ReplayRequirement`](super::ReplayRequirement).
    #[must_use]
    pub const fn applies_changes_by_key(self) -> bool {
        !matches!(self.input_mode, SinkInputMode::AppendOnly) && !self.appends_changes
    }

    /// Mark a built-in sink whose cluster exact-delivery protocol is a release gate.
    #[must_use]
    pub(crate) const fn with_cluster_exact_delivery_certification(mut self) -> Self {
        self.cluster_exact_delivery_certified = true;
        self
    }

    /// Whether this sink's complete multi-node exact-delivery protocol is certified.
    #[doc(hidden)]
    #[must_use]
    pub const fn is_cluster_exact_delivery_certified(self) -> bool {
        self.cluster_exact_delivery_certified
    }

    /// Whether this contract participates in checkpoint-owned external commit.
    #[must_use]
    pub const fn is_checkpoint_committable(self) -> bool {
        matches!(self.consistency, SinkConsistency::CheckpointCommittable)
    }

    /// Whether this contract faithfully consumes inserts, updates, and retractions.
    #[must_use]
    pub const fn accepts_full_changelog(self) -> bool {
        self.input_mode.accepts_full_changelog()
    }
}
