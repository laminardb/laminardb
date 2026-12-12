//! Error types for the `LaminarDB` facade.

use laminar_core::error_codes;

/// Errors from database operations.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// SQL parse error
    Sql(#[from] laminar_sql::Error),

    /// Core engine error
    Engine(#[from] laminar_core::Error),

    /// Streaming API error
    Streaming(#[from] laminar_core::streaming::StreamingError),

    /// `DataFusion` error (translated to user-friendly messages on display)
    DataFusion(#[from] datafusion_common::DataFusionError),

    /// Source not found
    SourceNotFound(String),

    /// Sink not found
    SinkNotFound(String),

    /// Query not found
    QueryNotFound(String),

    /// Source already exists
    SourceAlreadyExists(String),

    /// Sink already exists
    SinkAlreadyExists(String),

    /// Stream not found
    StreamNotFound(String),

    /// Stream already exists
    StreamAlreadyExists(String),

    /// Table not found
    TableNotFound(String),

    /// Table already exists
    TableAlreadyExists(String),

    /// A local reference-table update or replacement exceeded its live quota before mutation.
    ReferenceTableQuotaExceeded {
        /// Table whose final state was rejected.
        table: String,
        /// Projected live row count.
        rows: usize,
        /// Projected retained-memory charge.
        bytes: usize,
        /// Configured per-table row limit.
        max_rows: usize,
        /// Configured per-table retained-memory limit.
        max_bytes: usize,
    },

    /// Insert error
    InsertError(String),

    /// Schema mismatch between Rust type and SQL definition
    SchemaMismatch(String),

    /// Invalid SQL statement for the operation
    InvalidOperation(String),

    /// Requested subscription epoch has committed but its replay suffix was pruned.
    SubscriptionReplayPruned {
        /// Subscription object name.
        name: String,
        /// Checkpoint epoch requested by the subscriber.
        requested: u64,
        /// Earliest checkpoint epoch whose cut remains replayable.
        earliest_retained: u64,
    },

    /// Requested subscription epoch has not committed.
    SubscriptionEpochNotCommitted {
        /// Subscription object name.
        name: String,
        /// Checkpoint epoch requested by the subscriber.
        requested: u64,
        /// Newest durably committed checkpoint epoch, if one exists.
        latest_committed: Option<u64>,
    },

    /// Requested sequence resume needs entries that are no longer retained.
    SubscriptionSequencePruned {
        /// Subscription object name.
        name: String,
        /// Last sequence received by the subscriber.
        requested_sequence: u64,
        /// Earliest replayable sequence; `None` when no history is retained.
        earliest_retained_sequence: Option<u64>,
    },

    /// Requested subscription sequence has not been published.
    SubscriptionSequenceNotPublished {
        /// Subscription object name.
        name: String,
        /// Sequence requested by the subscriber.
        requested_sequence: u64,
        /// Sequence that the next published entry will receive.
        next_sequence: u64,
    },

    /// Structured committed cluster-subscription failure.
    Subscription(#[from] crate::subscription::ClusterSubscriptionError),

    /// Typed durable topology authority failure.
    #[cfg(feature = "cluster")]
    Topology(#[from] laminar_core::cluster::control::TopologyError),

    /// SQL-generated request identity retained when submission has an uncertain outcome.
    #[cfg(feature = "cluster")]
    TopologySubmission {
        /// UUID to use for definitive status reads and retries.
        operation_id: laminar_core::cluster::control::TopologyOperationId,
        /// Original typed failure, preserving its registry code and source chain.
        source: Box<Self>,
    },

    /// A topology migration was recorded, but the migrated pipeline did not start; the next start
    /// runs it.
    TopologyMigrationNotStarted {
        /// The recorded migration.
        receipt: Box<crate::TopologyMigrationReceipt>,
        /// Why the migrated pipeline did not start.
        source: Box<Self>,
    },

    /// SQL parse error (from streaming parser)
    SqlParse(#[from] laminar_sql::parser::ParseError),

    /// Database is shut down
    Shutdown,

    /// Checkpoint error
    Checkpoint(String),

    /// Checkpoint store error (preserves structured source error).
    CheckpointStore(#[from] laminar_core::checkpoint::checkpoint_store::CheckpointStoreError),

    /// Unresolved config variable
    UnresolvedConfigVar(String),

    /// Connector error
    Connector(String),

    /// Connector operation error (preserves structured source error).
    ConnectorOp(#[from] laminar_connectors::error::ConnectorError),

    /// Pipeline error (start/shutdown lifecycle)
    Pipeline(String),

    /// A deterministic record-path failure that retry or checkpoint recovery cannot repair.
    PipelineTerminal(String),

    /// `BackpressurePolicy::Fail` tripped; coordinator halts the pipeline.
    BackpressureFail(String),

    /// Prospective graph input exceeds a port's retained-byte or batch limit. Operator state
    /// may already have changed, so the generation halts before output publication or retry.
    GraphBufferBudgetExceeded {
        /// Destination operator or source name.
        node: String,
        /// Destination input port.
        port: u8,
        /// Projected retained batch count, including the rejected input.
        batches: usize,
        /// Projected retained Arrow charge, including the rejected input.
        bytes: usize,
        /// Configured batch limit; zero disables the count limit.
        max_batches: usize,
        /// Configured byte limit; `None` disables the byte limit.
        max_bytes: Option<usize>,
    },

    /// A cross-node shuffle target isn't reachable yet (cluster formation).
    /// Recoverable — `OperatorGraph::execute_single_operator` defers on it.
    ShuffleNotReady(String),

    /// A permanent structural shuffle-routing failure. Retrying or restoring the same input cannot
    /// repair it, so the pipeline must halt instead of entering a recovery loop.
    ShuffleTerminal(String),

    /// A cross-node shuffle send failed after an earlier frame was admitted to the transport and
    /// may reach its peer. Unlike [`Self::ShuffleNotReady`], this must not be replayed locally: a
    /// retry could double-fold the admitted rows. Recovery rewinds the complete failure domain to a
    /// durable cut before replay.
    ShufflePartialSend(String),

    /// A cross-node shuffle send waited the configured stall timeout without progress, so its
    /// peer's stream stopped draining. Retrying would wait again; recovery rewinds the failure
    /// domain to a durable cut.
    ShuffleSendStalled(String),

    /// A stateful operator may have changed local state before the attempt failed. This denotes an
    /// indeterminate apply outcome, not proof that exactly a prefix was applied. The graph must not
    /// replay that input against the possibly changed state; recovery rewinds the failure domain to
    /// its last durable cut.
    StatefulOperatorPartialApply(String),

    /// Managed working state crossed the configured pipeline-wide charged-byte envelope. The
    /// current graph generation must halt: replaying the same input against the same limit would
    /// loop, and a record-path detection may follow state mutation but always precedes output.
    ManagedStateBudgetExceeded {
        /// Boundary at which the excess was detected.
        context: String,
        /// Combined live, prepared, and retired charged bytes.
        accounted_bytes: usize,
        /// Configured pipeline-wide maximum.
        limit_bytes: usize,
    },

    /// A keyed aggregate or window would hold more groups than its cardinality cap. It halts for
    /// the same reason as [`Self::ManagedStateBudgetExceeded`]: replay refills the same groups.
    GroupLimitExceeded {
        /// Boundary at which the excess was detected.
        context: String,
        /// Projected group count.
        groups: usize,
        /// Group cap.
        limit: usize,
    },

    /// Query pipeline error — wraps a `DataFusion` error with stream context.
    /// Unlike `Pipeline`, this variant is translated to user-friendly messages.
    QueryPipeline {
        /// The stream or query name where the error occurred.
        context: String,
        /// The translated error message (already processed through
        /// `translate_datafusion_error`).
        translated: String,
    },

    /// Materialized view error
    MaterializedView(String),

    /// A read of materialized views at a committed checkpoint could not be served.
    CommittedRead(crate::mv_store::CommittedReadError),

    /// A local materialized-view update or restore exceeded its live or staging quota.
    MaterializedViewQuotaExceeded {
        /// View whose projected state was rejected.
        view: String,
        /// Projected live or staged row count (distinct rows for multisets).
        rows: usize,
        /// Projected retained-memory charge.
        bytes: usize,
        /// Effective per-view row limit for the rejected phase.
        max_rows: usize,
        /// Effective per-view byte limit for the rejected phase.
        max_bytes: usize,
    },

    /// Storage backend error.
    Storage(String),

    /// Configuration / profile validation error
    Config(String),

    /// Operation is not yet implemented.
    Unsupported(String),
}

impl DbError {
    /// Create a `QueryPipeline` error from a `DataFusion` error with stream context.
    ///
    /// The `DataFusion` error is translated to a user-friendly message with
    /// structured error codes. The raw `DataFusion` internals are never exposed.
    pub fn query_pipeline(
        context: impl Into<String>,
        df_error: &datafusion_common::DataFusionError,
    ) -> Self {
        let translated = laminar_sql::error::translate_datafusion_error(&df_error.to_string());
        Self::QueryPipeline {
            context: context.into(),
            translated: translated.to_string(),
        }
    }

    /// Create a `QueryPipeline` error from a `DataFusion` error with stream
    /// context and available column names for typo suggestions.
    pub fn query_pipeline_with_columns(
        context: impl Into<String>,
        df_error: &datafusion_common::DataFusionError,
        available_columns: &[&str],
    ) -> Self {
        let translated = laminar_sql::error::translate_datafusion_error_with_context(
            &df_error.to_string(),
            Some(available_columns),
        );
        Self::QueryPipeline {
            context: context.into(),
            translated: translated.to_string(),
        }
    }

    /// Create a `QueryPipeline` error from an Arrow error with stream context.
    pub fn query_pipeline_arrow(
        context: impl Into<String>,
        arrow_error: &arrow::error::ArrowError,
    ) -> Self {
        let translated = laminar_sql::error::translate_datafusion_error(&arrow_error.to_string());
        Self::QueryPipeline {
            context: context.into(),
            translated: translated.to_string(),
        }
    }

    /// Returns the structured `LDB-NNNN` error code for this error.
    ///
    /// Every `DbError` variant maps to a stable error code that can be used
    /// for programmatic handling, log searching, and metrics.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Sql(_) | Self::SqlParse(_) => error_codes::SQL_UNSUPPORTED,
            Self::Engine(_) | Self::Streaming(_) => error_codes::INTERNAL,
            Self::DataFusion(_) => error_codes::QUERY_EXECUTION_FAILED,
            Self::SourceNotFound(_) => error_codes::SOURCE_NOT_FOUND,
            Self::SinkNotFound(_) => error_codes::SINK_NOT_FOUND,
            Self::QueryNotFound(_) | Self::StreamNotFound(_) | Self::TableNotFound(_) => {
                error_codes::SQL_TABLE_NOT_FOUND
            }
            Self::SourceAlreadyExists(_)
            | Self::StreamAlreadyExists(_)
            | Self::TableAlreadyExists(_) => error_codes::SOURCE_ALREADY_EXISTS,
            Self::SinkAlreadyExists(_) => error_codes::SINK_ALREADY_EXISTS,
            Self::InsertError(_) => error_codes::CONNECTOR_WRITE_ERROR,
            Self::SchemaMismatch(_) => error_codes::SCHEMA_MISMATCH,
            Self::InvalidOperation(_)
            | Self::ReferenceTableQuotaExceeded { .. }
            | Self::SubscriptionReplayPruned { .. }
            | Self::SubscriptionEpochNotCommitted { .. }
            | Self::SubscriptionSequencePruned { .. }
            | Self::SubscriptionSequenceNotPublished { .. }
            | Self::Unsupported(_) => error_codes::INVALID_OPERATION,
            Self::Subscription(error) => error.code(),
            #[cfg(feature = "cluster")]
            Self::Topology(error) => error.code(),
            #[cfg(feature = "cluster")]
            Self::TopologySubmission { source, .. } => source.code(),
            Self::TopologyMigrationNotStarted { source, .. } => source.code(),
            Self::Shutdown => error_codes::SHUTDOWN,
            Self::Checkpoint(_) | Self::CheckpointStore(_) => error_codes::CHECKPOINT_FAILED,
            Self::UnresolvedConfigVar(_) => error_codes::UNRESOLVED_CONFIG_VAR,
            Self::Connector(_) | Self::ConnectorOp(_) => error_codes::CONNECTOR_CONNECTION_FAILED,
            Self::Pipeline(_)
            | Self::PipelineTerminal(_)
            | Self::BackpressureFail(_)
            | Self::GraphBufferBudgetExceeded { .. }
            | Self::ShuffleNotReady(_)
            | Self::ShuffleTerminal(_)
            | Self::ShufflePartialSend(_)
            | Self::ShuffleSendStalled(_)
            | Self::StatefulOperatorPartialApply(_) => error_codes::PIPELINE_ERROR,
            Self::ManagedStateBudgetExceeded { .. } | Self::GroupLimitExceeded { .. } => {
                error_codes::MANAGED_STATE_BUDGET_EXCEEDED
            }
            Self::QueryPipeline { .. } => error_codes::QUERY_PIPELINE_ERROR,
            Self::MaterializedView(_)
            | Self::MaterializedViewQuotaExceeded { .. }
            | Self::CommittedRead(_) => error_codes::MATERIALIZED_VIEW_ERROR,
            Self::Storage(_) => error_codes::WAL_ERROR,
            Self::Config(_) => error_codes::INVALID_CONFIG,
        }
    }

    /// `true` for [`Self::ShuffleNotReady`] — the operator defers instead of failing the cycle.
    #[must_use]
    pub fn is_shuffle_not_ready(&self) -> bool {
        matches!(self, Self::ShuffleNotReady(_))
    }

    /// `true` when retry or recovery cannot repair the current input and the pipeline must stop.
    #[must_use]
    pub fn requires_pipeline_halt(&self) -> bool {
        matches!(
            self,
            Self::PipelineTerminal(_)
                | Self::BackpressureFail(_)
                | Self::GraphBufferBudgetExceeded { .. }
                | Self::ShuffleTerminal(_)
                | Self::ManagedStateBudgetExceeded { .. }
                | Self::GroupLimitExceeded { .. }
                | Self::MaterializedViewQuotaExceeded { .. }
        )
    }

    /// `true` when failure-domain isolation cannot safely keep the current pipeline alive.
    #[must_use]
    pub fn requires_pipeline_recovery(&self) -> bool {
        matches!(
            self,
            Self::Checkpoint(_)
                | Self::ShufflePartialSend(_)
                | Self::ShuffleSendStalled(_)
                | Self::StatefulOperatorPartialApply(_)
        )
    }

    /// Whether this error is transient (retryable).
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Streaming(_)
            | Self::Connector(_)
            | Self::Checkpoint(_)
            | Self::CheckpointStore(_) => true,
            Self::ConnectorOp(e) => e.is_transient(),
            _ => false,
        }
    }
}

impl std::fmt::Display for DbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(e) => write!(f, "SQL error: {e}"),
            Self::Engine(e) => write!(f, "Engine error: {e}"),
            Self::Streaming(e) => write!(f, "Streaming error: {e}"),
            Self::DataFusion(e) => {
                let translated = laminar_sql::error::translate_datafusion_error(&e.to_string());
                write!(f, "{translated}")
            }
            Self::SourceNotFound(name) => {
                write!(f, "[{}] Source '{name}' not found", self.code())
            }
            Self::SinkNotFound(name) => {
                write!(f, "[{}] Sink '{name}' not found", self.code())
            }
            Self::QueryNotFound(name) => {
                write!(f, "[{}] Query '{name}' not found", self.code())
            }
            Self::SourceAlreadyExists(name) => {
                write!(f, "[{}] Source '{name}' already exists", self.code())
            }
            Self::SinkAlreadyExists(name) => {
                write!(f, "[{}] Sink '{name}' already exists", self.code())
            }
            Self::StreamNotFound(name) => {
                write!(f, "[{}] Stream '{name}' not found", self.code())
            }
            Self::StreamAlreadyExists(name) => {
                write!(f, "[{}] Stream '{name}' already exists", self.code())
            }
            Self::TableNotFound(name) => {
                write!(f, "[{}] Table '{name}' not found", self.code())
            }
            Self::TableAlreadyExists(name) => {
                write!(f, "[{}] Table '{name}' already exists", self.code())
            }
            Self::InsertError(msg) => {
                write!(f, "[{}] Insert error: {msg}", self.code())
            }
            Self::SchemaMismatch(msg) => {
                write!(f, "[{}] Schema mismatch: {msg}", self.code())
            }
            Self::InvalidOperation(msg) => {
                write!(f, "[{}] Invalid operation: {msg}", self.code())
            }
            Self::SubscriptionReplayPruned { .. }
            | Self::SubscriptionEpochNotCommitted { .. }
            | Self::SubscriptionSequencePruned { .. }
            | Self::SubscriptionSequenceNotPublished { .. } => self.fmt_subscription_start_error(f),
            Self::Subscription(error) => write!(f, "[{}] {error}", self.code()),
            #[cfg(feature = "cluster")]
            Self::Topology(error) => write!(f, "{error}"),
            #[cfg(feature = "cluster")]
            Self::TopologySubmission { operation_id, source } => write!(f,
                "{source}; topology operation {} may be admitted; query status and retry the same identity",
                operation_id.get()),
            Self::TopologyMigrationNotStarted { receipt, source } => write!(
                f,
                "{source}; the topology migration is recorded in catalog version {} and the next \
                 start runs the migrated pipeline",
                receipt.catalog_version
            ),
            Self::SqlParse(e) => write!(f, "SQL parse error: {e}"),
            Self::Shutdown => write!(f, "[{}] Database is shut down", self.code()),
            Self::Checkpoint(msg) => {
                write!(f, "[{}] Checkpoint error: {msg}", self.code())
            }
            Self::CheckpointStore(e) => {
                write!(f, "[{}] Checkpoint store error: {e}", self.code())
            }
            Self::UnresolvedConfigVar(msg) => {
                write!(f, "[{}] Unresolved config variable: {msg}", self.code())
            }
            Self::Connector(msg) => {
                write!(f, "[{}] Connector error: {msg}", self.code())
            }
            Self::ConnectorOp(e) => {
                write!(f, "[{}] Connector error: {e}", self.code())
            }
            Self::Pipeline(_)
            | Self::PipelineTerminal(_)
            | Self::BackpressureFail(_)
            | Self::GraphBufferBudgetExceeded { .. }
            | Self::ShuffleNotReady(_)
            | Self::ShuffleTerminal(_)
            | Self::ShufflePartialSend(_)
            | Self::ShuffleSendStalled(_)
            | Self::StatefulOperatorPartialApply(_)
            | Self::ReferenceTableQuotaExceeded { .. }
            | Self::MaterializedViewQuotaExceeded { .. }
            | Self::ManagedStateBudgetExceeded { .. }
            | Self::GroupLimitExceeded { .. } => self.fmt_execution_error(f),
            Self::QueryPipeline {
                context,
                translated,
            } => write!(f, "Stream '{context}': {translated}"),
            Self::MaterializedView(msg) => {
                write!(f, "[{}] Materialized view error: {msg}", self.code())
            }
            Self::CommittedRead(error) => {
                write!(f, "[{}] Committed read: {error}", self.code())
            }
            Self::Storage(msg) => {
                write!(f, "[{}] Storage error: {msg}", self.code())
            }
            Self::Config(msg) => {
                write!(f, "[{}] Config error: {msg}", self.code())
            }
            Self::Unsupported(msg) => {
                write!(f, "[{}] Unsupported: {msg}", self.code())
            }
        }
    }
}

impl DbError {
    fn fmt_subscription_start_error(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SubscriptionReplayPruned {
                name,
                requested,
                earliest_retained,
            } => write!(
                f,
                "[{}] Epoch {requested} for stream '{name}' is no longer retained (earliest retained is {earliest_retained})",
                self.code()
            ),
            Self::SubscriptionEpochNotCommitted {
                name,
                requested,
                latest_committed,
            } => match latest_committed {
                Some(latest) => write!(
                    f,
                    "[{}] Epoch {requested} for stream '{name}' is not committed (latest committed is {latest})",
                    self.code()
                ),
                None => write!(
                    f,
                    "[{}] Epoch {requested} for stream '{name}' is not committed (no committed epoch is available)",
                    self.code()
                ),
            },
            Self::SubscriptionSequencePruned {
                name,
                requested_sequence,
                earliest_retained_sequence,
            } => match earliest_retained_sequence {
                Some(earliest) => write!(
                    f,
                    "[{}] Sequence {requested_sequence} for stream '{name}' is no longer retained (earliest retained sequence is {earliest})",
                    self.code()
                ),
                None => write!(
                    f,
                    "[{}] Sequence {requested_sequence} for stream '{name}' is no longer retained (no replay history is retained)",
                    self.code()
                ),
            },
            Self::SubscriptionSequenceNotPublished {
                name,
                requested_sequence,
                next_sequence,
            } => write!(
                f,
                "[{}] Sequence {requested_sequence} for stream '{name}' has not been published (next sequence is {next_sequence})",
                self.code()
            ),
            _ => unreachable!("subscription-start formatting is dispatched only for start errors"),
        }
    }

    fn fmt_execution_error(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pipeline(msg) => {
                write!(f, "[{}] Pipeline error: {msg}", self.code())
            }
            Self::PipelineTerminal(msg) => {
                write!(f, "[{}] Terminal pipeline error: {msg}", self.code())
            }
            Self::BackpressureFail(msg) => {
                write!(f, "[{}] Backpressure fail: {msg}", self.code())
            }
            Self::GraphBufferBudgetExceeded {
                node, port, batches, bytes, max_batches, max_bytes,
            } => write!(
                f,
                "[{}] Graph input budget exceeded at '{node}' port {port}: projected={batches} batches/{bytes} bytes, limits={max_batches} batches/{max_bytes:?} bytes; reduce batch size or increase graph input limits; terminal fault resolution is required before restarting",
                self.code()
            ),
            Self::ShuffleNotReady(msg) => {
                write!(f, "[{}] Shuffle target not ready: {msg}", self.code())
            }
            Self::ShuffleTerminal(msg) => {
                write!(f, "[{}] Terminal shuffle routing error: {msg}", self.code())
            }
            Self::ShufflePartialSend(msg) => {
                write!(f, "[{}] Shuffle partial send: {msg}", self.code())
            }
            Self::ShuffleSendStalled(msg) => {
                write!(f, "[{}] Shuffle send stalled: {msg}", self.code())
            }
            Self::StatefulOperatorPartialApply(msg) => {
                write!(
                    f,
                    "[{}] Stateful operator partial apply: {msg}",
                    self.code()
                )
            }
            Self::ManagedStateBudgetExceeded {
                context,
                accounted_bytes,
                limit_bytes,
            } => write!(
                f,
                "[{}] Managed state budget exceeded during {context}: accounted={accounted_bytes} bytes, limit={limit_bytes} bytes",
                self.code()
            ),
            Self::GroupLimitExceeded {
                context,
                groups,
                limit,
            } => write!(
                f,
                "[{}] Group limit exceeded during {context}: groups={groups}, limit={limit}",
                self.code()
            ),
            Self::MaterializedViewQuotaExceeded { view, rows, bytes, max_rows, max_bytes } => write!(
                f, "[{}] Materialized-view '{view}' quota exceeded: projected={rows} rows/{bytes} bytes, limits={max_rows} rows/{max_bytes} bytes", self.code()
            ),
            Self::ReferenceTableQuotaExceeded { table, rows, bytes, max_rows, max_bytes } => write!(
                f, "[{}] Reference-table '{table}' quota exceeded: projected={rows} rows/{bytes} bytes, limits={max_rows} rows/{max_bytes} bytes", self.code()
            ),
            _ => unreachable!("execution formatting is dispatched only for execution errors"),
        }
    }
}
