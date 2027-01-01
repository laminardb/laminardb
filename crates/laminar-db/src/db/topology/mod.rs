//! Durable topology status, admission and exact committed runtime lifecycle.

use laminar_core::cluster::control::{
    CatalogManifest, ClusterController, TopologyAdmissionStatus, TopologyCatalogState,
    TopologyJournalUsage, TopologyOperationId, TopologyVersion, TopologyWithdrawal,
};
use std::sync::atomic::Ordering;

use super::{DbError, DbState, LaminarDB};

mod activation;
mod added_sinks;
pub(super) mod catalog_changes;
mod commit;
pub(crate) use activation::InstalledTopologyRuntime;
mod forwarding;
mod installation;
mod migration_root;
mod planning;
mod preparation;
pub(crate) use planning::PLANNING_TIMEOUT;
pub(crate) use preparation::PreparationError;
mod recovery;
mod recovery_runtime;
mod restore;
mod retirement;
mod submission;
pub use submission::ClusterTopologyRequest;
mod target_preparation;
mod transport;
pub use planning::{
    ClusterTopologyObjectPlan, ClusterTopologyObjectTransition, ClusterTopologyValidation,
    TopologyActivationRequirement, TopologyInitialization, TopologyValidationScope,
};
pub(crate) use restore::TopologyRuntimeMetadata;
pub use restore::{PreparedTopologyRestore, PreparedTopologySourcePosition};

/// Committed catalog version this process replayed, with the shuffle generation peers expect.
/// Topology one is the legacy fabric and carries no fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplayedTopology {
    pub(crate) version: TopologyVersion,
    pub(crate) fence: Option<laminar_core::shuffle::ShuffleTopologyFence>,
}

impl ReplayedTopology {
    pub(crate) const BASELINE: Self = Self {
        version: TopologyVersion::BASELINE,
        fence: None,
    };

    pub(crate) fn from_catalog(catalog: &TopologyCatalogState) -> Result<Option<Self>, DbError> {
        let TopologyCatalogState::Versioned { committed, .. } = catalog else {
            return Ok(None);
        };
        let Some(commit) = committed else {
            return Ok(Some(Self::BASELINE));
        };
        let fence = laminar_core::shuffle::ShuffleTopologyFence::from_manifest(
            commit.topology_version,
            &commit.manifest,
        )
        .map_err(|error| {
            laminar_core::cluster::control::TopologyError::Invalid(error.to_string())
        })?;
        Ok(Some(Self {
            version: commit.topology_version,
            fence: Some(fence),
        }))
    }
}

/// Durable catalog version and this process's independently observed runtime activation.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ClusterTopologyStatus {
    /// Authority state: uninitialized, or sealed with its topology baseline.
    pub catalog: TopologyCatalogState,
    /// Committed logical version, absent for an uninitialized catalog.
    pub committed_version: Option<TopologyVersion>,
    /// Version replayed by this process and running with live authority and intake released.
    /// A persisted inventory alone never sets this field.
    pub locally_active_version: Option<TopologyVersion>,
    /// Committed version whose migration still freezes the complete owner map: it is not yet
    /// Active with its own committed checkpoint. Rescale only when this is absent.
    pub live_migration: Option<TopologyVersion>,
    /// Bounded request journal occupancy; new requests are rejected once it is full.
    pub journal: TopologyJournalUsage,
}

impl LaminarDB {
    /// Commit of a migration that still owns startup, assignment and recovery authority.
    pub(crate) async fn live_topology_commit(
        &self,
    ) -> Result<Option<laminar_core::cluster::control::TopologyCommit>, DbError> {
        let store = self
            .catalog_manifest_store
            .lock()
            .clone()
            .ok_or(laminar_core::cluster::control::TopologyError::Fenced)?;
        Ok(store.live_topology_commit().await?)
    }

    /// Read an admitted request's definitive status; no request ownership depends on this call.
    ///
    /// # Errors
    /// Fails outside cluster mode or for unavailable/corrupt durable evidence.
    pub async fn cluster_topology_operation_status(
        &self,
        operation_id: TopologyOperationId,
    ) -> Result<Option<TopologyAdmissionStatus>, DbError> {
        if !self.is_cluster_runtime() {
            return Err(DbError::InvalidOperation(
                "cluster topology status requires cluster mode".into(),
            ));
        }
        let store = self.catalog_manifest_store.lock().clone().ok_or_else(|| {
            DbError::InvalidOperation("cluster topology status requires a catalog authority".into())
        })?;
        Ok(store.operation_status(operation_id).await?)
    }

    /// Read why a node withdrew the change of `status` before its cut, if one did.
    ///
    /// # Errors
    /// Fails outside cluster mode or for an unreadable reason.
    pub async fn cluster_topology_withdrawal(
        &self,
        status: &TopologyAdmissionStatus,
    ) -> Result<Option<TopologyWithdrawal>, DbError> {
        let store = self.catalog_manifest_store.lock().clone().ok_or_else(|| {
            DbError::InvalidOperation("cluster topology status requires a catalog authority".into())
        })?;
        Ok(store.topology_withdrawal(status).await?)
    }

    /// Read the cluster's durable topology and this process's local activation evidence.
    ///
    /// This is a control-path read, with no catalog mutation, checkpoint allocation or source
    /// effects. It does not declare that other participants have activated.
    ///
    /// # Errors
    /// Fails outside cluster mode or for unavailable, corrupt or inconsistent authority.
    pub async fn cluster_topology_status(&self) -> Result<ClusterTopologyStatus, DbError> {
        if !self.is_cluster_runtime() {
            return Err(DbError::InvalidOperation(
                "cluster topology status requires cluster mode".into(),
            ));
        }
        let store = self.catalog_manifest_store.lock().clone().ok_or_else(|| {
            DbError::InvalidOperation("cluster topology status requires a catalog authority".into())
        })?;
        let catalog = store.topology_state().await?;
        let committed_version = catalog.committed_version();
        let replayed_version = self
            .replayed_topology
            .lock()
            .map(|replayed| replayed.version);
        let controller = self.cluster_controller.lock().clone();
        let live = store.live_topology_commit().await?;
        // A settled target is an ordinary deployment: running with open gates is its activation.
        let release_observed = match &catalog {
            TopologyCatalogState::Versioned {
                committed: Some(commit),
                ..
            } if live.as_ref() == Some(commit) => {
                let binding = self.installed_topology_runtime.lock().clone();
                match binding.filter(|binding| {
                    binding.input.operation().commit.as_ref() == Some(commit)
                        && !binding.shutdown.is_cancelled()
                        && self.owned_source_tasks.lock().iter().all(
                            crate::pipeline::streaming_coordinator::SourceTaskLease::is_running,
                        )
                        && self
                            .owned_sink_handles
                            .lock()
                            .iter()
                            .all(crate::sink_task::SinkTaskHandle::is_ready)
                }) {
                    Some(binding) if binding.recovery.is_some() => {
                        self.recovered_topology_runtime_is_active(&binding).await?
                    }
                    Some(binding) => store
                        .operation_status(commit.operation_id)
                        .await?
                        .is_some_and(|status| {
                            status.phase
                                == laminar_core::cluster::control::TopologyAdmissionPhase::Active
                                && status.activation.as_ref().is_some_and(|round| {
                                    round.release.as_ref().is_some_and(|release| {
                                        Some(release.authority_sequence)
                                            == binding.released_sequence
                                    }) && round.installations.iter().any(|receipt| {
                                        receipt.runtime_id == binding.runtime_id
                                            && receipt.process == binding.input.process()
                                    })
                                })
                        }),
                    None => false,
                }
            }
            _ => true,
        };
        let locally_active_version = if DbState::load(&self.state) == DbState::Running
            && release_observed
            && !self.source_gate.load(Ordering::Acquire)
            && !self.topology_cut_hold.load(Ordering::Acquire)
            && controller
                .as_ref()
                .is_some_and(|controller| self.has_live_authority_outside_recovery(controller))
            && replayed_version == committed_version
        {
            replayed_version
        } else {
            None
        };
        Ok(ClusterTopologyStatus {
            catalog,
            committed_version,
            locally_active_version,
            live_migration: live.map(|commit| commit.topology_version),
            journal: store.topology_journal_usage().await?,
        })
    }

    /// Whether this node holds its pipeline only to move it to a topology migration's target.
    /// Committed reads answer throughout. A fault, a recovery round or a lost process lease ends
    /// the cutover, even while the migration's cut is still held.
    #[must_use]
    pub fn topology_cutover_in_progress(&self) -> bool {
        self.topology_cut_hold.load(Ordering::Acquire)
            && DbState::load(&self.state) != DbState::Faulted
            && !self.is_closed()
            && self.pending_recovery_fault.load(Ordering::Acquire) == 0
            && self
                .cluster_controller
                .lock()
                .as_ref()
                .is_some_and(|controller| self.has_live_authority_outside_recovery(controller))
    }

    /// Whether no fence, terminal halt, recovery round or lost process lease holds this node.
    pub(crate) fn has_live_authority_outside_recovery(
        &self,
        controller: &ClusterController,
    ) -> bool {
        !self.cluster_authority_revoked.load(Ordering::Acquire)
            && !self.terminal_pipeline_halt.load(Ordering::Acquire)
            && !self.durable_terminal_recovery_fence.load(Ordering::Acquire)
            && !self.coordinated_recovery_in_progress()
            && controller.process_lease_is_live()
            && !controller.is_recovering()
    }
}

impl LaminarDB {
    pub(super) async fn validate_sealed_topology_bootstrap(
        &self,
        manifest: &CatalogManifest,
        parsed: &[(
            String,
            laminar_sql::parser::StreamingStatement,
            String,
            laminar_core::cluster::control::CatalogObjectKind,
        )],
    ) -> Result<Vec<crate::handle::ExecuteResult>, DbError> {
        // The configuration need not name the outputs of process functions, and can name them in any
        // order. The replay has compared the functions that run with the registered ones.
        let mut configured = Vec::with_capacity(parsed.len());
        let mut configured_outputs = Vec::new();
        for entry in parsed {
            if crate::process_function::defines_process_stream(&entry.1)? {
                configured_outputs.push(entry);
            } else {
                configured.push(entry);
            }
        }
        let matches = |catalog: &CatalogManifest| -> Result<bool, DbError> {
            for (ddl, statement, _, _) in &configured_outputs {
                if !catalog_changes::holds_process_stream(catalog, ddl, statement)? {
                    return Ok(false);
                }
            }
            let sealed = catalog_changes::entries_without_process_streams(catalog)?;
            let mut pairs = configured.iter().zip(&sealed);
            Ok(configured.len() == sealed.len()
                && pairs.all(|((ddl, _, name, kind), entry)| {
                    ddl == &entry.ddl && name == &entry.canonical_name && kind == &entry.kind
                }))
        };
        if !matches(manifest)? {
            let store = self.catalog_manifest_store.lock().clone().ok_or_else(|| {
                DbError::Pipeline("cluster catalog manifest store is not configured".into())
            })?;
            let original = store
                .original_topology_catalog(
                    &manifest
                        .reference()
                        .map_err(laminar_core::cluster::control::TopologyError::from)?,
                )
                .await?;
            if !original.as_ref().map_or(Ok(false), matches)? {
                return Err(DbError::Pipeline(format!(
                    "configured cluster catalog must exactly match the complete ordered sealed inventory or its original sealed bootstrap (configured entries: {}, sealed entries: {})",
                    parsed.len(), manifest.entries.len()
                )));
            }
        }
        parsed
            .iter()
            .map(|(_, statement, _, _)| {
                let (name, _, statement_type) = super::catalog_create_identity(statement)?
                    .ok_or_else(|| {
                        DbError::InvalidOperation(
                            "bootstrap assertion requires typed CREATE statements".into(),
                        )
                    })?;
                Ok(crate::handle::ExecuteResult::Ddl(crate::handle::DdlInfo {
                    statement_type: statement_type.to_string(),
                    object_name: name,
                    topology_operation: None,
                    applied: false,
                }))
            })
            .collect()
    }
}
