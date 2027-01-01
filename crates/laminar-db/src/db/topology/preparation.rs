//! Local compilation owns certificate publication; caller-supplied reports are never trusted.

use super::planning::PLANNING_TIMEOUT;
use super::{DbError, DbState, LaminarDB, TopologyAdmissionStatus, TopologyOperationId};
use laminar_core::cluster::control::{TopologyAdmissionPhase, TopologyError};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;

const SHORTEST_CHECK: Duration = Duration::from_secs(5);

/// Why this process has not certified a change.
#[derive(Debug)]
pub(crate) enum PreparationError {
    /// This process cannot make the change: the statements do not apply to the parent here, they
    /// compile to another candidate, or the target of an added sink cannot be used.
    Refused(DbError),
    /// The authority, a recovery, a busy planner or a time limit kept this process from judging the
    /// change.
    Undecided(DbError),
}

impl From<DbError> for PreparationError {
    fn from(error: DbError) -> Self {
        Self::Undecided(error)
    }
}

impl From<TopologyError> for PreparationError {
    fn from(error: TopologyError) -> Self {
        Self::Undecided(error.into())
    }
}

impl From<PreparationError> for DbError {
    fn from(error: PreparationError) -> Self {
        match error {
            PreparationError::Refused(error) | PreparationError::Undecided(error) => error,
        }
    }
}

impl LaminarDB {
    /// Independently compile and durably certify an already admitted operation on this process.
    /// This neither submits a mutation nor closes intake, restores state or authorizes target output.
    /// The exact target and descriptor come from immutable shared authority, never the caller.
    /// A disconnect may leave a successful certificate; query status or retry the same operation.
    ///
    /// # Errors
    /// Requires Running state, live process/assignment authority, a sealed exact parent and a
    /// matching compiled candidate. One existing compiler slot and a 45 second end-to-end deadline
    /// bound read/compile/publication; publication retains the authority's 15 second/16-CAS bounds.
    /// The targets of added sinks have 30 seconds from the start to answer.
    pub async fn prepare_cluster_topology_operation(
        &self,
        operation_id: TopologyOperationId,
    ) -> Result<TopologyAdmissionStatus, DbError> {
        let check_until = Instant::now() + PLANNING_TIMEOUT;
        Ok(self
            .certify_topology_operation(operation_id, check_until)
            .await?)
    }

    /// [`Self::prepare_cluster_topology_operation`], telling a refusal of this process apart from
    /// an attempt that decided nothing. Targets that have not answered by `check_until` count as
    /// unusable, but a check that starts late still gets [`SHORTEST_CHECK`], within the 45 seconds of
    /// the attempt.
    pub(crate) async fn certify_topology_operation(
        &self,
        operation_id: TopologyOperationId,
        check_until: Instant,
    ) -> Result<TopologyAdmissionStatus, PreparationError> {
        tokio::time::timeout(Duration::from_secs(45), async {
            self.ensure_topology_preparation_available()?;
            let controller = self.cluster_controller.lock().clone().ok_or_else(|| TopologyError::Protocol("preparation requires the configured cluster controller".into()))?;
            let before = controller.try_live_local_process_authority_identity().map_err(|_| TopologyError::Fenced)?;
            let authority = controller.checkpoint_authority().map_err(|error| TopologyError::Protocol(error.to_string()))?;
            let (operation, plan, target, descriptor) = authority.topology_preparation_input(operation_id).await?;
            if !matches!(operation.phase, TopologyAdmissionPhase::Planned | TopologyAdmissionPhase::Preparing | TopologyAdmissionPhase::Quiescing | TopologyAdmissionPhase::CutPrepared) {
                return Err(TopologyError::Conflict("aborted topology operation cannot prepare participants".into()).into());
            }
            if plan.assignment.participant_incarnation(before.participant.node_id) != Some(before.participant.boot_incarnation) {
                return Err(TopologyError::Fenced.into());
            }
            let compiled = self
                .compile_cluster_topology_change(plan.expected_parent, &descriptor.statements, Some(&target))
                .await?;
            if compiled.validation != descriptor {
                return Err(PreparationError::Refused(TopologyError::Conflict("this process compiled a divergent candidate; check binary, config, catalog and connector versions".into()).into()));
            }
            tokio::time::timeout_at(check_until.max(Instant::now() + SHORTEST_CHECK), compiled.check_prepared_sinks(self))
                .await
                .unwrap_or_else(|_| Err(TopologyError::Unsupported("the targets of the added sinks did not answer in time".into()).into()))
                .map_err(PreparationError::Refused)?;
            self.ensure_topology_preparation_available()?;
            let status = controller.certify_topology_candidate(operation_id, &operation.plan, before, &compiled.validation).await?;
            self.ensure_topology_preparation_available()?;
            Ok(status)
        }).await.map_err(|_| TopologyError::Contended)?
    }

    pub(super) fn ensure_topology_preparation_available(&self) -> Result<(), DbError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(DbError::Shutdown);
        }
        if !self.is_cluster_runtime()
            || DbState::load(&self.state) != DbState::Running
            || self.cluster_authority_revoked.load(Ordering::Acquire)
            || self.durable_terminal_recovery_fence.load(Ordering::Acquire)
            || self.terminal_pipeline_halt.load(Ordering::Acquire)
            || self.coordinated_recovery_in_progress()
        {
            return Err(TopologyError::Conflict("participant preparation requires a running parent with live process and recovery authority".into()).into());
        }
        self.ensure_catalog_cleanup_unfenced("topology preparation")
    }
}
