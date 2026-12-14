use std::sync::Arc;

use laminar_core::checkpoint::{
    classify_channel_progress, CheckpointAttempt, CheckpointManifest, CheckpointScope,
    CheckpointWatermark, CommittedCheckpointIndex, LeaderProof, PipelineIdentity,
};
use laminar_core::checkpoint_decision::{
    CheckpointArtifactInventory, CheckpointDecisionHead, CheckpointDecisionStore, CheckpointOutcome,
};
#[cfg(feature = "cluster")]
use laminar_core::cluster::control::{
    ClusterAttemptStatus, ClusterCheckpointAuthorityError, ClusterController, HandoffCut,
    LeaderLeaseStore,
};
#[cfg(feature = "cluster")]
use std::collections::BTreeMap;

use super::artifacts::AbortedSinkCleanup;
use super::{checked_successor_epoch, CheckpointCoordinator, CheckpointPhase};
use crate::error::DbError;
use crate::recovery_manager::{ClusterRecoveryTarget, RecoveredState, RecoveryManager};

#[cfg(feature = "cluster")]
pub(super) fn recovery_sink_fence(
    checkpoint_proof: Option<&LeaderProof>,
    continuation_proof: Option<&LeaderProof>,
) -> Result<Option<u64>, DbError> {
    let Some(continuation_proof) = continuation_proof else {
        return Ok(None);
    };
    if !continuation_proof.is_canonical() {
        return Err(DbError::Checkpoint(
            "cluster recovery continuation has a non-canonical leader proof".into(),
        ));
    }
    let checkpoint_proof = checkpoint_proof
        .filter(|proof| proof.is_canonical())
        .ok_or_else(|| {
            DbError::Checkpoint(
                "cluster recovery checkpoint has no canonical publishing leader proof".into(),
            )
        })?;
    if continuation_proof.fencing_token < checkpoint_proof.fencing_token {
        return Err(DbError::Checkpoint(format!(
            "cluster recovery leader fencing token {} regressed below checkpoint token {}",
            continuation_proof.fencing_token, checkpoint_proof.fencing_token
        )));
    }

    // RECOVERY: the immutable checkpoint outcome binds the exact Delta publication batch to the
    // leader term that committed it. A successor is the designated reconciler, but changing the
    // batch token would make an already-published exact cursor look conflicting instead of
    // idempotent after failover.
    Ok(Some(checkpoint_proof.fencing_token))
}

impl CheckpointCoordinator {
    /// Carry the exact historical predecessor into a newly bound target coordinator. This never
    /// relabels its manifest/index, admits an epoch, reconciles effects or restores arbitrary state.
    /// The caller owns the held startup and the already decoded, authority-audited root image.
    #[cfg(feature = "cluster")]
    pub(crate) fn install_topology_root_metadata(
        &mut self,
        input: &laminar_core::cluster::control::TopologyRestoreInput,
        recovered: &RecoveredState,
    ) -> Result<(), DbError> {
        if !input.is_committed()
            || self.phase != CheckpointPhase::Idle
            || !self.prepared.is_empty()
            || self.last_committed_ref.is_some()
            || self.expected_pipeline_identity()? != input.descriptor().target_pipeline
            || self.expected_deployment_id()? != input.descriptor().deployment_id
            || self.assignment_version != input.assignment().assignment_version
            || self.owned_vnodes != input.owned_vnodes()
            || self.store.participant_id() != input.process().participant.node_id
            || &recovered.outcome != input.outcome()
            || &recovered.committed != input.checkpoint()
            || recovered.committed.pipeline_identity != input.descriptor().parent_pipeline
            || recovered.committed.scope != CheckpointScope::Cluster
            || self.cluster_controller.as_ref().is_none_or(|controller| {
                controller.try_live_local_process_authority_identity().ok() != Some(input.process())
            })
        {
            return Err(DbError::Checkpoint("target coordinator requires the exact committed migration-root predecessor and current ownership".into()));
        }
        recovered.validate_topology_assignment(input)?;
        self.install_recovered_metadata(input.outcome(), input.checkpoint(), recovered)?;
        if let Some((_, frontiers)) = self.last_committed_frontiers.as_mut() {
            frontiers.sources.retain(|name, _| {
                input.root().preserved_objects.iter().any(|object| {
                    object.kind == laminar_core::cluster::control::CatalogObjectKind::Source
                        && &object.name == name
                })
            });
        }
        Ok(())
    }

    /// Install an already decoded target cut under the same stopped recovery round. Definitive
    /// committed sink effects retain their original publication fence and complete before a new
    /// target epoch is admitted. Historical parent manifests are never relabelled.
    #[cfg(feature = "cluster")]
    pub(crate) async fn install_topology_recovery_metadata(
        &mut self,
        selection: &laminar_core::cluster::control::TopologyRecoveryInput,
        round: &laminar_core::cluster::control::RecoveryRound,
        recovered: &RecoveredState,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let input = selection.migration();
        let controller = self
            .cluster_controller
            .clone()
            .ok_or_else(|| DbError::Checkpoint("target recovery has no controller".into()))?;
        if &recovered.outcome != selection.outcome()
            || &recovered.committed != selection.checkpoint()
        {
            return Err(laminar_core::cluster::control::TopologyError::Fenced.into());
        }
        if selection.cut() == laminar_core::cluster::control::TopologyRecoveryCut::MigrationRoot {
            return self.install_topology_root_metadata(input, recovered);
        }
        let fresh = controller
            .topology_recovery_input(round, selection.outcome().epoch)
            .await?;
        if !fresh.same_restore_requirements(selection) {
            return Err(laminar_core::cluster::control::TopologyError::Fenced.into());
        }
        if self.phase != CheckpointPhase::Idle
            || !self.prepared.is_empty()
            || self.last_committed_ref.is_some()
            || self.expected_pipeline_identity()? != input.descriptor().target_pipeline
            || self.expected_deployment_id()? != input.descriptor().deployment_id
            || self.assignment_version != input.assignment().assignment_version
            || self.owned_vnodes != input.owned_vnodes()
            || self.store.participant_id() != input.process().participant.node_id
            || recovered.committed.pipeline_identity != input.descriptor().target_pipeline
            || recovered.committed.scope != CheckpointScope::Cluster
        {
            return Err(laminar_core::cluster::control::TopologyError::Fenced.into());
        }
        recovered.validate_topology_assignment(input)?;
        self.continue_recovered_sinks_until(
            selection.outcome(),
            selection.checkpoint(),
            recovered,
            deadline,
        )
        .await?;
        let after = controller
            .topology_recovery_input(round, selection.outcome().epoch)
            .await?;
        if !after.same_restore_requirements(selection) {
            return Err(laminar_core::cluster::control::TopologyError::Fenced.into());
        }
        self.install_recovered_metadata(selection.outcome(), selection.checkpoint(), recovered)
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn set_recovery_graph_payload_limit(&mut self, bytes: usize) {
        debug_assert_ne!(bytes, 0);
        self.recovery_graph_payload_limit = bytes;
    }

    fn recovery_scope(&self) -> CheckpointScope {
        #[cfg(feature = "cluster")]
        if self.cluster_controller.is_some() {
            return CheckpointScope::Cluster;
        }
        CheckpointScope::Local
    }

    fn manifest_watermark(
        manifest: Option<&CheckpointManifest>,
    ) -> Result<CheckpointWatermark, DbError> {
        let Some(manifest) = manifest else {
            return Ok(CheckpointWatermark::Uninitialized);
        };
        classify_channel_progress(&manifest.channel_progress)
            .map_err(|error| DbError::Checkpoint(format!("recovered channel progress: {error}")))
    }

    #[cfg(feature = "cluster")]
    fn recovery_target(
        &self,
        recovery_scope: CheckpointScope,
    ) -> Result<Option<ClusterRecoveryTarget>, DbError> {
        if recovery_scope == CheckpointScope::Cluster {
            let controller = self.cluster_controller.as_ref().ok_or_else(|| {
                DbError::Checkpoint("cluster recovery has no cluster controller".into())
            })?;
            let assignment = controller
                .checkpoint_assignment_fence(self.assignment_version)
                .ok_or_else(|| {
                    DbError::Checkpoint(format!(
                        "cluster recovery has no active assignment fence for version {}",
                        self.assignment_version
                    ))
                })?;
            return Ok(Some(ClusterRecoveryTarget {
                assignment,
                owned_vnodes: self.owned_vnodes.clone(),
                max_graph_payload_bytes: self.recovery_graph_payload_limit,
            }));
        }
        Ok(None)
    }

    #[cfg(feature = "cluster")]
    async fn validate_recovery_target_until(
        &self,
        outcome: &CheckpointOutcome,
        committed: &CommittedCheckpointIndex,
        target: &ClusterRecoveryTarget,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let predecessor = committed.assignment_fence.as_ref().ok_or_else(|| {
            DbError::Checkpoint("cluster recovery checkpoint has no assignment fence".into())
        })?;
        if predecessor == &target.assignment {
            return Ok(());
        }
        if predecessor.assignment_version >= target.assignment.assignment_version
            || predecessor.vnode_count != target.assignment.vnode_count
            || predecessor.partitioning_abi_version != target.assignment.partitioning_abi_version
            || !committed.reassignment_portable
        {
            return Err(DbError::Checkpoint(format!(
                "recovery target assignment {} is not a compatible newer bootstrap target for committed assignment {}",
                target.assignment.assignment_version, predecessor.assignment_version
            )));
        }
        let expected = outcome.committed_checkpoint.as_ref().ok_or_else(|| {
            DbError::Checkpoint(
                "cluster Commit outcome has no committed checkpoint reference".into(),
            )
        })?;
        let controller = self.cluster_controller.as_ref().ok_or_else(|| {
            DbError::Checkpoint("cluster recovery has no cluster controller".into())
        })?;
        let authority = controller.checkpoint_authority().map_err(|error| {
            DbError::Checkpoint(format!("cluster checkpoint authority: {error}"))
        })?;
        let pinned = tokio::time::timeout_at(
            deadline,
            authority.assignment_handoff_cut(&target.assignment),
        )
        .await
        .map_err(|_| DbError::Checkpoint("assignment handoff checkpoint lookup timed out".into()))?
        .map_err(|error| {
            DbError::Checkpoint(format!(
                "assignment handoff checkpoint lookup failed: {error}"
            ))
        })?;
        if pinned.as_ref().and_then(HandoffCut::checkpoint) != Some(expected) {
            return Err(DbError::Checkpoint(
                "recovery checkpoint is not the durable handoff pin for the active assignment"
                    .into(),
            ));
        }
        Ok(())
    }

    async fn load_recovered_state_until(
        &self,
        outcome: &CheckpointOutcome,
        committed: &CommittedCheckpointIndex,
        pipeline_identity: &PipelineIdentity,
        deployment_id: &str,
        recovery_scope: CheckpointScope,
        cluster_target: Option<ClusterRecoveryTarget>,
        deadline: tokio::time::Instant,
    ) -> Result<RecoveredState, DbError> {
        let manager = RecoveryManager::new(
            self.store.as_ref(),
            pipeline_identity,
            deployment_id,
            recovery_scope,
        );
        tokio::time::timeout_at(
            deadline,
            manager.recover_committed_for_target(outcome, committed, cluster_target),
        )
        .await
        .map_err(|_| DbError::Checkpoint("checkpoint recovery timed out".into()))?
    }

    async fn continue_recovered_sinks_until(
        &mut self,
        outcome: &CheckpointOutcome,
        committed: &CommittedCheckpointIndex,
        recovered: &RecoveredState,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        #[cfg(not(feature = "cluster"))]
        let _ = outcome;
        #[cfg(feature = "cluster")]
        let continuation_proof = if committed.scope == CheckpointScope::Cluster {
            self.cluster_controller
                .as_ref()
                .and_then(|controller| controller.capture_leader_proof())
        } else {
            None
        };
        #[cfg(not(feature = "cluster"))]
        let continuation_proof: Option<LeaderProof> = None;
        let continuation_fencing_token = match committed.scope {
            CheckpointScope::Local => Some(1),
            CheckpointScope::Cluster => {
                #[cfg(feature = "cluster")]
                {
                    recovery_sink_fence(outcome.leader_proof.as_ref(), continuation_proof.as_ref())?
                }
                #[cfg(not(feature = "cluster"))]
                {
                    None
                }
            }
        };
        if let Some(fencing_token) = continuation_fencing_token {
            let manifests = recovered.manifests.iter().collect::<Vec<_>>();
            self.commit_external_sinks_until(
                &committed.pipeline_identity,
                CheckpointAttempt::canonical(committed.checkpoint_id),
                &manifests,
                fencing_token,
                committed.predecessor.as_ref(),
                deadline,
            )
            .await?;
            self.schedule_retention(committed.clone(), continuation_proof.as_ref());
        }
        Ok(())
    }

    fn install_recovered_metadata(
        &mut self,
        outcome: &CheckpointOutcome,
        committed: &CommittedCheckpointIndex,
        recovered: &RecoveredState,
    ) -> Result<(), DbError> {
        let reference = outcome.committed_checkpoint.clone().ok_or_else(|| {
            DbError::Checkpoint("Commit outcome has no committed checkpoint reference".into())
        })?;
        let committed_frontiers = super::CommittedFrontiers::of(committed)?;
        let own_manifest = recovered
            .manifests
            .iter()
            .find(|manifest| manifest.participant_id == self.store.participant_id())
            .cloned()
            .map(Arc::new);
        let local_manifest = own_manifest.clone().filter(|_| !recovered.reassigned);
        self.local_watermark = Self::manifest_watermark(local_manifest.as_deref())?;
        self.last_committed_manifest = local_manifest;
        self.view_log_predecessor = own_manifest;
        self.publish_committed_cut(Some(super::committed_reads::CommittedCut::new(
            committed.clone(),
            reference.clone(),
            &recovered.manifests,
        )));
        self.last_committed_ref = Some(reference.clone());
        self.last_committed_frontiers = Some((reference, committed_frontiers.clone()));
        self.prepared.clear();
        self.allocator.advance_epoch_to(checked_successor_epoch(
            committed.epoch,
            "installing recovered checkpoint",
        )?);
        self.failure_requires_recovery = false;
        self.phase = CheckpointPhase::Idle;
        #[cfg(feature = "cluster")]
        if let Some(controller) = self.cluster_controller.as_ref() {
            controller
                .replace_recovered_checkpoint_progress(
                    &committed.channel_progress,
                    &committed_frontiers.sources,
                )
                .map_err(DbError::Checkpoint)?;
        }
        Ok(())
    }

    async fn install_recovered_cut(
        &mut self,
        outcome: CheckpointOutcome,
        committed: CommittedCheckpointIndex,
        deadline: tokio::time::Instant,
    ) -> Result<RecoveredState, DbError> {
        let pipeline_identity = self.expected_pipeline_identity()?;
        let deployment_id = self.expected_deployment_id()?.to_owned();
        let recovery_scope = self.recovery_scope();
        #[cfg(feature = "cluster")]
        let cluster_target = self.recovery_target(recovery_scope)?;
        #[cfg(not(feature = "cluster"))]
        let cluster_target = None;
        #[cfg(feature = "cluster")]
        if let Some(target) = cluster_target.as_ref() {
            self.validate_recovery_target_until(&outcome, &committed, target, deadline)
                .await?;
        }
        let migration = self.continued_topology_migration(&outcome, &committed, recovery_scope)?;
        let reader_identity = migration.as_ref().map_or(&pipeline_identity, |migration| {
            &migration.crossing.parent_pipeline
        });
        let mut recovered = self
            .load_recovered_state_until(
                &outcome,
                &committed,
                reader_identity,
                &deployment_id,
                recovery_scope,
                cluster_target,
                deadline,
            )
            .await?;
        self.continue_recovered_sinks_until(&outcome, &committed, &recovered, deadline)
            .await?;
        self.install_recovered_metadata(&outcome, &committed, &recovered)?;
        if let Some(migration) = &migration {
            recovered.continue_topology_migration(migration);
        }
        Ok(recovered)
    }

    /// The bound local topology migration when the selected cut is its parent cut: this pipeline
    /// is its target and recovers that cut, read under the parent's identity.
    fn continued_topology_migration(
        &self,
        outcome: &CheckpointOutcome,
        committed: &CommittedCheckpointIndex,
        recovery_scope: CheckpointScope,
    ) -> Result<Option<laminar_core::catalog::LocalTopologyMigration>, DbError> {
        let Some(migration) = self.topology_migration.as_ref() else {
            return Ok(None);
        };
        let crossing = &migration.crossing;
        if outcome.committed_checkpoint.as_ref() != Some(&crossing.parent_cut) {
            return Ok(None);
        }
        if recovery_scope != CheckpointScope::Local
            || committed.pipeline_identity != crossing.parent_pipeline
            || committed.deployment_id != crossing.deployment_id
            || self.expected_deployment_id()? != crossing.deployment_id
            || self.expected_pipeline_identity()? != crossing.target_pipeline
        {
            return Err(DbError::Checkpoint(format!(
                "[LDB-6041] the topology migration recorded from checkpoint {} does not match \
                 this pipeline: start the definitions it recorded, or abandon it with \
                 LaminarDB::abandon_topology_migration",
                crossing.parent_cut.checkpoint_id
            )));
        }
        Ok(Some(migration.clone()))
    }
}

#[cfg(feature = "cluster")]
async fn select_cluster_recovery_cut_until(
    controller: &ClusterController,
    deadline: tokio::time::Instant,
) -> Result<Option<(CheckpointOutcome, CommittedCheckpointIndex)>, DbError> {
    let authority = controller
        .checkpoint_authority()
        .map_err(|error| DbError::Checkpoint(format!("cluster checkpoint authority: {error}")))?;
    let Some(selected) =
        tokio::time::timeout_at(deadline, authority.highest_cluster_committed_outcome())
            .await
            .map_err(|_| DbError::Checkpoint("cluster recovery selection timed out".into()))?
            .map_err(|error| DbError::Checkpoint(format!("cluster recovery selection: {error}")))?
    else {
        return Ok(None);
    };
    let (outcome, committed) = tokio::time::timeout_at(
        deadline,
        authority.cluster_outcome_with_committed_checkpoint(selected.epoch),
    )
    .await
    .map_err(|_| DbError::Checkpoint("cluster checkpoint read timed out".into()))?
    .map_err(|error| DbError::Checkpoint(format!("cluster checkpoint read: {error}")))?
    .ok_or_else(|| DbError::Checkpoint("selected cluster checkpoint disappeared".into()))?;
    if outcome != selected {
        return Err(DbError::Checkpoint(
            "cluster recovery selection changed during exact read".into(),
        ));
    }
    let committed = committed.ok_or_else(|| {
        DbError::Checkpoint("selected cluster Commit has no checkpoint index".into())
    })?;
    Ok(Some((outcome, committed)))
}

async fn load_local_recovery_head_until(
    store: &CheckpointDecisionStore,
    deadline: tokio::time::Instant,
) -> Result<Option<CheckpointDecisionHead>, DbError> {
    tokio::time::timeout_at(deadline, store.checkpoint_decision_head())
        .await
        .map_err(|_| DbError::Checkpoint("checkpoint recovery selection timed out".into()))?
        .map_err(|error| DbError::Checkpoint(format!("checkpoint recovery selection: {error}")))
}

impl CheckpointCoordinator {
    async fn settle_local_checkpoint_artifacts_until(
        &mut self,
        head: &CheckpointDecisionHead,
        inventory: &CheckpointArtifactInventory,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        self.validate_checkpoint_artifact_inventory(inventory)?;
        if inventory.assignment_fence.is_some() {
            return Err(DbError::Checkpoint(
                "local recovery found cluster artifact inventory".into(),
            ));
        }
        let exact_abort = head.latest_terminal.as_ref().is_some_and(|outcome| {
            !outcome.is_commit()
                && outcome.epoch == inventory.attempt.epoch
                && outcome.checkpoint_id == inventory.attempt.checkpoint_id
        });
        if !exact_abort {
            if head
                .latest_terminal
                .as_ref()
                .is_some_and(|outcome| outcome.epoch >= inventory.attempt.epoch)
            {
                return Err(DbError::Checkpoint(format!(
                    "checkpoint {} has incompatible terminal authority while artifacts remain",
                    inventory.attempt.checkpoint_id
                )));
            }
            self.record_outcome_until(
                inventory.attempt,
                laminar_core::checkpoint_decision::CheckpointVerdict::Abort,
                None,
                None,
                None,
                deadline,
            )
            .await?;
        }
        self.cleanup_local_checkpoint_artifacts_until(
            inventory.attempt,
            AbortedSinkCleanup::Recover { fencing_token: 1 },
            deadline,
        )
        .await
    }

    /// The local decision head with any attempt left open aborted and its artifacts cleaned.
    async fn settled_local_head_until(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<(Arc<CheckpointDecisionStore>, Option<CheckpointDecisionHead>), DbError> {
        let store = Arc::clone(self.decision_store.as_ref().ok_or_else(|| {
            DbError::Checkpoint("checkpoint recovery requires a decision store".into())
        })?);
        let mut head = load_local_recovery_head_until(store.as_ref(), deadline).await?;
        if let Some(current) = head.as_ref() {
            if let Some(inventory) = current.active_artifacts.clone() {
                self.settle_local_checkpoint_artifacts_until(current, &inventory, deadline)
                    .await?;
                head = load_local_recovery_head_until(store.as_ref(), deadline).await?;
            }
        }
        Ok((store, head))
    }

    /// Settle the sink epoch a local topology migration's stop leaves open, with this pipeline's
    /// own sinks, so the migration records over a settled checkpoint. Sinks that failed to
    /// publish a committed checkpoint must recover first: one the migration removes would never
    /// publish it.
    pub(crate) async fn settle_sink_epoch_for_topology_migration(&mut self) -> Result<(), DbError> {
        if !self.has_checkpoint_committable_sinks() {
            return Ok(());
        }
        if self.failure_requires_recovery {
            return Err(DbError::Checkpoint(
                "the exactly-once sinks have not published the latest checkpoint: migrate again \
                 once the restarted pipeline has published it"
                    .into(),
            ));
        }
        let deadline = tokio::time::Instant::now() + self.config.cleanup_timeout;
        self.settled_local_head_until(deadline).await.map(drop)
    }

    async fn recover_local_until(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<RecoveredState>, DbError> {
        let (store, head) = self.settled_local_head_until(deadline).await?;
        let Some(outcome) = head.and_then(|head| head.latest_commit) else {
            return Ok(None);
        };
        let reference = outcome.committed_checkpoint.as_ref().ok_or_else(|| {
            DbError::Checkpoint("selected Commit has no checkpoint index reference".into())
        })?;
        let committed =
            tokio::time::timeout_at(deadline, store.load_committed_checkpoint(reference))
                .await
                .map_err(|_| DbError::Checkpoint("committed checkpoint read timed out".into()))?
                .map_err(|error| {
                    DbError::Checkpoint(format!("committed checkpoint read: {error}"))
                })?;
        self.install_recovered_cut(outcome, committed, deadline)
            .await
            .map(Some)
    }

    /// Source positions and assignment of the authoritative committed cluster cut, without
    /// loading manifests or state. `None` when no cut has committed.
    ///
    /// # Errors
    /// Rejects unreadable authority or a cut bound to another pipeline or deployment.
    #[cfg(feature = "cluster")]
    pub(crate) async fn committed_source_cut(
        &self,
    ) -> Result<Option<CommittedCheckpointIndex>, DbError> {
        let controller = self.cluster_controller.as_ref().ok_or_else(|| {
            DbError::Checkpoint("committed source cut requires cluster checkpoint authority".into())
        })?;
        let deadline = tokio::time::Instant::now() + self.config.checkpoint_timeout;
        let Some((_, committed)) =
            select_cluster_recovery_cut_until(controller.as_ref(), deadline).await?
        else {
            return Ok(None);
        };
        if committed.pipeline_identity != self.expected_pipeline_identity()?
            || committed.deployment_id != self.expected_deployment_id()?
            || committed.assignment_fence.is_none()
        {
            return Err(DbError::Checkpoint(
                "committed source cut belongs to another pipeline, deployment or scope".into(),
            ));
        }
        Ok(Some(committed))
    }

    pub async fn recover(&mut self) -> Result<Option<RecoveredState>, DbError> {
        if self.phase != CheckpointPhase::Idle {
            return Err(DbError::Checkpoint(
                "cannot recover while a checkpoint is in progress".into(),
            ));
        }
        let deadline = tokio::time::Instant::now() + self.config.checkpoint_timeout;

        #[cfg(feature = "cluster")]
        if let Some(controller) = self.cluster_controller.as_ref() {
            let Some((outcome, committed)) =
                select_cluster_recovery_cut_until(controller.as_ref(), deadline).await?
            else {
                return Ok(None);
            };
            return self
                .install_recovered_cut(outcome, committed, deadline)
                .await
                .map(Some);
        }

        self.recover_local_until(deadline).await
    }

    #[cfg(feature = "cluster")]
    async fn recover_genesis_until(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<RecoveredState>, DbError> {
        let controller = self.cluster_controller.as_ref().ok_or_else(|| {
            DbError::Checkpoint(
                "epoch-targeted recovery requires cluster checkpoint authority".into(),
            )
        })?;
        let authority = controller.checkpoint_authority().map_err(|error| {
            DbError::Checkpoint(format!("cluster checkpoint authority: {error}"))
        })?;
        self.refuse_genesis_over_leftover_artifacts(controller, &authority, deadline)
            .await?;
        if let Some(reference) = self
            .authoritative_committed_predecessor_until(CheckpointScope::Cluster, deadline)
            .await?
        {
            return Err(DbError::Checkpoint(format!(
                "genesis recovery cannot replace authoritative committed checkpoint {}",
                reference.checkpoint_id
            )));
        }
        self.prepared.clear();
        self.last_committed_manifest = None;
        self.view_log_predecessor = None;
        self.publish_committed_cut(None);
        self.last_committed_ref = None;
        self.last_committed_frontiers = None;
        self.local_watermark = CheckpointWatermark::Uninitialized;
        self.failure_requires_recovery = false;
        self.phase = CheckpointPhase::Idle;
        controller
            .replace_recovered_checkpoint_progress(&[], &BTreeMap::new())
            .map_err(DbError::Checkpoint)?;
        Ok(None)
    }

    /// The recovery leader settles every earlier attempt before it publishes Start. An attempt
    /// still pending under the target assignment is therefore the sink epoch the leader opened
    /// after its own restart, which cannot commit without this participant.
    #[cfg(feature = "cluster")]
    async fn refuse_genesis_over_leftover_artifacts(
        &self,
        controller: &ClusterController,
        authority: &LeaderLeaseStore,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let is_leftover = async {
            let Some((inventory, leader_proof)) =
                authority.cluster_checkpoint_artifact_admission().await?
            else {
                return Ok(false);
            };
            let Some(target) = controller
                .checkpoint_assignment_fence(self.assignment_version)
                .filter(|target| inventory.assignment_fence.as_ref() == Some(target))
            else {
                return Ok(true);
            };
            let status = authority
                .cluster_attempt_status(inventory.attempt, &target, &leader_proof)
                .await?;
            Ok::<_, ClusterCheckpointAuthorityError>(status != ClusterAttemptStatus::Pending)
        };
        let is_leftover = tokio::time::timeout_at(deadline, is_leftover)
            .await
            .map_err(|_| DbError::Checkpoint("genesis recovery artifact audit timed out".into()))?
            .map_err(|error| {
                DbError::Checkpoint(format!("genesis recovery artifact audit failed: {error}"))
            })?;
        if is_leftover {
            return Err(DbError::Checkpoint(
                "genesis recovery cannot install while checkpoint artifacts remain".into(),
            ));
        }
        Ok(())
    }

    #[cfg(feature = "cluster")]
    async fn recover_cluster_epoch_until(
        &mut self,
        epoch: u64,
        deadline: tokio::time::Instant,
    ) -> Result<Option<RecoveredState>, DbError> {
        let authoritative = self
            .authoritative_committed_predecessor_until(CheckpointScope::Cluster, deadline)
            .await?;
        let authoritative = authoritative.ok_or_else(|| {
            DbError::Checkpoint(format!(
                "cluster epoch {epoch} cannot be recovered because no authoritative Commit exists"
            ))
        })?;
        if authoritative.epoch != epoch || authoritative.checkpoint_id != epoch {
            return Err(DbError::Checkpoint(format!(
                "cluster epoch {epoch} is not the authoritative committed recovery head {}",
                authoritative.checkpoint_id
            )));
        }
        if let Some(controller) = self.cluster_controller.as_ref() {
            let authority = controller.checkpoint_authority().map_err(|error| {
                DbError::Checkpoint(format!("cluster checkpoint authority: {error}"))
            })?;
            let (outcome, committed) = tokio::time::timeout_at(
                deadline,
                authority.cluster_outcome_with_committed_checkpoint(epoch),
            )
            .await
            .map_err(|_| DbError::Checkpoint("cluster checkpoint read timed out".into()))?
            .map_err(|error| DbError::Checkpoint(format!("cluster checkpoint read: {error}")))?
            .ok_or_else(|| DbError::Checkpoint(format!("cluster epoch {epoch} has no outcome")))?;
            let committed = committed.ok_or_else(|| {
                DbError::Checkpoint(format!("cluster epoch {epoch} is not committed"))
            })?;
            if outcome.committed_checkpoint.as_ref() != Some(&authoritative) {
                return Err(DbError::Checkpoint(
                    "cluster recovery outcome does not match the authoritative committed head"
                        .into(),
                ));
            }
            return self
                .install_recovered_cut(outcome, committed, deadline)
                .await
                .map(Some);
        }

        Err(DbError::Checkpoint(
            "epoch-targeted recovery requires cluster checkpoint authority".into(),
        ))
    }

    #[cfg(feature = "cluster")]
    pub async fn recover_to_epoch(
        &mut self,
        epoch: u64,
    ) -> Result<Option<RecoveredState>, DbError> {
        if self.phase != CheckpointPhase::Idle {
            return Err(DbError::Checkpoint(
                "cannot recover while a checkpoint is in progress".into(),
            ));
        }
        let deadline = tokio::time::Instant::now() + self.config.checkpoint_timeout;
        if epoch == 0 {
            self.recover_genesis_until(deadline).await
        } else {
            self.recover_cluster_epoch_until(epoch, deadline).await
        }
    }
}
