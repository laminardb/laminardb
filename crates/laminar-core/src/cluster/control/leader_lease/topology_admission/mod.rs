//! Pre-cut admission and assignment publication share the existing authority CAS.

mod catalog_history;
mod validation;

use super::*;
use crate::checkpoint::CheckpointAttempt;
use crate::cluster::control::topology::{
    TopologyAbortReason, TopologyAdmissionPhase, TopologyAdmissionPlan, TopologyAdmissionStatus,
    TopologyError, TopologyOperationId, TopologyPlanRef, MAX_TOPOLOGY_OPERATIONS,
    MAX_TOPOLOGY_PLAN_BYTES,
};

pub(super) const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
pub(super) const MAX_ADMISSION_ATTEMPTS: usize = 16;
const PLAN_PREFIX: &str = "control/topology-plans/v1/";

fn plan_path(reference: &TopologyPlanRef) -> OsPath {
    OsPath::from(format!("{PLAN_PREFIX}{}.json", reference.sha256))
}

fn encode_plan(plan: &TopologyAdmissionPlan) -> Result<(Vec<u8>, TopologyPlanRef), TopologyError> {
    plan.validate()?;
    let bytes =
        serde_json::to_vec(plan).map_err(|error| TopologyError::Invalid(error.to_string()))?;
    if bytes.len() > MAX_TOPOLOGY_PLAN_BYTES {
        return Err(TopologyError::Invalid(
            "topology plan exceeds 32 KiB".into(),
        ));
    }
    let reference = TopologyPlanRef {
        sha256: format!("{:x}", Sha256::digest(&bytes)),
        encoded_len: bytes.len() as u64,
    };
    reference.validate()?;
    Ok((bytes, reference))
}

impl LeaderAuthorityRecord {
    fn pending_topology_handoff_is_exact(&self) -> bool {
        if self
            .topology_operations
            .iter()
            .any(TopologyAdmissionStatus::is_preparing)
        {
            return false;
        }
        let (Some(pin), Some(operation)) = (
            &self.assignment_handoff_pin,
            self.committed_topology_operation(),
        ) else {
            return false;
        };
        let Some(cut) = operation.cut.as_ref() else {
            return false;
        };
        let (Some(commit), Some(assignment)) = (&cut.committed, &cut.inventory.assignment_fence)
        else {
            return false;
        };
        operation.has_target_commit()
            && operation.phase != TopologyAdmissionPhase::Active
            && pin.checkpoint.checkpoint() == Some(&commit.checkpoint)
            && pin.target.assignment_version >= assignment.assignment_version
            && pin.target.assignment_digest == assignment.assignment_digest
            && pin.target.vnode_count == assignment.vnode_count
            && pin.target.partitioning_abi_version == assignment.partitioning_abi_version
            && pin
                .target
                .participants
                .iter()
                .map(|participant| participant.node_id)
                .eq(assignment
                    .participants
                    .iter()
                    .map(|participant| participant.node_id))
    }

    pub(super) fn abort_topology_preparation(&mut self, reason: TopologyAbortReason) {
        for operation in &mut self.topology_operations {
            if operation.is_preparing() {
                operation.phase = TopologyAdmissionPhase::Aborted { reason };
                operation.status_sequence = self.lease.seq;
            }
        }
    }

    pub(super) fn reject_topology_preparation(
        &self,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        if let Some(operation) = self
            .topology_operations
            .iter()
            .find(|operation| operation.blocks_admission())
        {
            return Err(DecisionError::Conflict(format!(
                "topology operation {} reserves checkpoint and assignment admission",
                operation.operation_id.get()
            ))
            .into());
        }
        Ok(())
    }

    pub(super) fn reject_uncommitted_topology_preparation(
        &self,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        if let Some(operation) = self
            .topology_operations
            .iter()
            .find(|operation| operation.is_preparing())
        {
            return Err(DecisionError::Conflict(format!(
                "uncommitted topology operation {} reserves assignment recovery admission",
                operation.operation_id.get()
            ))
            .into());
        }
        Ok(())
    }

    pub(super) fn validate_reserved_assignment_decision(
        &self,
        decision: &AuthorityAssignmentDecision,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        let Some(reservation) = &self.assignment_drain_reservation else {
            return Ok(());
        };
        if decision.predecessor() != &reservation.transition.predecessor
            || decision.target_version() != reservation.proposal.version
            || matches!(decision, AuthorityAssignmentDecision::Drain(drain) if drain.transition != reservation.transition)
        {
            return Err(DecisionError::Conflict(
                "assignment decision does not settle the exact reserved drain".into(),
            )
            .into());
        }
        Ok(())
    }

    pub(super) fn validate_topology_admission_successor(
        &self,
        next: &Self,
    ) -> Result<(), LeaseError> {
        if next.version < self.version
            || next.topology_operations.len() < self.topology_operations.len()
        {
            return Err(LeaseError::Invalid(
                "authority cannot downgrade or forget topology requests".into(),
            ));
        }
        for (prior, after) in self
            .topology_operations
            .iter()
            .zip(&next.topology_operations)
        {
            prior
                .validate_successor(after, next.lease.seq)
                .map_err(|error| LeaseError::Invalid(error.to_string()))?;
            if after.activation != prior.activation
                && after
                    .activation
                    .as_ref()
                    .is_none_or(|round| !next.lease.matches_proof(&round.leader))
            {
                return Err(LeaseError::Invalid(
                    "installation/Release append requires its exact current leader".into(),
                ));
            }
            if let Some(cut) = &after.cut {
                let prior_commit = prior.cut.as_ref().and_then(|cut| cut.committed.as_ref());
                if prior_commit.is_none() {
                    if let Some(commit) = &cut.committed {
                        if commit.authority_sequence != next.lease.seq
                            || next.checkpoint_outcome.as_ref().is_none_or(|outcome| {
                                !outcome.is_commit()
                                    || outcome.committed_checkpoint.as_ref()
                                        != Some(&commit.checkpoint)
                                    || outcome.assignment_fence != cut.inventory.assignment_fence
                                    || outcome.deployment_id != cut.inventory.deployment_id
                                    || outcome.leader_proof.as_ref() != Some(&after.admitted_by)
                            })
                        {
                            return Err(LeaseError::Invalid(
                                "new topology cut Commit must bind its terminal authority append"
                                    .into(),
                            ));
                        }
                    }
                }
            }
        }
        for added in next
            .topology_operations
            .iter()
            .skip(self.topology_operations.len())
        {
            if !added.is_planned()
                || added.admitted_sequence != next.lease.seq
                || !next.lease.matches_proof(&added.admitted_by)
            {
                return Err(LeaseError::Invalid(
                    "new topology request must bind its exact admission append".into(),
                ));
            }
        }
        if let Some(reservation) = &self.assignment_drain_reservation {
            if next.assignment_drain_reservation.as_ref() != Some(reservation) {
                let decision = next.assignment_decision.as_ref().ok_or_else(|| {
                    LeaseError::Invalid(
                        "reserved assignment can be cleared only by its definitive decision".into(),
                    )
                })?;
                self.validate_reserved_assignment_decision(decision)
                    .map_err(|e| LeaseError::Invalid(e.to_string()))?;
                if next.assignment_drain_reservation.is_some() {
                    return Err(LeaseError::Invalid(
                        "cannot replace an unresolved assignment reservation".into(),
                    ));
                }
            }
        } else if let Some(reservation) = &next.assignment_drain_reservation {
            if reservation.authority_sequence != next.lease.seq
                || !next.lease.matches_proof(&reservation.transition.leader)
            {
                return Err(LeaseError::Invalid(
                    "new assignment reservation must bind its admission append".into(),
                ));
            }
        }
        Ok(())
    }
}

impl LeaderLeaseStore {
    pub(super) async fn read_admission_blob(
        &self,
        path: &OsPath,
        expected_len: u64,
    ) -> Result<Bytes, LeaseError> {
        let result = self.store.get(path).await.map_err(|e| match e {
            object_store::Error::NotFound { .. } => {
                LeaseError::Invalid(format!("admission artifact '{path}' is missing"))
            }
            e => LeaseError::Io(e.to_string()),
        })?;
        if result.meta.size != expected_len {
            return Err(LeaseError::Invalid(format!(
                "admission artifact '{path}' has the wrong length"
            )));
        }
        let bytes = result
            .bytes()
            .await
            .map_err(|e| LeaseError::Io(e.to_string()))?;
        if bytes.len() as u64 != expected_len {
            return Err(LeaseError::Invalid(
                "admission artifact length changed while reading".into(),
            ));
        }
        Ok(bytes)
    }

    pub(super) async fn stage_admission_blob(
        &self,
        path: &OsPath,
        bytes: &[u8],
    ) -> Result<(), LeaseError> {
        let put_error = self
            .store
            .put_opts(
                path,
                PutPayload::from(Bytes::copy_from_slice(bytes)),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
            .err();
        let stored = self
            .read_admission_blob(path, bytes.len() as u64)
            .await
            .map_err(|e| match put_error {
                Some(put) => LeaseError::Io(format!(
                    "admission write failed ({put}); read-back failed ({e})"
                )),
                None => e,
            })?;
        if stored.as_ref() != bytes {
            return Err(LeaseError::Invalid(
                "immutable admission artifact differs from its payload".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn load_topology_plan(
        &self,
        reference: &TopologyPlanRef,
    ) -> Result<TopologyAdmissionPlan, TopologyError> {
        reference.validate()?;
        let bytes = self
            .read_admission_blob(&plan_path(reference), reference.encoded_len)
            .await?;
        let plan: TopologyAdmissionPlan =
            serde_json::from_slice(&bytes).map_err(|e| TopologyError::Invalid(e.to_string()))?;
        let (canonical, actual) = encode_plan(&plan)?;
        if actual != *reference || canonical.as_slice() != bytes.as_ref() {
            return Err(TopologyError::Invalid(
                "topology plan does not match its immutable reference".into(),
            ));
        }
        Ok(plan)
    }

    /// Read the latest request identity and its durable progress sequence for an idle worker.
    ///
    /// This bounded head observation is only a polling hint. It does not audit referenced blobs
    /// or authorize any phase, actor, output or gate change. Workers must read the definitive
    /// status and use the existing fenced phase methods before doing work.
    ///
    /// # Errors
    /// Rejects malformed authority or a read exceeding 15 seconds.
    pub async fn latest_topology_operation_hint(
        &self,
    ) -> Result<Option<(TopologyOperationId, u64)>, TopologyError> {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            Ok(self.load_record().await?.and_then(|head| {
                head.topology_operations
                    .last()
                    .map(|operation| (operation.operation_id, operation.status_sequence))
            }))
        })
        .await
        .map_err(|_| TopologyError::ReadTimedOut)?
    }

    /// Read the definitive, payload-bound request status without allocating identities.
    ///
    /// # Errors
    /// Rejects missing/corrupt referenced evidence or a read that exceeds 15 seconds.
    pub async fn topology_operation_status(
        &self,
        operation_id: TopologyOperationId,
    ) -> Result<Option<TopologyAdmissionStatus>, TopologyError> {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            let Some(head) = self.load_record().await? else {
                return Ok(None);
            };
            let Some(operation) = head
                .topology_operations
                .iter()
                .find(|entry| entry.operation_id == operation_id)
            else {
                return Ok(None);
            };
            self.audit_topology_operation(operation).await?;
            Ok(Some(operation.clone()))
        })
        .await
        .map_err(|_| TopologyError::ReadTimedOut)?
    }

    /// Reserve a candidate under current authority. This does not commit or start the graph.
    ///
    /// The supplied assignment store must be the configured, namespace-verified store used by
    /// the cluster controller. Its normal drain writers must use `publish_assignment_drain`.
    /// Call only after coordinated binary upgrade; cached old actors are not revoked by format 14.
    /// Cancellation/lost responses require retry with exactly the same plan and request identity.
    ///
    /// # Errors
    /// Rejects changed parents, id reuse with different payload, concurrent operations, unresolved
    /// checkpoint/recovery/assignment authority, malformed evidence, or bounded contention.
    pub async fn admit_topology_plan(
        &self,
        proof: &LeaderProof,
        assignments: &AssignmentSnapshotStore,
        plan: &TopologyAdmissionPlan,
        target: &CatalogManifest,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        self.admit_topology_plan_with_sink_epoch(proof, assignments, plan, target, None)
            .await
    }

    /// [`Self::admit_topology_plan`] for a leader with checkpoint-committable sinks, which always
    /// holds the next sink epoch's reservation. `sink_epoch` names that reservation, which no
    /// checkpoint may have consumed; the operation's cut later binds it.
    ///
    /// # Errors
    /// As [`Self::admit_topology_plan`], and rejects a `sink_epoch` that is not this leader's
    /// unsettled reservation on the admitted assignment.
    pub async fn admit_topology_plan_with_sink_epoch(
        &self,
        proof: &LeaderProof,
        assignments: &AssignmentSnapshotStore,
        plan: &TopologyAdmissionPlan,
        target: &CatalogManifest,
        sink_epoch: Option<CheckpointAttempt>,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        tokio::time::timeout(
            CONTROL_TIMEOUT,
            self.admit_topology_plan_inner(proof, assignments, plan, target, sink_epoch),
        )
        .await
        .map_err(|_| TopologyError::Contended)?
    }

    async fn admit_topology_plan_inner(
        &self,
        proof: &LeaderProof,
        assignments: &AssignmentSnapshotStore,
        plan: &TopologyAdmissionPlan,
        target: &CatalogManifest,
        sink_epoch: Option<CheckpointAttempt>,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        let (encoded, reference) = encode_plan(plan)?;
        let (target_bytes, target_ref) = target.encode_and_reference()?;
        if target_ref != plan.target_manifest {
            return Err(TopologyError::Invalid(
                "proposal does not bind its target inventory".into(),
            ));
        }
        if !proof.is_canonical() {
            return Err(TopologyError::Fenced);
        }
        for _ in 0..MAX_ADMISSION_ATTEMPTS {
            let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
            if !current.lease.matches_proof(proof) {
                return Err(TopologyError::Fenced);
            }
            if let Some(existing) = current
                .topology_operations
                .iter()
                .find(|entry| entry.operation_id == plan.operation_id)
            {
                if existing.plan != reference {
                    return Err(TopologyError::Conflict(
                        "operation identity was already bound to another payload".into(),
                    ));
                }
                self.audit_topology_operation(existing).await?;
                return Ok(existing.clone());
            }
            if plan.assignment.participant_incarnation(proof.owner.node_id)
                != Some(proof.owner.boot_id)
            {
                return Err(TopologyError::Fenced);
            }
            let baseline = current.topology_baseline.as_ref().ok_or_else(|| {
                TopologyError::Protocol(
                    "the cluster catalog must be sealed before migration admission".into(),
                )
            })?;
            if baseline.operation_id == plan.operation_id {
                return Err(TopologyError::Conflict(
                    "operation identity was already used for the topology baseline".into(),
                ));
            }
            if current.committed_topology_identity()
                != Some((plan.expected_parent, &plan.parent_manifest))
            {
                return Err(TopologyError::Conflict(
                    "expected topology parent does not match committed authority".into(),
                ));
            }
            self.audit_topology_baseline(baseline).await?;
            self.require_topology_deployment(&baseline.deployment_id)
                .await?;
            if current.topology_operations.len() >= MAX_TOPOLOGY_OPERATIONS {
                return Err(TopologyError::Conflict("topology journal is full; retention is required before admitting further requests".into()));
            }
            if current
                .topology_operations
                .iter()
                .any(TopologyAdmissionStatus::blocks_admission)
                || current.assignment_drain_reservation.is_some()
                || current.assignment_handoff_pin.is_some()
                || current.recovery_fault_slots.iter().any(|slot| {
                    slot.active || slot.disposition == RecoveryFaultDisposition::Terminal
                })
            {
                return Err(TopologyError::Conflict(
                    "recovery, assignment or another topology operation is unresolved".into(),
                ));
            }
            // A periodic checkpoint or its serialized cleanup can finish without changing the
            // expected parent. Keep its reservation authoritative; the public caller can retry
            // this same immutable plan within its original deadline.
            current.require_admission_beside_artifacts(proof, &plan.assignment, sink_epoch)?;
            let assignment = assignments
                .load()
                .await
                .map_err(topology_assignment_error)?
                .ok_or_else(|| {
                    TopologyError::Conflict("assignment inventory is uninitialized".into())
                })?;
            if assignment.draining
                || assignment
                    .assignment_fence()
                    .map_err(|e| TopologyError::Invalid(e.to_string()))?
                    != plan.assignment
            {
                return Err(TopologyError::Conflict(
                    "required assignment/boot roster changed".into(),
                ));
            }
            self.reject_consumed_checkpoint_assignment(&current, &plan.assignment)
                .await
                .map_err(topology_checkpoint_error)?;
            let parent = self.load_catalog_manifest(&plan.parent_manifest).await?;
            self.validate_topology_inventory_proposal(&current, plan, &parent, target)
                .await?;
            self.ensure_catalog_manifest_blob(&target_bytes, &target_ref)
                .await?;
            self.stage_admission_blob(&plan_path(&reference), &encoded)
                .await?;
            let appended = self
                .append_audited_transition(&current, |next, sequence| {
                    next.version = next.version.max(
                        if plan.protocol_version
                            == super::super::topology::TOPOLOGY_SUBMISSION_PROTOCOL_VERSION
                        {
                            TOPOLOGY_SUBMISSION_RECORD_VERSION
                        } else if plan.compatibility.is_some() {
                            TOPOLOGY_PREPARATION_RECORD_VERSION
                        } else {
                            TOPOLOGY_ADMISSION_RECORD_VERSION
                        },
                    );
                    next.topology_operations.push(TopologyAdmissionStatus {
                        operation_id: plan.operation_id,
                        plan: reference.clone(),
                        admitted_by: proof.clone(),
                        admitted_sequence: sequence,
                        status_sequence: sequence,
                        phase: TopologyAdmissionPhase::Planned,
                        cut: None,
                        migration_root: None,
                        target_preparations: Vec::new(),
                        commit: None,
                        activation: None,
                        preparation: plan.compatibility.clone().map(|compatibility| {
                            crate::cluster::control::topology::TopologyPreparation {
                                compatibility,
                                certificates: Vec::new(),
                                complete_sequence: None,
                            }
                        }),
                    });
                    Ok::<_, TopologyError>(())
                })
                .await?;
            if let Some(admitted) = appended.and_then(|mut next| next.topology_operations.pop()) {
                return Ok(admitted);
            }
        }
        Err(TopologyError::Contended)
    }

    pub(super) async fn validate_topology_inventory_proposal(
        &self,
        current: &LeaderAuthorityRecord,
        plan: &TopologyAdmissionPlan,
        parent: &CatalogManifest,
        target: &CatalogManifest,
    ) -> Result<(), TopologyError> {
        if let Some(reference) = &plan.compatibility {
            let descriptor = self.load_topology_compatibility(reference).await?;
            descriptor.validate_catalogs(parent, target)?;
            let baseline = current
                .topology_baseline
                .as_ref()
                .ok_or(TopologyError::Fenced)?;
            if descriptor.parent_version != plan.expected_parent
                || descriptor.deployment_id != baseline.deployment_id
            {
                return Err(TopologyError::Conflict(
                    "descriptor parent/deployment differs from admission authority".into(),
                ));
            }
        } else if target.entries.len() <= parent.entries.len()
            || !target.entries.starts_with(&parent.entries)
        {
            return Err(TopologyError::Invalid(
                "removal requires an explicit certified compatibility mapping".into(),
            ));
        }
        self.validate_recreated_catalog_names(plan, parent, target, &current.topology_operations)
            .await?;
        Ok(())
    }

    /// Durably abort an exact pre-cut request under current authority. No graph rollback occurs.
    ///
    /// # Errors
    /// Rejects a stale proof, unknown request, different payload, or bounded contention.
    pub async fn abort_topology_plan(
        &self,
        proof: &LeaderProof,
        operation_id: TopologyOperationId,
        expected_plan: &TopologyPlanRef,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            expected_plan.validate()?;
            for _ in 0..MAX_ADMISSION_ATTEMPTS {
                let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
                if !current.lease.matches_proof(proof) {
                    return Err(TopologyError::Fenced);
                }
                let index = current
                    .topology_operations
                    .iter()
                    .position(|entry| entry.operation_id == operation_id)
                    .ok_or_else(|| TopologyError::Conflict("unknown topology operation".into()))?;
                let operation = &current.topology_operations[index];
                if operation.plan != *expected_plan {
                    return Err(TopologyError::Conflict("operation payload differs".into()));
                }
                self.audit_topology_operation(operation).await?;
                if operation.has_target_commit() {
                    return Err(TopologyError::Conflict("committed topology requires target recovery and cannot abort".into()));
                }
                if !operation.is_preparing() {
                    return Ok(operation.clone());
                }
                if operation.phase == TopologyAdmissionPhase::Quiescing {
                    return Err(TopologyError::Conflict("cut sink settlement is unresolved; coordinated recovery must reconcile it before resuming the parent".into()));
                }
                let appended = self
                    .append_topology_transition(&current, index, |next, _| {
                        next.abort_topology_preparation(TopologyAbortReason::Requested);
                        Ok(())
                    })
                    .await?;
                if let Some(operation) = appended {
                    return Ok(operation);
                }
            }
            Err(TopologyError::Contended)
        })
        .await
        .map_err(|_| TopologyError::Contended)?
    }
}

pub(super) fn topology_checkpoint_error(error: ClusterCheckpointAuthorityError) -> TopologyError {
    match error {
        ClusterCheckpointAuthorityError::Authority(error) => TopologyError::Authority(error),
        ClusterCheckpointAuthorityError::Decision(DecisionError::Io(reason)) => {
            TopologyError::Authority(LeaseError::Io(reason))
        }
        ClusterCheckpointAuthorityError::Fenced => TopologyError::Fenced,
        error => TopologyError::Conflict(error.to_string()),
    }
}

pub(super) fn topology_assignment_error(error: SnapshotError) -> TopologyError {
    match error {
        SnapshotError::Io(reason) => TopologyError::Authority(LeaseError::Io(reason)),
        error => TopologyError::Invalid(error.to_string()),
    }
}

impl LeaderLeaseStore {
    pub(super) async fn validate_assignment_topology_settlement(
        &self,
        current: &LeaderAuthorityRecord,
        decision: &AuthorityAssignmentDecision,
        assignments: Option<&AssignmentSnapshotStore>,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        match decision {
            AuthorityAssignmentDecision::Recovery(_) => {
                current.reject_uncommitted_topology_preparation()?;
            }
            AuthorityAssignmentDecision::Drain(_) => current.reject_topology_preparation()?,
        }
        let target = match decision {
            AuthorityAssignmentDecision::Recovery(recovery) => &recovery.target,
            AuthorityAssignmentDecision::Drain(drain) => match drain.verdict {
                AssignmentDrainVerdict::Commit => &drain.transition.target,
                AssignmentDrainVerdict::Abort => &drain.transition.predecessor,
            },
        };
        self.validate_topology_assignment_proposal_from(current, target)
            .await?;
        current.validate_reserved_assignment_decision(decision)?;
        if let (Some(reservation), AuthorityAssignmentDecision::Drain(_)) =
            (&current.assignment_drain_reservation, decision)
        {
            let assignments = assignments.ok_or_else(|| {
                LeaseError::Invalid(
                    "reserved drain settlement requires its configured assignment store".into(),
                )
            })?;
            self.materialize_drain_reservation(reservation, assignments)
                .await?;
        }
        Ok(())
    }

    /// Settle the predecessor's checkpoint before a drain decision overtakes it. A rollback aborts
    /// one that its admitting leader can no longer commit, or must not since recovery is requested.
    /// It leaves the artifacts admitted: the recovery round that deletes them may need the
    /// rolled-back assignment to start.
    ///
    /// Returns whether the authority head moved past `current`.
    pub(super) async fn settle_checkpoint_before_drain(
        &self,
        current: &LeaderAuthorityRecord,
        decision: &AuthorityAssignmentDecision,
    ) -> Result<bool, ClusterCheckpointAuthorityError> {
        let Some(checkpoint) = current.checkpoint_under_drain_rollback(decision) else {
            return current
                .reject_assignment_checkpoint_overtake(decision)
                .map(|()| false);
        };
        let settled = current.outcome_head.is_some_and(|head| {
            CheckpointAttempt::new(head.epoch, head.checkpoint_id) == checkpoint.attempt
        });
        if settled {
            return Ok(false);
        }
        let proof = decision.leader_proof();
        let recovery_requested = current.recovery_fault_slots.iter().any(|slot| slot.active);
        if current.active_checkpoint_artifact_leader_proof.as_ref() == Some(proof)
            && !recovery_requested
        {
            return current
                .reject_assignment_checkpoint_overtake(decision)
                .map(|()| false);
        }
        let recorded = Box::pin(self.record_cluster_outcome(
            proof,
            checkpoint.attempt.epoch,
            checkpoint.attempt.checkpoint_id,
            decision.predecessor().clone(),
            CheckpointVerdict::Abort,
            None,
        ))
        .await?;
        match recorded {
            RecordOutcomeResult::Created(_) | RecordOutcomeResult::Unchanged(_) => Ok(true),
            RecordOutcomeResult::Conflict { winner } => Err(DecisionError::Conflict(format!(
                "checkpoint {} settled as {:?} while its drain was rolled back",
                winner.checkpoint_id, winner.verdict
            ))
            .into()),
        }
    }
}

impl LeaderAuthorityRecord {
    fn checkpoint_under_drain_rollback(
        &self,
        decision: &AuthorityAssignmentDecision,
    ) -> Option<&CheckpointArtifactInventory> {
        let AuthorityAssignmentDecision::Drain(drain) = decision else {
            return None;
        };
        if drain.verdict != AssignmentDrainVerdict::Abort {
            return None;
        }
        self.active_checkpoint_artifacts.as_ref().filter(|active| {
            active.assignment_fence.as_ref() == Some(&drain.transition.predecessor)
        })
    }

    fn reject_assignment_checkpoint_overtake(
        &self,
        decision: &AuthorityAssignmentDecision,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        if matches!(decision, AuthorityAssignmentDecision::Drain(_)) {
            let predecessor = decision.predecessor();
            if let Some(active) = self.active_checkpoint_artifacts.as_ref() {
                let active_fence = active.assignment_fence.as_ref().ok_or_else(|| {
                    DecisionError::Conflict(
                        "active checkpoint artifact inventory lost its assignment fence".into(),
                    )
                })?;
                if active_fence.assignment_version == predecessor.assignment_version {
                    let detail = if active_fence == predecessor {
                        "matches"
                    } else {
                        "conflicts with"
                    };
                    return Err(DecisionError::Conflict(format!(
                            "assignment drain decision cannot overtake checkpoint {} whose assignment fence {detail} predecessor version {}",
                            active.attempt.checkpoint_id,
                            predecessor.assignment_version
                        ))
                        .into());
                }
            }
        }
        Ok(())
    }
}
