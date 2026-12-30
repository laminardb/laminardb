//! Catalog Commit shares the existing authority append with the exact retained migration root.

use super::topology_admission::{CONTROL_TIMEOUT, MAX_ADMISSION_ATTEMPTS};
use super::{
    encode_recovery_release_terminal, read_authority_record, AssignmentSnapshotStore,
    ClusterCheckpointAuthorityError, LeaderAuthorityRecord, LeaderLeaseStore, LeaseError,
    RecoveryFaultDisposition, TOPOLOGY_COMMIT_RECORD_VERSION,
};
use crate::checkpoint::LeaderProof;
use crate::checkpoint_decision::DecisionError;
use crate::cluster::control::{
    CatalogManifestRef, ProcessLeaseAuthority, RecoverPhase, RecoveryAnnouncement, RecoveryRound,
    TopologyAdmissionPhase, TopologyAdmissionPlan, TopologyAdmissionStatus, TopologyBaseline,
    TopologyCommit, TopologyError, TopologyRestoreInput, TopologyVersion,
    TOPOLOGY_COMMIT_PROTOCOL_VERSION,
};

impl LeaderAuthorityRecord {
    pub(super) fn committed_topology_operation(&self) -> Option<&TopologyAdmissionStatus> {
        self.topology_operations
            .iter()
            .rev()
            .find(|operation| operation.commit.is_some())
    }

    /// Whether `later` still commits this record's topology. Peers publish receipts and phase
    /// progress at any time, so a read that spans them has not lost its authority.
    pub(super) fn keeps_committed_topology(&self, later: &Self) -> bool {
        match (
            self.committed_topology_operation(),
            later.committed_topology_operation(),
        ) {
            (Some(operation), Some(current)) => operation.same_restore_binding(current),
            (None, None) => true,
            _ => false,
        }
    }

    /// The newest committed migration while it still owns assignment and recovery authority.
    /// Its scope ends once the target is Active and a later checkpoint has committed: that cut
    /// carries the target pipeline identity, so ordinary reassignment and recovery apply. Only
    /// the newest Commit can be live because the next cut itself settles its predecessor.
    pub(super) fn live_topology_migration(&self) -> Option<&TopologyAdmissionStatus> {
        self.committed_topology_operation().filter(|operation| {
            operation.phase != TopologyAdmissionPhase::Active
                || self
                    .commit_head
                    .as_ref()
                    .zip(operation.commit.as_ref())
                    .is_none_or(|(head, commit)| head.sequence <= commit.authority_sequence)
        })
    }

    pub(super) fn committed_topology_identity(
        &self,
    ) -> Option<(TopologyVersion, &CatalogManifestRef)> {
        self.committed_topology_operation()
            .and_then(|operation| operation.commit.as_ref())
            .map(|commit| (commit.topology_version, &commit.manifest))
            .or_else(|| {
                self.topology_baseline
                    .as_ref()
                    .map(|baseline| (baseline.topology_version, &baseline.manifest))
            })
    }

    pub(super) fn validate_committed_topology_chain(
        &self,
        baseline: &TopologyBaseline,
    ) -> Result<(), LeaseError> {
        let (mut version, mut manifest, mut sequence) = self.topology_history.as_ref().map_or(
            (
                baseline.topology_version,
                &baseline.manifest,
                baseline.authority_sequence,
            ),
            |history| {
                (
                    history.topology_version,
                    &history.manifest,
                    history.authority_sequence,
                )
            },
        );
        for operation in &self.topology_operations {
            let Some(commit) = &operation.commit else {
                continue;
            };
            commit
                .validate()
                .map_err(|error| LeaseError::Invalid(error.to_string()))?;
            if self.version < TOPOLOGY_COMMIT_RECORD_VERSION
                || commit.parent_version != version
                || &commit.parent_manifest != manifest
                || commit.authority_sequence <= sequence
                || commit.authority_sequence > self.lease.seq
            {
                return Err(LeaseError::Invalid(
                    "committed topology chain differs from its exact predecessor".into(),
                ));
            }
            version = commit.topology_version;
            manifest = &commit.manifest;
            sequence = commit.authority_sequence;
        }
        if self.lease.catalog_manifest.as_ref() != Some(manifest) {
            return Err(LeaseError::Invalid(
                "catalog head differs from its committed topology decision".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn validate_committed_topology_successor(
        &self,
        next: &Self,
    ) -> Result<(), LeaseError> {
        let prior = self
            .committed_topology_operation()
            .and_then(|operation| operation.commit.as_ref());
        let after = next
            .committed_topology_operation()
            .and_then(|operation| operation.commit.as_ref());
        if prior == after {
            // The initial seal is the only inventory change without a topology Commit.
            if self.lease.catalog_manifest.is_some()
                && self.lease.catalog_manifest != next.lease.catalog_manifest
            {
                return Err(LeaseError::Invalid(
                    "catalog replacement requires an atomic topology Commit".into(),
                ));
            }
            return Ok(());
        }
        let commit = after.ok_or_else(|| {
            LeaseError::Invalid("authority cannot forget a topology Commit".into())
        })?;
        let operation = next
            .committed_topology_operation()
            .ok_or_else(|| LeaseError::Invalid("Commit operation is missing".into()))?;
        if next.version < TOPOLOGY_COMMIT_RECORD_VERSION
            || self.committed_topology_identity()
                != Some((commit.parent_version, &commit.parent_manifest))
            || next.lease.catalog_manifest.as_ref() != Some(&commit.manifest)
            || commit.authority_sequence != next.lease.seq
            || !next.lease.matches_proof(&operation.admitted_by)
            || self
                .topology_operations
                .iter()
                .find(|entry| entry.operation_id == operation.operation_id)
                .is_none_or(|entry| {
                    entry.phase != TopologyAdmissionPhase::CutPrepared || entry.commit.is_some()
                })
        {
            return Err(LeaseError::Invalid(
                "new catalog and target Commit must share their exact authority append".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn reject_pending_topology_commit(
        &self,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        if self.topology_operations.iter().any(|operation| {
            operation.has_target_commit()
                && (operation.phase != TopologyAdmissionPhase::Active
                    || self.commit_head.as_ref().is_none_or(|head| {
                        operation
                            .cut
                            .as_ref()
                            .and_then(|cut| cut.committed.as_ref())
                            .is_none_or(|cut| head.sequence <= cut.authority_sequence)
                    }))
        }) {
            return Err(DecisionError::Conflict("committed topology requires target installation and Release; parent recovery cannot release intake".into()).into());
        }
        Ok(())
    }

    /// The binding a recovery audit must check against the frozen migration owner map. A settled
    /// target no longer pins that map or its process roster, so consuming its historical Release
    /// (no selected epoch) must not fail after an ordinary reassignment.
    pub(super) fn audited_topology_binding<'a>(
        &self,
        round: &'a RecoveryRound,
        epoch: Option<u64>,
    ) -> Option<&'a crate::cluster::control::TopologyRecoveryBinding> {
        round
            .topology_binding()
            .filter(|_| epoch.is_some() || self.live_topology_migration().is_some())
    }

    /// Whether `round` has committed its Release to `epoch`. That commit requires settled
    /// checkpoint, cleanup and assignment authority, so any such work here was admitted after it.
    pub(super) fn has_committed_release(
        &self,
        round: &RecoveryRound,
        epoch: u64,
    ) -> Result<bool, LeaseError> {
        let Some(release) = &self.recovery_release_head else {
            return Ok(false);
        };
        let (_, terminal) = encode_recovery_release_terminal(&RecoveryAnnouncement {
            round: round.clone(),
            phase: RecoverPhase::ReleaseCommitted { epoch },
        })?;
        Ok(release.terminal == terminal)
    }

    /// An unbound round requires a settled migration and restores target progress, never the
    /// parent root or anything older; those cuts carry a pipeline the committed catalog replaced.
    pub(super) fn reject_unbound_topology_recovery(
        &self,
        epoch: Option<u64>,
    ) -> Result<(), ClusterCheckpointAuthorityError> {
        self.reject_pending_topology_commit()?;
        let root_epoch = self
            .committed_topology_operation()
            .and_then(|operation| operation.cut.as_ref())
            .and_then(|cut| cut.committed.as_ref())
            .map(|cut| cut.checkpoint.epoch);
        if epoch
            .zip(root_epoch)
            .is_some_and(|(epoch, root)| epoch <= root)
        {
            return Err(DecisionError::Conflict(
                "committed topology cannot release its parent or an older cut".into(),
            )
            .into());
        }
        Ok(())
    }
}

impl LeaderLeaseStore {
    /// Atomically change the catalog to the exact restored/retired candidate and pin its root.
    /// Every frozen process must have protocol-four preparation evidence and still hold its
    /// original process/assignment fence. This decision is irreversible; it never opens intake.
    /// Call through the configured controller after runtime-owned terminal observation.
    ///
    /// # Errors
    /// Rejects stale leader/process/assignment, incomplete capabilities, changed image/root,
    /// unresolved checkpoint/recovery/cleanup or an exhausted 15-second budget. A cancelled
    /// or uncertain write may have committed: query the same operation, never roll back or retry
    /// with a new identity. Explicit committed-root reconstruction remains available afterward.
    pub async fn commit_topology_target(
        &self,
        proof: &LeaderProof,
        assignments: &AssignmentSnapshotStore,
        processes: &ProcessLeaseAuthority,
        input: &TopologyRestoreInput,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            for _ in 0..MAX_ADMISSION_ATTEMPTS {
                let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
                if !proof.is_canonical() || !current.lease.matches_proof(proof)
                    || proof.owner.node_id != input.process().participant.node_id
                    || proof.owner.boot_id != input.process().participant.boot_incarnation {
                    return Err(TopologyError::Fenced);
                }
                let index = current.topology_operations.iter().position(|entry| entry.operation_id == input.operation().operation_id)
                    .ok_or_else(|| TopologyError::Conflict("unknown topology operation".into()))?;
                let operation = &current.topology_operations[index];
                if operation.has_target_commit() {
                    let fresh = self.committed_topology_restore_input(assignments, processes, operation.operation_id, input.process()).await?;
                    if !fresh.is_committed_successor_of(input) {
                        return Err(TopologyError::Fenced);
                    }
                    return Ok(fresh.operation().clone());
                }
                if operation.phase != TopologyAdmissionPhase::CutPrepared || operation.admitted_by != *proof
                    || !operation.same_restore_binding(input.operation()) {
                    return Err(TopologyError::Fenced);
                }
                if !operation.target_preparation_complete() || operation.target_preparations.iter().any(|receipt| receipt.protocol_version != TOPOLOGY_COMMIT_PROTOCOL_VERSION) {
                    return Err(TopologyError::Protocol("Commit requires protocol four from every frozen owner/evidence process; protocol-three observations cannot be upgraded in place".into()));
                }
                if current.committed_topology_identity() != Some((input.plan().expected_parent, &input.plan().parent_manifest))
                    || current.active_checkpoint_artifacts.is_some() || current.artifact_cleanup.is_some()
                    || current.assignment_drain_reservation.is_some() || current.assignment_handoff_pin.is_some()
                    || current.recovery_fault_slots.iter().any(|slot| slot.active || slot.disposition == RecoveryFaultDisposition::Terminal)
                    || current.commit_head.as_ref().is_none_or(|head| head.sequence != input.root().cut.authority_sequence) {
                    return Err(TopologyError::Conflict("Commit requires the exact held parent and settled cut without competing authority".into()));
                }
                let fresh = self.topology_restore_input(assignments, processes, operation.operation_id, input.process()).await?;
                if !fresh.same_restore_requirements(input) { return Err(TopologyError::Fenced); }
                let appended = self.append_topology_transition(&current, index, |next, sequence| {
                    next.lease.catalog_manifest = Some(input.plan().target_manifest.clone());
                    next.version = next.version.max(TOPOLOGY_COMMIT_RECORD_VERSION);
                    let operation = &mut next.topology_operations[index];
                    operation.phase = TopologyAdmissionPhase::Committed;
                    operation.commit = Some(TopologyCommit {
                        protocol_version: TOPOLOGY_COMMIT_PROTOCOL_VERSION,
                        operation_id: operation.operation_id,
                        parent_version: input.plan().expected_parent,
                        parent_manifest: input.plan().parent_manifest.clone(),
                        topology_version: input.descriptor().target_version,
                        manifest: input.plan().target_manifest.clone(),
                        authority_sequence: sequence,
                    });
                    Ok(())
                }).await?;
                if let Some(operation) = appended {
                    return Ok(operation);
                }
            }
            Err(TopologyError::Contended)
        }).await.map_err(|_| TopologyError::Contended)?
    }

    pub(super) async fn audit_topology_commit(
        &self,
        operation: &TopologyAdmissionStatus,
        plan: &TopologyAdmissionPlan,
    ) -> Result<(), LeaseError> {
        let Some(commit) = &operation.commit else {
            return Ok(());
        };
        let record = read_authority_record(self.store.as_ref(), commit.authority_sequence)
            .await?
            .ok_or_else(|| {
                LeaseError::Invalid("topology Commit authority anchor is missing".into())
            })?;
        if commit.parent_version != plan.expected_parent
            || commit.parent_manifest != plan.parent_manifest
            || commit.manifest != plan.target_manifest
            || record.version < TOPOLOGY_COMMIT_RECORD_VERSION
            || record.lease.catalog_manifest.as_ref() != Some(&commit.manifest)
            || !record.lease.matches_proof(&operation.admitted_by)
            || record
                .topology_operations
                .iter()
                .find(|entry| entry.operation_id == operation.operation_id)
                .is_none_or(|anchored| {
                    anchored.phase != TopologyAdmissionPhase::Committed
                        || anchored.commit != operation.commit
                        || !anchored.same_migration_binding(operation)
                        || anchored.target_preparations != operation.target_preparations
                        || anchored.activation.is_some()
                        || anchored.status_sequence != commit.authority_sequence
                })
        {
            return Err(LeaseError::Invalid(
                "topology Commit differs from its atomic catalog/root append".into(),
            ));
        }
        Ok(())
    }
}
