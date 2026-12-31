//! Candidate binding and exact-process preparation use the existing fenced authority append.

use super::topology_admission::{
    topology_assignment_error, CONTROL_TIMEOUT, MAX_ADMISSION_ATTEMPTS,
};
use super::topology_audit::{read_roster, AuditedTopologyOperation};
use super::{
    read_authority_record, AssignmentSnapshotStore, CatalogManifest, CheckpointAssignmentFence,
    LeaderAuthorityRecord, LeaderLeaseStore, LeaseError, NodeId, OsPath,
};
use crate::cluster::control::topology::{
    ClusterTopologyValidation, TopologyAdmissionPhase, TopologyAdmissionPlan,
    TopologyAdmissionStatus, TopologyCompatibilityRef, TopologyError, TopologyOperationId,
    TopologyParticipantCertificate, TopologyPlanRef, TOPOLOGY_PREPARATION_PROTOCOL_VERSION,
    TOPOLOGY_SUBMISSION_PROTOCOL_VERSION,
};
use crate::cluster::control::{LocalProcessAuthorityIdentity, ProcessLeaseAuthority};

fn compatibility_path(reference: &TopologyCompatibilityRef) -> OsPath {
    OsPath::from(format!(
        "control/topology-compatibility/v1/{}.json",
        reference.sha256
    ))
}

impl LeaderLeaseStore {
    /// Stage the canonical local report without admitting a request or authorizing execution.
    ///
    /// # Errors
    /// Rejects malformed/oversized evidence, divergent immutable bytes or a 15 second deadline.
    pub async fn stage_topology_compatibility(
        &self,
        descriptor: &ClusterTopologyValidation,
    ) -> Result<TopologyCompatibilityRef, TopologyError> {
        let (bytes, reference) = descriptor.encode_and_reference()?;
        tokio::time::timeout(
            CONTROL_TIMEOUT,
            self.stage_admission_blob(&compatibility_path(&reference), &bytes),
        )
        .await
        .map_err(|_| TopologyError::Contended)??;
        Ok(reference)
    }

    pub(super) async fn load_topology_compatibility(
        &self,
        reference: &TopologyCompatibilityRef,
    ) -> Result<ClusterTopologyValidation, TopologyError> {
        reference.validate()?;
        let bytes = self
            .read_admission_blob(&compatibility_path(reference), reference.encoded_len)
            .await?;
        let descriptor: ClusterTopologyValidation = serde_json::from_slice(&bytes)
            .map_err(|error| TopologyError::Invalid(error.to_string()))?;
        let (canonical, actual) = descriptor.encode_and_reference()?;
        if actual != *reference || canonical.as_slice() != bytes.as_ref() {
            return Err(TopologyError::Invalid(
                "descriptor differs from its immutable canonical reference".into(),
            ));
        }
        Ok(descriptor)
    }

    /// Read a complete immutable preparation input; participants independently compile its target.
    ///
    /// # Errors
    /// Rejects unknown requests, legacy protocols, damaged bindings and a 15 second read deadline.
    pub async fn topology_preparation_input(
        &self,
        operation_id: TopologyOperationId,
    ) -> Result<
        (
            TopologyAdmissionStatus,
            TopologyAdmissionPlan,
            CatalogManifest,
            ClusterTopologyValidation,
        ),
        TopologyError,
    > {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
            let operation = current
                .topology_operations
                .iter()
                .find(|entry| entry.operation_id == operation_id)
                .ok_or_else(|| TopologyError::Conflict("unknown topology operation".into()))?;
            let AuditedTopologyOperation { plan, catalogs, .. } =
                self.audit_topology_operation(operation).await?;
            let descriptor = catalogs.descriptor.ok_or_else(|| {
                TopologyError::Protocol(
                    "legacy plan has no participant compatibility binding".into(),
                )
            })?;
            Ok((operation.clone(), plan, catalogs.target, descriptor))
        })
        .await
        .map_err(|_| TopologyError::ReadTimedOut)?
    }

    pub(super) async fn require_topology_process(
        &self,
        processes: &ProcessLeaseAuthority,
        identity: LocalProcessAuthorityIdentity,
    ) -> Result<(), TopologyError> {
        if !identity.is_canonical() {
            return Err(TopologyError::Fenced);
        }
        // The process namespace is configured separately from checkpoint/catalog storage.
        // Use its existing exact-term fence verifier, never infer a store from this authority.
        let current = processes
            .verify_current_participant_term(
                identity.participant,
                identity.process_term,
                tokio::time::Instant::now() + CONTROL_TIMEOUT,
            )
            .await
            .map_err(|error| TopologyError::Authority(LeaseError::Io(error.to_string())))?;
        if !current {
            return Err(TopologyError::Fenced);
        }
        Ok(())
    }

    /// Verify concurrently that every process still owns its exact term.
    pub(super) async fn require_topology_processes(
        &self,
        processes: &ProcessLeaseAuthority,
        identities: impl IntoIterator<Item = LocalProcessAuthorityIdentity>,
    ) -> Result<(), TopologyError> {
        read_roster(
            identities
                .into_iter()
                .map(|identity| self.require_topology_process(processes, identity)),
        )
        .await?;
        Ok(())
    }

    /// Read the process term every participant in `assignment` now holds. The caller still has to
    /// verify those terms once it has finished reading what it binds to them.
    pub(super) async fn load_topology_processes(
        &self,
        processes: &ProcessLeaseAuthority,
        assignment: &CheckpointAssignmentFence,
    ) -> Result<Vec<LocalProcessAuthorityIdentity>, TopologyError> {
        read_roster(
            assignment
                .participants
                .iter()
                .map(|participant| async move {
                    let lease = processes
                        .store_for(NodeId(participant.node_id))
                        .load()
                        .await
                        .map_err(|error| LeaseError::Io(error.to_string()))?
                        .ok_or(TopologyError::Fenced)?;
                    Ok(LocalProcessAuthorityIdentity {
                        participant: *participant,
                        process_term: lease.term,
                    })
                }),
        )
        .await
    }

    pub(super) async fn require_topology_prepared(
        &self,
        operation: &TopologyAdmissionStatus,
        plan: &TopologyAdmissionPlan,
        processes: &ProcessLeaseAuthority,
    ) -> Result<(), TopologyError> {
        let preparation = operation.preparation.as_ref().ok_or_else(|| {
            TopologyError::Protocol("operation has no durable preparation".into())
        })?;
        if preparation.complete_sequence.is_none()
            || preparation
                .certificates
                .iter()
                .map(|cert| cert.participant)
                .collect::<Vec<_>>()
                != plan.assignment.participants
        {
            return Err(TopologyError::Conflict(
                "every frozen owner/evidence process must certify the candidate before the cut"
                    .into(),
            ));
        }
        self.require_topology_processes(
            processes,
            preparation
                .certificates
                .iter()
                .map(|certificate| LocalProcessAuthorityIdentity {
                    participant: certificate.participant,
                    process_term: certificate.process_term,
                }),
        )
        .await
    }

    /// Require an uncommitted change with `identity` as a live process of its frozen roster, under
    /// the leader and the assignment that admitted it. Returns the plan of the change.
    pub(super) async fn require_preparing_participant(
        &self,
        current: &LeaderAuthorityRecord,
        operation: &TopologyAdmissionStatus,
        expected_plan: &TopologyPlanRef,
        assignments: &AssignmentSnapshotStore,
        processes: &ProcessLeaseAuthority,
        identity: LocalProcessAuthorityIdentity,
    ) -> Result<TopologyAdmissionPlan, TopologyError> {
        if operation.plan != *expected_plan {
            return Err(TopologyError::Conflict(
                "participant request payload differs".into(),
            ));
        }
        if !current.lease.matches_proof(&operation.admitted_by) || !operation.is_preparing() {
            return Err(TopologyError::Fenced);
        }
        let plan = self.audit_topology_operation(operation).await?.plan;
        if plan
            .assignment
            .participant_incarnation(identity.participant.node_id)
            != Some(identity.participant.boot_incarnation)
        {
            return Err(TopologyError::Fenced);
        }
        self.require_topology_process(processes, identity).await?;
        let assignment = assignments
            .load()
            .await
            .map_err(topology_assignment_error)?
            .ok_or(TopologyError::Fenced)?;
        if assignment.draining
            || assignment
                .assignment_fence()
                .map_err(|error| TopologyError::Invalid(error.to_string()))?
                != plan.assignment
        {
            return Err(TopologyError::Conflict(
                "participant assignment or frozen roster changed".into(),
            ));
        }
        Ok(plan)
    }

    /// Persist one participant's independently compiled descriptor using the operation's leader
    /// and exact frozen assignment. Call through the local controller after checking live process
    /// authority around compilation. A certificate does not authorize restore or target output.
    ///
    /// # Errors
    /// Rejects divergence, missing capability, stale process/assignment/leader, changed payload,
    /// aborted requests, or an exhausted 15-second budget. Retry identical evidence on ambiguity.
    #[allow(clippy::too_many_arguments)] // Explicit independent control authorities and exact request evidence.
    pub async fn certify_topology_participant(
        &self,
        assignments: &AssignmentSnapshotStore,
        processes: &ProcessLeaseAuthority,
        operation_id: TopologyOperationId,
        expected_plan: &TopologyPlanRef,
        identity: LocalProcessAuthorityIdentity,
        protocol_version: u16,
        compiled: &ClusterTopologyValidation,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        if !matches!(
            protocol_version,
            TOPOLOGY_PREPARATION_PROTOCOL_VERSION | TOPOLOGY_SUBMISSION_PROTOCOL_VERSION
        ) {
            return Err(TopologyError::Protocol(
                "participant lacks the exact preparation protocol".into(),
            ));
        }
        let (_, compiled_ref) = compiled.encode_and_reference()?;
        expected_plan.validate()?;
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            for _ in 0..MAX_ADMISSION_ATTEMPTS {
                let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
                let index = current
                    .topology_operations
                    .iter()
                    .position(|entry| entry.operation_id == operation_id)
                    .ok_or_else(|| TopologyError::Conflict("unknown topology operation".into()))?;
                let operation = &current.topology_operations[index];
                let plan = self
                    .require_preparing_participant(
                        &current,
                        operation,
                        expected_plan,
                        assignments,
                        processes,
                        identity,
                    )
                    .await?;
                if plan.compatibility.as_ref() != Some(&compiled_ref)
                    || plan.protocol_version != protocol_version
                {
                    return Err(TopologyError::Conflict(
                        "participant compiled a divergent candidate descriptor".into(),
                    ));
                }
                self.reject_consumed_checkpoint_assignment(&current, &plan.assignment)
                    .await
                    .map_err(super::topology_admission::topology_checkpoint_error)?;
                let preparation = operation.preparation.as_ref().ok_or_else(|| {
                    TopologyError::Protocol("operation has no preparation binding".into())
                })?;
                if let Some(existing) = preparation
                    .certificates
                    .iter()
                    .find(|cert| cert.participant.node_id == identity.participant.node_id)
                {
                    if existing.participant != identity.participant
                        || existing.process_term != identity.process_term
                        || existing.protocol_version != protocol_version
                    {
                        return Err(TopologyError::Fenced);
                    }
                    return Ok(operation.clone());
                }
                if !matches!(
                    operation.phase,
                    TopologyAdmissionPhase::Planned | TopologyAdmissionPhase::Preparing
                ) {
                    return Err(TopologyError::Conflict(
                        "cut cannot acquire new preparation certificates".into(),
                    ));
                }
                let Some(appended) = self
                    .append_topology_transition(&current, index, |next, sequence| {
                        let operation = &mut next.topology_operations[index];
                        operation.phase = TopologyAdmissionPhase::Preparing;
                        let preparation = operation.preparation.as_mut().ok_or_else(|| {
                            TopologyError::Invalid("preparation binding lost".into())
                        })?;
                        preparation
                            .certificates
                            .push(TopologyParticipantCertificate {
                                participant: identity.participant,
                                process_term: identity.process_term,
                                protocol_version,
                                authority_sequence: sequence,
                            });
                        preparation
                            .certificates
                            .sort_by_key(|cert| cert.participant.node_id);
                        if preparation.certificates.len() == plan.assignment.participants.len() {
                            preparation.complete_sequence = Some(sequence);
                        }
                        Ok(())
                    })
                    .await?
                else {
                    continue;
                };
                self.require_topology_process(processes, identity).await?;
                return Ok(appended);
            }
            Err(TopologyError::Contended)
        })
        .await
        .map_err(|_| TopologyError::Contended)?
    }

    pub(super) async fn audit_topology_preparation(
        &self,
        operation: &TopologyAdmissionStatus,
        plan: &TopologyAdmissionPlan,
        descriptor: Option<&ClusterTopologyValidation>,
    ) -> Result<(), TopologyError> {
        let (descriptor, preparation) = match (descriptor, &operation.preparation) {
            (None, None) => return Ok(()),
            (Some(descriptor), Some(preparation))
                if plan.compatibility.as_ref() == Some(&preparation.compatibility) =>
            {
                (descriptor, preparation)
            }
            _ => {
                return Err(TopologyError::Invalid(
                    "operation changed its admitted descriptor binding".into(),
                ))
            }
        };
        if preparation.certificates.iter().any(|cert| {
            cert.protocol_version != plan.protocol_version
                || plan
                    .assignment
                    .participant_incarnation(cert.participant.node_id)
                    != Some(cert.participant.boot_incarnation)
        }) || preparation.complete_sequence.is_some()
            != (preparation.certificates.len() == plan.assignment.participants.len())
            || operation.cut.as_ref().is_some_and(|cut| {
                cut.inventory.pipeline_identity != descriptor.parent_pipeline
                    || cut.inventory.deployment_id != descriptor.deployment_id
            })
        {
            return Err(TopologyError::Invalid(
                "preparation does not bind the frozen roster and parent pipeline".into(),
            ));
        }
        read_roster(preparation.certificates.iter().map(|certificate| {
            self.audit_preparation_certificate(operation, preparation, certificate)
        }))
        .await?;
        Ok(())
    }

    async fn audit_preparation_certificate(
        &self,
        operation: &TopologyAdmissionStatus,
        preparation: &crate::cluster::control::topology::TopologyPreparation,
        certificate: &TopologyParticipantCertificate,
    ) -> Result<(), TopologyError> {
        let record = read_authority_record(self.store.as_ref(), certificate.authority_sequence)
            .await?
            .ok_or_else(|| {
                TopologyError::Invalid("preparation authority anchor is missing".into())
            })?;
        let valid = record
            .topology_operations
            .iter()
            .find(|entry| entry.operation_id == operation.operation_id)
            .is_some_and(|anchored| {
                anchored.plan == operation.plan
                    && anchored.admitted_by == operation.admitted_by
                    && anchored.admitted_sequence == operation.admitted_sequence
                    && anchored.status_sequence == certificate.authority_sequence
                    && anchored.phase == TopologyAdmissionPhase::Preparing
                    && anchored.preparation.as_ref().is_some_and(|prepared| {
                        prepared.compatibility == preparation.compatibility
                            && prepared.certificates.contains(certificate)
                    })
            });
        if !valid {
            return Err(TopologyError::Invalid(
                "certificate differs from its immutable authority append".into(),
            ));
        }
        Ok(())
    }
}
