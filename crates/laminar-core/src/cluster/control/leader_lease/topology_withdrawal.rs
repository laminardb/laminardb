//! A process that cannot make a change ends it before the cut and records why.

use super::topology_admission::{CONTROL_TIMEOUT, MAX_ADMISSION_ATTEMPTS};
use super::{
    AssignmentSnapshotStore, Bytes, Duration, LeaderLeaseStore, LeaseError, ObjectStoreExt, OsPath,
    PutPayload,
};
use crate::cluster::control::topology::{
    TopologyAbortReason, TopologyAdmissionPhase, TopologyAdmissionStatus, TopologyError,
    TopologyOperationId, TopologyPlanRef, TopologyWithdrawal,
};
use crate::cluster::control::{LocalProcessAuthorityIdentity, ProcessLeaseAuthority};

const MAX_REASON_BYTES: usize = 4 * 1024;
const REASON_TIMEOUT: Duration = Duration::from_secs(5);

/// The journal forgets finished changes, so another change can get the same operation ID.
pub(super) fn withdrawal_path(operation: &TopologyAdmissionStatus) -> OsPath {
    OsPath::from(format!(
        "control/topology-withdrawals/v1/{}-{}.json",
        operation.operation_id.get(),
        operation.admitted_sequence
    ))
}

fn reason_timed_out() -> LeaseError {
    LeaseError::Io(format!("no answer within {REASON_TIMEOUT:?}"))
}

impl LeaderLeaseStore {
    /// Abort a change that this process cannot make and has not certified. The cut needs the
    /// certificate of every process, so it cannot have begun, and the old topology goes on without
    /// a recovery.
    ///
    /// # Errors
    /// Rejects another payload, a stale process, assignment or leader, a process that certified the
    /// change, or an exhausted 15 second budget.
    pub async fn withdraw_topology_plan(
        &self,
        assignments: &AssignmentSnapshotStore,
        processes: &ProcessLeaseAuthority,
        operation_id: TopologyOperationId,
        expected_plan: &TopologyPlanRef,
        identity: LocalProcessAuthorityIdentity,
        reason: &str,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        expected_plan.validate()?;
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            for attempt in 0..MAX_ADMISSION_ATTEMPTS {
                let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
                let index = current
                    .topology_operations
                    .iter()
                    .position(|entry| entry.operation_id == operation_id)
                    .ok_or_else(|| TopologyError::Conflict("unknown topology operation".into()))?;
                let operation = &current.topology_operations[index];
                if matches!(operation.phase, TopologyAdmissionPhase::Aborted { .. }) {
                    return Ok(operation.clone());
                }
                self.require_preparing_participant(
                    &current,
                    operation,
                    expected_plan,
                    assignments,
                    processes,
                    identity,
                )
                .await?;
                let certified = operation.preparation.as_ref().is_some_and(|preparation| {
                    preparation
                        .certificates
                        .iter()
                        .any(|cert| cert.participant.node_id == identity.participant.node_id)
                });
                if certified {
                    return Err(TopologyError::Conflict(
                        "a process that certified the change cannot withdraw it".into(),
                    ));
                }
                // Only once: repeated stalls of this write would use up the time for the append.
                if attempt == 0 {
                    if let Err(error) = self
                        .store_topology_withdrawal(operation, identity.participant.node_id, reason)
                        .await
                    {
                        tracing::warn!(operation = %operation_id.get(), %error,
                            "could not store why this node withdraws the topology change");
                    }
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

    /// Overwrites the reason of another process that withdraws the same change, or of an earlier
    /// attempt whose append failed.
    async fn store_topology_withdrawal(
        &self,
        operation: &TopologyAdmissionStatus,
        node_id: u64,
        reason: &str,
    ) -> Result<(), TopologyError> {
        let withdrawal = TopologyWithdrawal {
            node_id,
            reason: reason[..reason.floor_char_boundary(MAX_REASON_BYTES)].into(),
        };
        let bytes = serde_json::to_vec(&withdrawal)
            .map_err(|error| TopologyError::Invalid(error.to_string()))?;
        let path = withdrawal_path(operation);
        let write = self.store.put(&path, PutPayload::from(Bytes::from(bytes)));
        tokio::time::timeout(REASON_TIMEOUT, write)
            .await
            .map_err(|_| reason_timed_out())?
            .map_err(|error| LeaseError::Io(error.to_string()))?;
        Ok(())
    }

    /// Why a node withdrew this change, or `None` if none did or its reason could not be stored.
    ///
    /// # Errors
    /// Fails for an unreadable reason or after 5 seconds.
    pub async fn topology_withdrawal(
        &self,
        status: &TopologyAdmissionStatus,
    ) -> Result<Option<TopologyWithdrawal>, TopologyError> {
        if !matches!(
            status.phase,
            TopologyAdmissionPhase::Aborted {
                reason: TopologyAbortReason::Requested
            }
        ) {
            return Ok(None);
        }
        tokio::time::timeout(REASON_TIMEOUT, async {
            let stored = match self.store.get(&withdrawal_path(status)).await {
                Err(object_store::Error::NotFound { .. }) => return Ok(None),
                stored => stored.map_err(|error| LeaseError::Io(error.to_string()))?,
            };
            let bytes = stored
                .bytes()
                .await
                .map_err(|error| LeaseError::Io(error.to_string()))?;
            serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| TopologyError::Invalid(error.to_string()))
        })
        .await
        .map_err(|_| reason_timed_out())?
    }
}
