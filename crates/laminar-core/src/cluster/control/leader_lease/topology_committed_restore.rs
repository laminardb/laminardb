//! Explicit committed-root reconstruction, retaining historical checkpoint identities.

use futures::TryFutureExt;

use super::topology_admission::{topology_assignment_error, CONTROL_TIMEOUT};
use super::topology_audit::AuditedTopologyOperation;
use super::topology_restore::validate_parent_cut;
use super::{AssignmentSnapshotStore, LeaderLeaseStore};
use crate::cluster::control::{
    LocalProcessAuthorityIdentity, ProcessLeaseAuthority, TopologyError, TopologyOperationId,
    TopologyRestoreInput,
};

impl LeaderLeaseStore {
    /// Authorize private reconstruction of the current committed target before its first checkpoint.
    /// The exact immutable migration root is the only authorized parent cut. Replacement leaders
    /// and new process boots can reconstruct with the same vnode owner map and stable roster;
    /// ownership changes/rescaling remain rejected. This never authorizes actors or intake.
    ///
    /// # Errors
    /// Rejects an uncommitted/aborted/obsolete target, stale current process/assignment, changed
    /// vnode ownership or damaged retained evidence. Reads/rechecks have a total 15 second budget.
    pub async fn committed_topology_restore_input(
        &self,
        assignments: &AssignmentSnapshotStore,
        processes: &ProcessLeaseAuthority,
        operation_id: TopologyOperationId,
        process: LocalProcessAuthorityIdentity,
    ) -> Result<TopologyRestoreInput, TopologyError> {
        tokio::time::timeout(CONTROL_TIMEOUT, async {
            let current = self.load_record().await?.ok_or(TopologyError::Fenced)?;
            let operation = current
                .committed_topology_operation()
                .filter(|operation| {
                    operation.operation_id == operation_id && operation.has_target_commit()
                })
                .ok_or_else(|| {
                    TopologyError::Conflict(
                        "reconstruction requires the current committed target".into(),
                    )
                })?;
            let (audited, (assignment, fence, restore_processes), (outcome, checkpoint)) = tokio::try_join!(
                self.audit_topology_operation(operation).err_into::<TopologyError>(),
                async {
                    let assignment = assignments
                        .load()
                        .await
                        .map_err(topology_assignment_error)?
                        .ok_or(TopologyError::Fenced)?;
                    let fence = assignment
                        .assignment_fence()
                        .map_err(|error| TopologyError::Invalid(error.to_string()))?;
                    let processes = self.load_topology_processes(processes, &fence).await?;
                    Ok((assignment, fence, processes))
                },
                self.load_retained_topology_root_checkpoint(operation),
            )?;
            let AuditedTopologyOperation {
                plan,
                catalogs,
                root,
            } = audited;
            let descriptor = catalogs.descriptor.ok_or_else(|| {
                TopologyError::Invalid("committed target has no compatibility descriptor".into())
            })?;
            if assignment.draining
                || fence.assignment_digest != plan.assignment.assignment_digest
                || fence.vnode_count != plan.assignment.vnode_count
                || fence.partitioning_abi_version != plan.assignment.partitioning_abi_version
                || fence.assignment_version < plan.assignment.assignment_version
                || !fence
                    .participants
                    .iter()
                    .map(|participant| participant.node_id)
                    .eq(plan
                        .assignment
                        .participants
                        .iter()
                        .map(|participant| participant.node_id))
                || !restore_processes.contains(&process)
            {
                return Err(TopologyError::Fenced);
            }
            let root =
                root.ok_or_else(|| TopologyError::Invalid("committed target has no root".into()))?;
            validate_parent_cut(&outcome, &checkpoint, &root, &plan, &descriptor)?;
            let (after, current_assignment, ()) = tokio::try_join!(
                self.load_record().err_into::<TopologyError>(),
                assignments.load().map_err(topology_assignment_error),
                self.require_topology_processes(processes, restore_processes.iter().copied()),
            )?;
            let after = after.ok_or(TopologyError::Fenced)?;
            if after.lease.proof() != current.lease.proof()
                || !current.keeps_committed_topology(&after)
                || current_assignment.as_ref() != Some(&assignment)
            {
                return Err(TopologyError::Fenced);
            }
            let owned_vnodes = assignment
                .vnodes
                .iter()
                .filter_map(|(vnode, owner)| {
                    (owner.0 == process.participant.node_id).then_some(*vnode)
                })
                .collect();
            Ok(TopologyRestoreInput {
                operation: operation.clone(),
                plan,
                parent: catalogs.parent,
                target: catalogs.target,
                descriptor,
                root,
                outcome,
                checkpoint,
                owned_vnodes,
                process,
                restore_assignment: fence,
                restore_processes,
                committed_leader: Some(current.lease.proof()),
            })
        })
        .await
        .map_err(|_| TopologyError::ReadTimedOut)?
    }
}
