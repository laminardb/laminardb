use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use laminar_core::cluster::control::{
    AssignmentSnapshot, AssignmentSnapshotStore, CheckpointAssignmentFence, CheckpointParticipant,
    ClusterController, ProcessLeaseFence,
};
use laminar_core::state::VnodeRegistry;

use super::{
    abort_predecessor_checkpoint_for_recovery, audit_assignment_snapshot_authority_outcome,
    suspend_assignment_authority_for_recovery,
};
use crate::db::{recovery_round_stopping_this_process, DbState, LaminarDB};

/// Close this node's assignment authority for a recovery to `recovery_target`, fencing every
/// process it removes: first its process lease, then its key-partitioned sink writers.
///
/// The shuffle stays suspended until a removed process is fenced, or is invalidated at once when
/// none is removed. A takeover that fails before then, for example against a process that keeps
/// renewing its lease, leaves a shuffle that the current assignment can reopen; once one is
/// fenced, only a successor assignment can.
pub(super) async fn close_local_assignment_authority(
    db: &Arc<LaminarDB>,
    controller: &ClusterController,
    recovery_target: &CheckpointAssignmentFence,
    removed_processes: &[CheckpointParticipant],
    deadline: tokio::time::Instant,
) -> Result<Vec<ProcessLeaseFence>, String> {
    let close_authority = || {
        db.set_source_gate(true);
        controller.publish_checkpoint_assignment_fence(None);
        controller.publish_checkpoint_drain_transition(None);
        if removed_processes.is_empty() {
            db.invalidate_shuffle_assignment_fence();
        } else {
            db.suspend_shuffle_assignment_fence();
        }
    };
    // Cancel first: a compute-cycle read guard may itself be blocked in shuffle admission.
    close_authority();
    let _adoption = tokio::time::timeout_at(deadline, db.assignment_adoption_lock.lock())
        .await
        .map_err(|_| "timed out serializing assignment authority closure".to_string())?;
    // A watcher that already owned the adoption lock could have republished and reopened after
    // the first cancellation. Reassert the full closure and retain serialization through process
    // fencing, fault publication, and the execution drain.
    close_authority();
    let fence_results = futures::future::join_all(
        removed_processes
            .iter()
            .copied()
            .map(|participant| controller.fence_process_incarnation(participant, deadline)),
    )
    .await;
    if fence_results.iter().any(Result::is_ok) {
        db.invalidate_shuffle_assignment_fence();
    }
    let mut process_fences = Vec::with_capacity(fence_results.len());
    for result in fence_results {
        process_fences.push(result?);
    }
    // A removed process's sink client can deliver what it queued after its lease ended. Fence
    // those writers only once no removed process can renew its lease and reopen them.
    db.fence_departed_sink_writers(removed_processes, deadline)
        .await?;
    // RECOVERY: Prepare cancels graph work, so publish its fault before waiting for that work to
    // release the execution fence. Process fencing above prevents a live predecessor from causing
    // a spurious fault, and the serialized local authority is already closed.
    if recovery_target.participant_incarnation(controller.instance_id().0)
        == Some(controller.recovery_incarnation())
    {
        ensure_local_recovery_fault(db, controller).await?;
    }
    let _transition = tokio::time::timeout_at(
        deadline,
        Arc::clone(&db.rotation_execution_fence).write_owned(),
    )
    .await
    .map_err(|_| "timed out draining assignment execution after closure".to_string())?;
    Ok(process_fences)
}

pub(super) async fn ensure_local_recovery_fault(
    db: &LaminarDB,
    controller: &ClusterController,
) -> Result<(), String> {
    controller.set_recovering(true);
    crate::coordinated_recovery::request_local_fault(controller, &db.pending_recovery_fault)
        .await
        .map(|_| ())
}

pub(super) async fn require_recovery_cold_bootstrap(
    db: &Arc<LaminarDB>,
    store: &AssignmentSnapshotStore,
    controller: &ClusterController,
    registry: &VnodeRegistry,
    snapshot: &AssignmentSnapshot,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    let installed = registry.versioned_snapshot();
    // Another observer adopted this target after preparing it, and adoption ignores a version the
    // registry holds. Its owners describe no predecessor state, even in a graph not started yet.
    if installed.version() >= snapshot.version {
        return Ok(());
    }
    let target_owners = snapshot
        .to_vnode_vec(registry.vnode_count())
        .map_err(|error| error.to_string())?;
    let current_owners = installed.owners();
    let local = controller.instance_id();
    let acquires_vnodes = target_owners
        .iter()
        .zip(current_owners.iter())
        .any(|(target, current)| *target == local && *current != local);
    // Adoption takes a `Created` graph for a cold one only if it never started.
    let stopped_outside_recovery = (acquires_vnodes || current_owners.contains(&local))
        && graph_stopped_without_fault(db).await
        && !stopped_by_recovery_round(store, controller, snapshot, deadline).await?;
    let is_cold = || {
        matches!(
            DbState::load(&db.state),
            DbState::Created | DbState::Faulted
        ) && db.installed_vnode_state.lock().is_none()
            && !db.has_unapplied_vnode_transition()
    };
    // A graph still moving to the replaced assignment cannot finish: that takes a certificate from
    // every participant of it, and the recovery removes one.
    let must_be_cold = acquires_vnodes || db.has_unapplied_vnode_transition();
    if !stopped_outside_recovery && (!must_be_cold || is_cold()) {
        return Ok(());
    }
    if crate::coordinated_recovery::fault_for_recovery_assignment(db).await && is_cold() {
        return Ok(());
    }
    Err(format!(
        "recovery assignment {} must wait for a faulted cold bootstrap; local graph is {:?}",
        snapshot.version,
        DbState::load(&db.state)
    ))
}

/// Whether the graph stopped and its process did not fault: its start failed, a topology migration
/// retired it and did not install the target, or a recovery round stopped it.
async fn graph_stopped_without_fault(db: &LaminarDB) -> bool {
    matches!(
        DbState::load(&db.state),
        DbState::Created | DbState::ShuttingDown
    ) && db.installed_vnode_state.lock().is_none()
        && !db.has_never_started().await
}

/// Whether an active recovery round stops this process. It publishes `snapshot` here once this
/// process has reported that it stopped.
async fn stopped_by_recovery_round(
    store: &AssignmentSnapshotStore,
    controller: &ClusterController,
    snapshot: &AssignmentSnapshot,
    deadline: tokio::time::Instant,
) -> Result<bool, String> {
    let audited = tokio::time::timeout_at(
        deadline,
        audit_assignment_snapshot_authority_outcome(store, Some(controller), snapshot),
    )
    .await
    .map_err(|_| {
        format!(
            "recovery assignment {} authority audit timed out",
            snapshot.version
        )
    })??;
    let (Some(predecessor), Some(proof)) = (
        audited.predecessor(),
        audited.active_recovery_leader_proof(),
    ) else {
        return Ok(false);
    };
    recovery_round_stopping_this_process(controller, predecessor, Some(proof), deadline)
        .await
        .map(|round| round.is_some())
        .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LocalRecoveryAssignmentScope {
    Participant,
    Ownerless,
}

/// Classify this exact process generation against an authority-audited recovery target.
///
/// An ownerless process may follow the target topology, but it has no checkpoint or recovery
/// authority and must not turn the target's recovery provenance into a new cluster-wide fault.
pub(super) fn local_recovery_assignment_scope(
    snapshot: &AssignmentSnapshot,
    controller: &ClusterController,
) -> Result<LocalRecoveryAssignmentScope, String> {
    let fence = snapshot
        .assignment_fence()
        .map_err(|error| error.to_string())?;
    let owners = snapshot
        .to_vnode_vec(fence.vnode_count)
        .map_err(|error| error.to_string())?;
    let owner_ids = owners.iter().map(|owner| owner.0).collect::<Vec<_>>();
    if !fence.is_canonical() || !fence.matches_owner_map(&owner_ids) {
        return Err(format!(
            "recovery assignment {} has no canonical owner-complete target fence",
            snapshot.version
        ));
    }

    let local_id = controller.instance_id().0;
    match fence.participant_incarnation(local_id) {
        Some(incarnation) if incarnation == controller.recovery_incarnation() => {
            Ok(LocalRecoveryAssignmentScope::Participant)
        }
        Some(_) => Err(format!(
            "recovery assignment {} certifies another incarnation of process {local_id}",
            snapshot.version
        )),
        None if owner_ids.contains(&local_id) => Err(format!(
            "recovery assignment {} gives process {local_id} ownership without checkpoint authority",
            snapshot.version
        )),
        None => Ok(LocalRecoveryAssignmentScope::Ownerless),
    }
}

pub(super) fn prepare_recovery_assignment_adoption<'a>(
    db: &'a Arc<LaminarDB>,
    store: &'a AssignmentSnapshotStore,
    controller: &'a ClusterController,
    registry: &'a VnodeRegistry,
    snapshot: &'a AssignmentSnapshot,
    deadline: tokio::time::Instant,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
        suspend_assignment_authority_for_recovery(db, controller, deadline, &mut None).await?;
        if local_recovery_assignment_scope(snapshot, controller)?
            == LocalRecoveryAssignmentScope::Ownerless
        {
            return Ok(());
        }
        ensure_local_recovery_fault(db, controller).await?;
        abort_predecessor_checkpoint_for_recovery(store, controller, snapshot, deadline).await?;
        require_recovery_cold_bootstrap(db, store, controller, registry, snapshot, deadline).await
    })
}

pub(super) async fn prepare_watched_recovery_adoption(
    db: &Arc<LaminarDB>,
    store: &AssignmentSnapshotStore,
    controller: &ClusterController,
    registry: &VnodeRegistry,
    snapshot: &AssignmentSnapshot,
    deadline: tokio::time::Instant,
) -> Result<u64, String> {
    ensure_local_recovery_fault(db, controller)
        .await
        .map_err(|error| format!("snapshot watcher: could not publish recovery fault: {error}"))?;
    abort_predecessor_checkpoint_for_recovery(store, controller, snapshot, deadline)
        .await
        .map_err(|error| {
            format!(
                "snapshot watcher: could not settle predecessor checkpoint for recovery: {error}"
            )
        })?;
    require_recovery_cold_bootstrap(db, store, controller, registry, snapshot, deadline)
        .await
        .map_err(|error| {
            format!("snapshot watcher: recovery assignment waits for compute retirement: {error}")
        })?;
    Ok(db.assignment_authority_revision.load(Ordering::Acquire))
}

pub(super) async fn adopt_materialized_recovery_head(
    db: &Arc<LaminarDB>,
    store: &AssignmentSnapshotStore,
    controller: &ClusterController,
    registry: &VnodeRegistry,
    snapshot: &AssignmentSnapshot,
    deadline: tokio::time::Instant,
    operation_timeout: Duration,
) -> Result<u64, String> {
    prepare_recovery_assignment_adoption(db, store, controller, registry, snapshot, deadline)
        .await?;
    db.adopt_recovery_assignment_snapshot(snapshot.clone(), operation_timeout)
        .await
        .map_err(|error| error.to_string())?;
    let reconciled_version = registry.assignment_version();
    if reconciled_version < snapshot.version {
        return Err(format!(
            "durable recovery assignment {} was not adopted; local assignment remains {reconciled_version}",
            snapshot.version
        ));
    }
    Ok(reconciled_version)
}
