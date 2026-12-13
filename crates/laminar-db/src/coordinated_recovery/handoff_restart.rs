//! Restart of this process's ownerless pipeline at the checkpoint that hands vnodes over to it, so
//! that a joining process does not need the rest of the cluster to recover.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use laminar_core::checkpoint::CheckpointAssignmentFence;
use laminar_core::cluster::control::ClusterController;

use super::{
    run_lifecycle_result, stop_for_recovery, RecoveryMonitor, DECISION_IO_TIMEOUT,
    RECOVERY_START_LIFECYCLE_TIMEOUT,
};
use crate::db::LaminarDB;
use crate::DbError;

/// A committed drain gives vnodes to this process, whose ownerless pipeline does not stand at the
/// handoff checkpoint.
///
/// Only a start sets source positions, watermarks and checkpoint history, so the pipeline restarts
/// at the handoff under the predecessor assignment, and this process adopts the target afterwards.
///
/// INVARIANT: this process does not adopt the target while the restart is pending. Its peers
/// certify the target only once every owner adopted it, so until then none of them sends to this
/// process or commits a checkpoint past the handoff.
#[derive(Debug, Clone)]
pub(crate) struct HandoffRestart {
    pub(crate) predecessor: CheckpointAssignmentFence,
    target: CheckpointAssignmentFence,
    pub(crate) handoff_epoch: u64,
    /// Each target gets one restart. A pipeline that still differs from the handoff after it needs
    /// a coordinated recovery.
    finished: bool,
}

impl LaminarDB {
    pub(crate) fn pending_handoff_restart(&self) -> Option<HandoffRestart> {
        self.handoff_restart
            .lock()
            .as_ref()
            .filter(|restart| !restart.finished)
            .cloned()
    }

    pub(crate) fn finish_handoff_restart(&self) {
        if let Some(restart) = self.handoff_restart.lock().as_mut() {
            restart.finished = true;
        }
    }

    /// Request the restart that lets this ownerless process take over vnodes. Returns whether
    /// adoption of `target` waits for it; otherwise only a coordinated recovery can align the cut.
    pub(crate) fn request_handoff_restart(
        &self,
        predecessor: &CheckpointAssignmentFence,
        target: &CheckpointAssignmentFence,
        handoff_epoch: u64,
    ) -> bool {
        if !self.runs_outside_recovery() || self.pending_recovery_fault.load(Ordering::Acquire) != 0
        {
            return false;
        }
        let mut restart = self.handoff_restart.lock();
        if restart.as_ref().is_some_and(|last| last.target == *target) {
            return false;
        }
        *restart = Some(HandoffRestart {
            predecessor: predecessor.clone(),
            target: target.clone(),
            handoff_epoch,
            finished: false,
        });
        true
    }
}

impl RecoveryMonitor {
    /// Run the requested restart, or leave it to a coordinated recovery when one is under way.
    pub(super) async fn run_pending_handoff_restart(
        &mut self,
        db: &Arc<LaminarDB>,
        controller: &ClusterController,
    ) {
        let Some(restart) = db.pending_handoff_restart() else {
            return;
        };
        if db.coordinated_recovery_in_progress()
            || db.pending_recovery_fault.load(Ordering::Acquire) != 0
        {
            db.finish_handoff_restart();
            return;
        }
        let result = restart_at_handoff(db, &restart).await;
        db.finish_handoff_restart();
        if let Err(error) = result {
            tracing::warn!(
                epoch = restart.handoff_epoch,
                %error,
                "could not restart at the handoff checkpoint; requesting a coordinated recovery"
            );
            if !self.ensure_fault_request(db, controller).await {
                self.fault_audit_unknown = true;
            }
        }
    }
}

async fn restart_at_handoff(db: &Arc<LaminarDB>, restart: &HandoffRestart) -> Result<(), DbError> {
    let epoch = restart.handoff_epoch;
    tracing::info!(
        epoch,
        "restarting the ownerless pipeline at the handoff checkpoint"
    );
    if !stop_for_recovery(db).await {
        return Err(DbError::Pipeline(
            "the ownerless pipeline did not stop".into(),
        ));
    }
    let revision = db.assignment_authority_revision.load(Ordering::Acquire);
    let deadline = tokio::time::Instant::now() + DECISION_IO_TIMEOUT;
    let activation = db
        .activate_assignment_authority(&restart.predecessor, None, revision, deadline)
        .await?;
    if !activation.installed {
        return Err(DbError::Checkpoint(format!(
            "assignment {} changed while the ownerless pipeline restarted",
            restart.predecessor.assignment_version
        )));
    }
    run_lifecycle_result(db, RECOVERY_START_LIFECYCLE_TIMEOUT, move |db| async move {
        db.start_at_handoff(epoch).await
    })
    .await?;
    db.release_coordinated_recovery_lifecycle();
    Ok(())
}
