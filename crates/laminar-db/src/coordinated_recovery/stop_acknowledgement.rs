//! Acknowledgement that this process stopped for a recovery round.

use std::time::Duration;

use laminar_core::cluster::control::controller::RecoveryRound;
use laminar_core::cluster::control::ClusterController;

use super::DECISION_IO_TIMEOUT;
use crate::db::LaminarDB;

const READINESS_WITHDRAWAL_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) async fn acknowledge_stopped(
    db: &LaminarDB,
    controller: &ClusterController,
    round: &RecoveryRound,
) -> Result<(), String> {
    let acknowledgement = async {
        if !round.contains_owner(controller.instance_id()) {
            withdraw_readiness(db, controller).await;
        }
        controller.announce_stopped(round).await
    };
    tokio::time::timeout(DECISION_IO_TIMEOUT, acknowledgement)
        .await
        .map_err(|_| {
            format!(
                "recovery stopped acknowledgement for generation {} timed out after {DECISION_IO_TIMEOUT:?}",
                round.id.generation
            )
        })?
}

/// The round can finish once this process acknowledges it, and a drain must not then pass on the
/// readiness it reported while running. An owner of vnodes withdraws its own when it restarts.
/// A failure does not hold up recovery: a process that never adopted an assignment cannot report.
async fn withdraw_readiness(db: &LaminarDB, controller: &ClusterController) {
    let Some(registry) = db.vnode_registry.lock().clone() else {
        return;
    };
    let withdrawal = async {
        let _adoption = db.assignment_adoption_lock.lock().await;
        db.publish_local_vnode_state_report(controller, &registry.versioned_snapshot(), false)
            .await
    };
    match tokio::time::timeout(READINESS_WITHDRAWAL_TIMEOUT, withdrawal).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not withdraw readiness for recovery"),
        Err(_) => tracing::warn!("readiness withdrawal for recovery timed out"),
    }
}
