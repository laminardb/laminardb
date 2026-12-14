//! The committed state a recovery assignment resumes from, or genesis in a cluster that never
//! committed a checkpoint.

use laminar_core::checkpoint::{CheckpointAttempt, CheckpointAttemptRelation};
use laminar_core::checkpoint_decision::CheckpointArtifactInventory;
use laminar_core::cluster::control::{
    AssignmentDrainVerdict, AssignmentRecoveryDecision, AuthorityAssignmentDecision,
    CheckpointAssignmentFence, ClusterCommitHead, HandoffCut, LeaderLeaseStore,
};

use super::{validate_portable_recovery_cut, AuditedRecoveryCheckpoint};

/// Validate the cut `head` names as one `predecessor` can hand over. Returns the assignment that
/// committed it, or `None` for genesis.
pub(super) fn recovery_origin(
    head: &ClusterCommitHead,
    predecessor: &CheckpointAssignmentFence,
    context: &str,
) -> Result<Option<CheckpointAssignmentFence>, String> {
    head.commit
        .as_ref()
        .map(|commit| {
            validate_portable_recovery_cut(
                &commit.outcome,
                &commit.index,
                &commit.reference,
                predecessor,
                context,
            )
        })
        .transpose()
}

/// Audit a recovery whose unresolved pin left its target before a Commit. Recording the decision
/// over that target moves the pin before the decided assignment is installed, so the recovery
/// keeps its authority only while that decision, the pin and the unchanged cut all agree.
pub(super) async fn audit_moved_recovery_pin(
    authority: &LeaderLeaseStore,
    head: &ClusterCommitHead,
    recovery: &AssignmentRecoveryDecision,
) -> Result<AuditedRecoveryCheckpoint, String> {
    let version = recovery.target.assignment_version;
    let next_version = version
        .checked_add(1)
        .ok_or_else(|| "assignment version exhausted during recovery audit".to_string())?;
    let cut = head.cut();
    if cut != recovery.recovery_checkpoint {
        return Err(format!(
            "assignment {version} recovery checkpoint is not the authoritative committed head"
        ));
    }
    let origin = recovery_origin(head, &recovery.predecessor, "moved assignment recovery")?;
    let decision = authority
        .assignment_decision(next_version)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| {
            format!(
                "assignment {version} recovery checkpoint was superseded before the target committed"
            )
        })?;
    let audited = match decision {
        AuthorityAssignmentDecision::Recovery(successor)
            if successor.predecessor == recovery.target && successor.recovery_checkpoint == cut =>
        {
            AuditedRecoveryCheckpoint::Propagated {
                cut,
                origin,
                successor: successor.target,
            }
        }
        AuthorityAssignmentDecision::Drain(drain)
            if drain.transition.predecessor == recovery.target
                && drain.verdict == AssignmentDrainVerdict::Abort =>
        {
            AuditedRecoveryCheckpoint::RolledBack {
                cut,
                origin,
                rollback: drain.transition.rollback(),
            }
        }
        AuthorityAssignmentDecision::Recovery(_) | AuthorityAssignmentDecision::Drain(_) => {
            return Err(format!(
                "assignment {version} recovery checkpoint does not continue through its exact next decision"
            ));
        }
    };
    if audited
        .moved_pin_target()
        .and_then(|target| head.handoff_cut(target))
        != Some(audited.cut())
    {
        return Err(format!(
            "assignment {version} recovery checkpoint is not pinned to its exact next assignment"
        ));
    }
    Ok(audited)
}

/// Select the cut that a recovery replacing `predecessor` resumes from. The authority admits
/// genesis only in the record that still has no Commit.
pub(super) async fn select_recovery_cut(
    authority: &LeaderLeaseStore,
    predecessor: &CheckpointAssignmentFence,
    deadline: tokio::time::Instant,
) -> Result<HandoffCut, String> {
    let head = tokio::time::timeout_at(deadline, authority.cluster_commit_head())
        .await
        .map_err(|_| "recovery checkpoint lookup exceeded the fencing deadline".to_string())?
        .map_err(|error| error.to_string())?;
    let cut = head.cut();
    if let Some(pinned) = head.handoff_cut(predecessor) {
        if *pinned != cut {
            return Err(
                "recovery handoff pin is not the exact latest committed checkpoint head".into(),
            );
        }
    } else if head
        .commit
        .as_ref()
        .is_some_and(|commit| commit.outcome.assignment_fence.as_ref() != Some(predecessor))
    {
        return Err(
            "latest committed cluster checkpoint does not bind the recovery predecessor".into(),
        );
    }
    recovery_origin(&head, predecessor, "assignment recovery authorization")?;
    Ok(cut)
}

/// Require that `inventory`, a superseded assignment's unfinished checkpoint, follows the exact
/// cut the recovery of assignment `version` resumes from.
pub(super) async fn validate_superseded_attempt_follows_cut(
    authority: &LeaderLeaseStore,
    audited_recovery: &AuditedRecoveryCheckpoint,
    inventory: &CheckpointArtifactInventory,
    predecessor: &CheckpointAssignmentFence,
    version: u64,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    let head = tokio::time::timeout_at(deadline, authority.cluster_commit_head())
        .await
        .map_err(|_| "recovery committed-head lookup timed out".to_string())?
        .map_err(|error| error.to_string())?;
    if head.cut() != *audited_recovery.cut() {
        return Err(format!(
            "assignment {version} recovery pin is not the authoritative committed checkpoint head"
        ));
    }
    let origin = recovery_origin(&head, predecessor, "predecessor checkpoint settlement")?;
    if origin.as_ref() != audited_recovery.origin() {
        return Err(format!(
            "assignment {version} recovery checkpoint origin changed during predecessor settlement"
        ));
    }
    let Some(commit) = &head.commit else {
        return Ok(());
    };
    if inventory.deployment_id != commit.index.deployment_id
        || inventory.pipeline_identity != commit.index.pipeline_identity
    {
        return Err(format!(
            "assignment {version} recovery checkpoint and active predecessor artifacts are not one pipeline cut"
        ));
    }
    let recovery_attempt =
        CheckpointAttempt::new(commit.reference.epoch, commit.reference.checkpoint_id);
    if inventory.attempt.relation_to(recovery_attempt) != CheckpointAttemptRelation::Newer {
        return Err(format!(
            "assignment {version} recovery cannot abort checkpoint {} because it does not follow pinned checkpoint {}",
            inventory.attempt.checkpoint_id, commit.reference.checkpoint_id
        ));
    }
    Ok(())
}
