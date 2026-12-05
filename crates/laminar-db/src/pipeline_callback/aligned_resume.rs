//! The shuffle resume gate a checkpoint holds after its local capture, and the coordinated
//! recovery stop that ends it early.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use laminar_core::checkpoint::{CheckpointAttempt, CheckpointAttemptRelation};
use laminar_core::cluster::control::{
    BarrierAnnouncement, CheckpointAssignmentFence, ClusterController, Phase,
};
use tokio_util::sync::CancellationToken;

use super::{CertifiedCheckpointAttempt, ConnectorPipelineCallback};

/// How soon a gate parked by a graceful stop notices a recovery that claims the lifecycle later.
const RECOVERY_CLAIM_RECHECK: Duration = Duration::from_millis(100);

/// Coordinated recovery's hold on one runtime generation.
pub(crate) struct RecoveryLifecycle {
    /// Set only while the recovery monitor owns a lifecycle operation under a published round.
    /// At that point predecessor checkpoint authority is fenced and its pending tails are stale.
    pub(super) active: Arc<AtomicBool>,
    /// This generation's stop, which a recovery stop cancels.
    runtime_shutdown: CancellationToken,
}

impl RecoveryLifecycle {
    pub(crate) fn new(active: Arc<AtomicBool>, runtime_shutdown: CancellationToken) -> Self {
        Self {
            active,
            runtime_shutdown,
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    /// Resolves once coordinated recovery stops the runtime. Any other stop leaves it pending, so
    /// a graceful stop does not fault a healthy checkpoint.
    async fn stop_requested(&self) {
        self.runtime_shutdown.cancelled().await;
        // A recovery that claims the lifecycle after a graceful stop finds the token already
        // cancelled, so nothing would wake this. The gate's attempt deadline ends the loop.
        while !self.is_active() {
            tokio::time::sleep(RECOVERY_CLAIM_RECHECK).await;
        }
    }
}

/// What the shuffle resume gate observes.
pub(super) struct ResumeGate<'a> {
    pub(super) controller: &'a ClusterController,
    pub(super) recovery: &'a RecoveryLifecycle,
}

impl ConnectorPipelineCallback {
    pub(super) fn resume_gate<'a>(&'a self, controller: &'a ClusterController) -> ResumeGate<'a> {
        ResumeGate {
            controller,
            recovery: &self.recovery_lifecycle,
        }
    }

    /// Whether `announcement` releases the shuffle resume gate of the awaited attempt.
    pub(super) fn releases_aligned_resume(
        announcement: &BarrierAnnouncement,
        identity: &CertifiedCheckpointAttempt,
        assignment_fence: &CheckpointAssignmentFence,
    ) -> bool {
        let candidate = CheckpointAttempt::new(announcement.epoch, announcement.checkpoint_id);
        match candidate.relation_to(identity.attempt) {
            CheckpointAttemptRelation::Newer => match announcement.phase {
                Phase::Aligned => announcement
                    .assignment_fence
                    .as_ref()
                    .zip(announcement.leader_proof.as_ref())
                    .is_some_and(|(fence, proof)| {
                        fence.is_canonical()
                            && proof.is_canonical()
                            && fence.participant_incarnation(proof.owner.node_id)
                                == Some(proof.owner.boot_id)
                    }),
                Phase::Commit | Phase::Abort => true,
                // The leader prepares a newer attempt only once this one is aligned or durably
                // aborted. The merged hint keeps only the newest attempt, so a busy follower can
                // miss this one's Aligned or terminal phase entirely.
                Phase::Prepare => {
                    announcement.leader_proof.as_ref() == Some(&identity.leader_proof)
                        && announcement.assignment_fence.as_ref() == Some(assignment_fence)
                }
            },
            CheckpointAttemptRelation::Exact => match announcement.phase {
                // A successor may abort an old leader's attempt. The terminal record
                // only wakes the follower; durable outcome validation owns rollback.
                Phase::Abort => announcement.flags == identity.flags,
                Phase::Aligned => {
                    announcement.flags == identity.flags
                        && announcement.assignment_fence.as_ref() == Some(assignment_fence)
                        && announcement.leader_proof.as_ref() == Some(&identity.leader_proof)
                }
                Phase::Commit => {
                    announcement.flags == identity.flags
                        && announcement.assignment_fence.as_ref() == Some(assignment_fence)
                }
                Phase::Prepare => false,
            },
            CheckpointAttemptRelation::Older | CheckpointAttemptRelation::Conflict => false,
        }
    }

    pub(super) async fn wait_for_aligned_resume(
        has_cluster_shuffle: bool,
        controller: &ClusterController,
        identity: CertifiedCheckpointAttempt,
        assignment_fence: &CheckpointAssignmentFence,
        prepared_wait_timeout: std::time::Duration,
    ) -> Result<(), String> {
        use tokio::time::Instant;

        // The gate must outlast the leader's quorum wait: a slow-but-successful alignment that lands
        // `Aligned` AFTER the follower resumes would let epoch-N+1 shuffle rows cross a peer's
        // closed epoch-N channel while that peer is still capturing. Derive the gate from
        // the durable-Prepared wait so the gate can never expire first (CL-6).
        let resume_gate_timeout = std::time::Duration::from_secs(10)
            .max(prepared_wait_timeout + std::time::Duration::from_secs(5));
        let resume_gate_deadline = Instant::now() + resume_gate_timeout;

        if !has_cluster_shuffle {
            return Ok(());
        }
        if !assignment_fence.is_canonical()
            || assignment_fence.digest() != identity.assignment_digest
        {
            return Err(format!(
                "[LDB-6055] refusing shuffle resume for checkpoint {} epoch {} with a mismatched \
                 assignment certificate",
                identity.attempt.checkpoint_id, identity.attempt.epoch
            ));
        }
        let released = controller
            .wait_for_barrier(
                |a| Self::releases_aligned_resume(a, &identity, assignment_fence),
                resume_gate_timeout,
            )
            .await
            .map_err(|error| {
                format!(
                    "aligned resume gate observation failed for checkpoint {} epoch {}; pipeline \
                     remains fenced: {error}",
                    identity.attempt.checkpoint_id, identity.attempt.epoch
                )
            })?;
        let Some(released) = released else {
            return Err(format!(
                "aligned resume gate timed out for checkpoint {} epoch {}; pipeline remains fenced",
                identity.attempt.checkpoint_id, identity.attempt.epoch
            ));
        };

        if released.epoch == identity.attempt.epoch
            && released.checkpoint_id == identity.attempt.checkpoint_id
            && matches!(released.phase, Phase::Commit | Phase::Abort)
        {
            let remaining = resume_gate_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "checkpoint {} epoch {} exhausted its shuffle resume deadline before the \
                     terminal outcome could be verified",
                    identity.attempt.checkpoint_id, identity.attempt.epoch
                ));
            }
            crate::checkpoint_coordinator::CheckpointCoordinator::await_follower_decision(
                controller,
                identity.attempt.epoch,
                identity.attempt.checkpoint_id,
                assignment_fence,
                &identity.leader_proof,
                remaining,
            )
            .await
            .map_err(|error| {
                format!(
                    "shuffle resume for checkpoint {} epoch {} could not verify its immutable \
                     terminal outcome: {error}",
                    identity.attempt.checkpoint_id, identity.attempt.epoch
                )
            })?;
        } else if CheckpointAttempt::new(released.epoch, released.checkpoint_id)
            .relation_to(identity.attempt)
            == CheckpointAttemptRelation::Newer
            && matches!(released.phase, Phase::Commit | Phase::Abort)
        {
            Self::wait_for_newer_terminal_outcome(
                controller,
                CheckpointAttempt::new(released.epoch, released.checkpoint_id),
                resume_gate_deadline,
            )
            .await?;
        } else if CheckpointAttempt::new(released.epoch, released.checkpoint_id)
            .relation_to(identity.attempt)
            == CheckpointAttemptRelation::Newer
            && released.phase == Phase::Aligned
        {
            let successor_fence = released.assignment_fence.as_ref().ok_or_else(|| {
                "newer Aligned announcement lost its assignment certificate".to_string()
            })?;
            let successor_proof = released
                .leader_proof
                .as_ref()
                .ok_or_else(|| "newer Aligned announcement lost its leader proof".to_string())?;
            if !successor_fence.contains(controller.instance_id().0) {
                return Err(format!(
                    "newer checkpoint epoch {} excludes this process from its certified \
                     assignment; the old pipeline remains fenced",
                    released.epoch
                ));
            }
            let remaining = resume_gate_deadline.saturating_duration_since(Instant::now());
            let certified = tokio::time::timeout(
                remaining,
                controller.checkpoint_assignment_fence_for_leader(
                    successor_fence.assignment_version,
                    successor_proof,
                ),
            )
            .await
            .map_err(|_| {
                format!(
                    "newer checkpoint epoch {} exhausted its shuffle resume deadline while \
                     certifying assignment {}",
                    released.epoch, successor_fence.assignment_version
                )
            })?;
            if certified.as_ref() != Some(successor_fence) {
                return Err(format!(
                    "newer checkpoint epoch {} has no locally certified assignment {}; the old \
                     pipeline remains fenced",
                    released.epoch, successor_fence.assignment_version
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn wait_for_aligned_resume_until(
        has_shuffle: bool,
        gate: ResumeGate<'_>,
        identity: CertifiedCheckpointAttempt,
        assignment_fence: &CheckpointAssignmentFence,
        attempt_deadline: tokio::time::Instant,
    ) -> Result<(), String> {
        let attempt = identity.attempt;
        let remaining_attempt =
            attempt_deadline.saturating_duration_since(tokio::time::Instant::now());
        let resumed = tokio::time::timeout_at(
            attempt_deadline,
            Self::wait_for_aligned_resume(
                has_shuffle,
                gate.controller,
                identity,
                assignment_fence,
                remaining_attempt,
            ),
        );
        tokio::select! {
            biased;
            resumed = resumed => resumed.map_err(|_| {
                format!(
                    "checkpoint {} epoch {} exhausted its end-to-end deadline while waiting for aligned resume",
                    attempt.checkpoint_id, attempt.epoch
                )
            })?,
            // Recovery restores every participant from a committed cut, so the outcome this gate
            // waits for no longer decides anything.
            () = gate.recovery.stop_requested() => Err(format!(
                "coordinated recovery stopped the pipeline while checkpoint {} epoch {} waited \
                 for aligned resume; pipeline remains fenced",
                attempt.checkpoint_id, attempt.epoch
            )),
        }
    }
}
