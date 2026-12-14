use laminar_core::checkpoint_decision::CheckpointDecisionStore;

use super::inventory::load_remaining_manifests;
use super::{
    delete_retired_data, delete_retired_manifests, live_chunk_inventory, load_live_manifests,
    CheckpointStore, CommittedCheckpointRef, DbError,
};

const MAX_SUPERSEDED_CHECKPOINTS_PER_CLEANUP: usize = 64;

/// Delete the checkpoints before `protected` that the cleanup cursor cannot reach. It stops at the
/// newest migration's checkpoint, so that one and those before it stay behind once another
/// migration commits.
pub(in crate::checkpoint_coordinator) async fn delete_superseded_checkpoints(
    store: &dyn CheckpointStore,
    decisions: &CheckpointDecisionStore,
    protected: &CommittedCheckpointRef,
    migration: Option<&CommittedCheckpointRef>,
) -> Result<(), DbError> {
    let mut superseded = decisions
        .stored_checkpoints_before(protected.epoch, MAX_SUPERSEDED_CHECKPOINTS_PER_CLEANUP)
        .await
        .map_err(|error| DbError::Checkpoint(format!("list superseded checkpoints: {error}")))?;
    superseded.retain(|stored| Some(stored) != migration);
    if superseded.is_empty() {
        return Ok(());
    }
    let (_, manifests) = load_live_manifests(store, decisions, protected, migration).await?;
    let live = live_chunk_inventory(&manifests);
    for stored in &superseded {
        if let Some(index) = decisions
            .load_stored_checkpoint(stored)
            .await
            .map_err(|error| DbError::Checkpoint(format!("load superseded checkpoint: {error}")))?
        {
            let manifests = load_remaining_manifests(store, &index).await?;
            delete_retired_data(store, &manifests, &live).await?;
            let participant_ids = index
                .participants
                .iter()
                .map(|participant| participant.participant_id)
                .collect::<Vec<_>>();
            delete_retired_manifests(store, index.checkpoint_id, &participant_ids).await?;
        }
        decisions
            .delete_committed_checkpoint(stored)
            .await
            .map_err(|error| {
                DbError::Checkpoint(format!("delete superseded checkpoint index: {error}"))
            })?;
    }
    tracing::debug!(
        deleted = superseded.len(),
        before_epoch = protected.epoch,
        "deleted superseded checkpoints"
    );
    Ok(())
}
