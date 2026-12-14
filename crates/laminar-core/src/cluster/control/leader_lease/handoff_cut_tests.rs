//! Recovery of a cluster that loses a process before it commits its first checkpoint.

use super::*;

async fn acquire_leadership(store: &LeaderLeaseStore, owner: &LeaderLeaseOwner) -> LeaderProof {
    let LeaseOutcome::Acquired(lease) = store
        .acquire_or_renew_current_term_for_test(owner, 0)
        .await
        .unwrap()
    else {
        panic!("an empty authority must grant its first leader term");
    };
    lease.proof()
}

async fn genesis_recovery_decision(
    store: &LeaderLeaseStore,
    predecessor_version: u64,
    predecessor_processes: &[LeaderLeaseOwner],
    target_processes: &[LeaderLeaseOwner],
    proof: &LeaderProof,
) -> AssignmentRecoveryDecision {
    assignment_recovery_decision_from(
        store,
        predecessor_version,
        predecessor_processes,
        target_processes,
        proof.clone(),
        1,
        Some(HandoffCut::Genesis),
    )
    .await
}

#[test]
fn a_handoff_cut_keeps_the_checkpoint_reference_encoding() {
    let checkpoint = handoff_checkpoint(7);
    let encoded = serde_json::to_string(&checkpoint).unwrap();
    let cut = HandoffCut::from(checkpoint);
    assert_eq!(serde_json::to_string(&cut).unwrap(), encoded);
    assert_eq!(serde_json::from_str::<HandoffCut>(&encoded).unwrap(), cut);

    assert_eq!(serde_json::to_string(&HandoffCut::Genesis).unwrap(), "null");
    assert_eq!(
        serde_json::from_str::<HandoffCut>("null").unwrap(),
        HandoffCut::Genesis
    );
    assert!(serde_json::from_str::<HandoffCut>("{}").is_err());
    assert!(
        serde_json::from_str::<CommittedCheckpointRef>("null").is_err(),
        "a binary without genesis recovery must refuse the record"
    );
}

#[tokio::test]
async fn genesis_recovery_fences_the_predecessors_first_commit() {
    let store = store(1_000);
    let survivor = owner(1, 11, 1);
    let failed = owner(2, 22, 1);
    let proof = acquire_leadership(&store, &survivor).await;
    let recovery = genesis_recovery_decision(
        &store,
        1,
        &[survivor.clone(), failed],
        std::slice::from_ref(&survivor),
        &proof,
    )
    .await;
    let unfinished = begin_checkpoint_artifacts(&store, &proof, &recovery.predecessor, 1).await;
    assert!(matches!(
        store
            .record_assignment_recovery_decision(&proof, recovery.clone())
            .await
            .unwrap(),
        RecordAssignmentRecoveryDecisionResult::Created(_)
    ));
    assert_eq!(
        store
            .assignment_handoff_cut(&recovery.target)
            .await
            .unwrap(),
        Some(HandoffCut::Genesis)
    );

    let first_commit = committed_checkpoint(&store, &recovery.predecessor, 1, 1).await;
    let error = store
        .record_cluster_outcome(
            &proof,
            1,
            1,
            recovery.predecessor.clone(),
            CheckpointVerdict::Commit,
            Some(first_commit),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not bind the active assignment handoff target"),
        "{error}"
    );
    store
        .record_cluster_outcome(
            &proof,
            1,
            1,
            recovery.predecessor.clone(),
            CheckpointVerdict::Abort,
            None,
        )
        .await
        .unwrap();
    store
        .finish_cluster_checkpoint_artifact_cleanup(&proof, &unfinished)
        .await
        .unwrap();

    assert!(matches!(
        record_commit(&store, &proof, &recovery.target, 2, 2).await,
        RecordOutcomeResult::Created(_)
    ));
    assert_eq!(
        store
            .assignment_handoff_cut(&recovery.target)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn genesis_recovery_is_refused_after_a_commit() {
    let store = store(1_000);
    let survivor = owner(1, 11, 1);
    let failed = owner(2, 22, 1);
    let proof = acquire_leadership(&store, &survivor).await;
    let recovery = genesis_recovery_decision(
        &store,
        1,
        &[survivor.clone(), failed],
        std::slice::from_ref(&survivor),
        &proof,
    )
    .await;
    record_commit(&store, &proof, &recovery.predecessor, 1, 1).await;

    let error = store
        .record_assignment_recovery_decision(&proof, recovery)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("would discard a committed checkpoint"),
        "{error}"
    );
}

#[tokio::test]
async fn a_second_genesis_recovery_takes_the_pin_over() {
    let store = store(1_000);
    let survivor = owner(1, 11, 1);
    let replacement = owner(2, 222, 2);
    let proof = acquire_leadership(&store, &survivor).await;
    let first = genesis_recovery_decision(
        &store,
        1,
        &[survivor.clone(), owner(2, 22, 1)],
        &[survivor.clone(), replacement.clone()],
        &proof,
    )
    .await;
    store
        .record_assignment_recovery_decision(&proof, first.clone())
        .await
        .unwrap();
    store.materialize_assignment_recovery(2).await.unwrap();

    let second = genesis_recovery_decision(
        &store,
        2,
        &[survivor.clone(), replacement],
        std::slice::from_ref(&survivor),
        &proof,
    )
    .await;
    store
        .record_assignment_recovery_decision(&proof, second.clone())
        .await
        .unwrap();
    assert_eq!(
        store.assignment_handoff_cut(&first.target).await.unwrap(),
        None
    );
    assert_eq!(
        store.assignment_handoff_cut(&second.target).await.unwrap(),
        Some(HandoffCut::Genesis)
    );
}
