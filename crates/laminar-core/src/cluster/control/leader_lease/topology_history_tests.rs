//! Trimming a journal of finished changes, as a cluster past the record limit holds it.

use super::*;
use crate::cluster::control::{TopologyOperationId, MAX_TOPOLOGY_OPERATIONS};

const FINISHED_CHANGES: u64 = 40;

/// Shift every authority sequence of `operation`, as if it had run that much later.
fn shift_sequences(value: &mut serde_json::Value, by: u64) {
    match value {
        serde_json::Value::Object(fields) => {
            for (name, field) in fields {
                if let (true, Some(sequence)) = (name.ends_with("_sequence"), field.as_u64()) {
                    *field = (sequence + by).into();
                } else {
                    shift_sequences(field, by);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                shift_sequences(item, by);
            }
        }
        _ => {}
    }
}

/// The change after `previous`, which undoes it.
fn next_change(previous: &TopologyAdmissionStatus, sequences: u64) -> TopologyAdmissionStatus {
    let mut encoded = serde_json::to_value(previous).unwrap();
    shift_sequences(&mut encoded, sequences);
    let mut next: TopologyAdmissionStatus = serde_json::from_value(encoded).unwrap();
    next.operation_id =
        TopologyOperationId::try_from(Uuid::from_u128(previous.operation_id.get().as_u128() + 1))
            .unwrap();
    let commit = next.commit.as_mut().unwrap();
    commit.operation_id = next.operation_id;
    commit.parent_version = commit.topology_version;
    commit.topology_version = commit.topology_version.successor().unwrap();
    std::mem::swap(&mut commit.parent_manifest, &mut commit.manifest);
    let cut = next.cut.as_mut().unwrap();
    cut.inventory.attempt.epoch += 1;
    cut.inventory.attempt.checkpoint_id += 1;
    let checkpoint = &mut cut.committed.as_mut().unwrap().checkpoint;
    checkpoint.epoch += 1;
    checkpoint.checkpoint_id += 1;
    next
}

async fn publish(authority: &LeaderLeaseStore, record: &LeaderAuthorityRecord) {
    authority
        .store
        .put(
            &lease_path(record.lease.seq),
            PutPayload::from(encode_authority_record(record).unwrap()),
        )
        .await
        .unwrap();
    authority
        .store
        .put(
            &authority_head_path(),
            PutPayload::from(encode_authority_head_pointer(record.lease.seq).unwrap()),
        )
        .await
        .unwrap();
}

/// Authority whose journal holds `changes` active changes.
async fn long_lived(
    authority: &LeaderLeaseStore,
    changes: u64,
) -> (Fixture, LeaderAuthorityRecord) {
    let fixture = fixture_with_changes(authority, FixtureChange::RemovePipeline).await;
    let (fixture, input) = prepared_fixture(authority, fixture).await;
    commit(authority, &fixture, &input).await.unwrap();
    let input = reconstruct(authority, &fixture, input.process())
        .await
        .unwrap();
    let input = install_all(authority, &fixture, &input).await;
    release(authority, &fixture, &input).await.unwrap();
    let released = authority.load_record().await.unwrap().unwrap();
    let mut lease = released.lease.clone();
    lease.seq *= changes;
    let mut record = released.preserve_with_lease(lease);
    while (record.topology_operations.len() as u64) < changes {
        let next = next_change(
            record.topology_operations.last().unwrap(),
            released.lease.seq,
        );
        record.lease.catalog_manifest = Some(next.commit.as_ref().unwrap().manifest.clone());
        record.topology_operations.push(next);
    }
    record.validate().unwrap();
    publish(authority, &record).await;
    (fixture, record)
}

#[tokio::test]
async fn a_long_journal_forgets_its_oldest_finished_changes() {
    let authority = store(30_000);
    let (fixture, before) = long_lived(&authority, FINISHED_CHANGES).await;
    let retired = authority.retired_topology_generations().await.unwrap();
    assert!(!retired.is_empty());

    authority.forget_topology_operations(None).await.unwrap();

    let after = authority.load_record().await.unwrap().unwrap();
    let forgotten = before.topology_operations.len() - after.topology_operations.len();
    assert!(after.topology_operations.len() <= MAX_TOPOLOGY_OPERATIONS / 4);
    assert_eq!(
        after.topology_operations,
        before.topology_operations[forgotten..]
    );
    let newest_forgotten = &before.topology_operations[forgotten - 1];
    let history = after.topology_history.as_ref().unwrap();
    let commit = newest_forgotten.commit.as_ref().unwrap();
    assert_eq!(history.topology_version, commit.topology_version);
    assert_eq!(history.manifest, commit.manifest);
    assert_eq!(history.authority_sequence, commit.authority_sequence);
    assert_eq!(
        authority
            .cluster_outcome_retention_boundary()
            .await
            .unwrap()
            .replay_before_epoch,
        newest_forgotten
            .cut
            .as_ref()
            .unwrap()
            .inventory
            .attempt
            .epoch
            + 1
    );
    assert_eq!(
        authority.retired_topology_generations().await.unwrap(),
        retired
    );

    authority.forget_topology_operations(None).await.unwrap();
    assert_eq!(authority.load_record().await.unwrap().unwrap(), after);
    authority
        .renew_exact(&fixture.lease.owner, fixture.lease.token, 1)
        .await
        .unwrap();
    assert_eq!(
        authority
            .load_record()
            .await
            .unwrap()
            .unwrap()
            .topology_history,
        after.topology_history
    );
}

#[tokio::test]
async fn a_change_without_room_forgets_finished_changes_below_the_trim_bounds() {
    let authority = store(30_000);
    let (_, before) = long_lived(&authority, 4).await;
    assert!(!before.reaches_topology_trim_bound());
    let participants = (1..1024)
        .find(|participants| {
            before
                .require_topology_operation_capacity(*participants)
                .is_err()
        })
        .unwrap();

    assert!(authority
        .forget_topology_operations(Some(participants))
        .await
        .unwrap());

    let after = authority.load_record().await.unwrap().unwrap();
    assert!(after.topology_operations.len() < before.topology_operations.len());
    after
        .require_topology_operation_capacity(participants)
        .unwrap();
}

#[tokio::test]
async fn a_trim_may_not_change_anything_else() {
    let authority = store(30_000);
    let (_, before) = long_lived(&authority, FINISHED_CHANGES).await;
    authority.forget_topology_operations(None).await.unwrap();
    let trimmed = authority.load_record().await.unwrap().unwrap();
    before.validate_topology_trim(&trimmed).unwrap();

    let invalid: [fn(&mut LeaderAuthorityRecord); 5] = [
        |next| next.topology_history = None,
        |next| next.topology_history.as_mut().unwrap().replay_before_epoch += 1,
        |next| next.version = TOPOLOGY_SUBMISSION_RECORD_VERSION,
        |next| next.recovery_fault_revision += 1,
        |next| {
            next.topology_operations.pop();
        },
    ];
    for (case, change) in invalid.iter().enumerate() {
        let mut next = trimmed.clone();
        change(&mut next);
        assert!(
            before.validate_topology_trim(&next).is_err(),
            "case {case} was accepted"
        );
    }
    let mut reordered = trimmed.clone();
    reordered.topology_operations.swap(0, 1);
    assert!(before.validate_topology_trim(&reordered).is_err());
}

#[tokio::test]
async fn a_change_needs_room_for_its_receipts_and_for_recovery() {
    let authority = store(30_000);
    let (_, record) = long_lived(&authority, FINISHED_CHANGES).await;
    record.require_topology_operation_capacity(3).unwrap();
    let error = record
        .require_topology_operation_capacity(170)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("no room for another topology change"),
        "{error}"
    );
}
