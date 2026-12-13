//! Topology transitions on a store so slow that every audit outlasts a leader renewal.

use super::*;
use crate::cluster::control::TopologyAbortReason;
use object_store::throttle::{ThrottleConfig, ThrottledStore};

const STORE_LATENCY: Duration = Duration::from_millis(250);
const RENEWAL_PERIOD: Duration = Duration::from_secs(2);

/// The same authority through a slow store, while its leader keeps renewing directly.
struct SlowAuthority {
    authority: LeaderLeaseStore,
    renewals: tokio::task::JoinHandle<()>,
}

impl SlowAuthority {
    fn over(authority: &LeaderLeaseStore, lease: &LeaderLease) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            Arc::clone(&authority.store),
            ThrottleConfig {
                wait_delete_per_call: STORE_LATENCY,
                wait_get_per_call: STORE_LATENCY,
                wait_list_per_call: STORE_LATENCY,
                wait_list_with_delimiter_per_call: STORE_LATENCY,
                wait_put_per_call: STORE_LATENCY,
                ..ThrottleConfig::default()
            },
        ));
        let leader = LeaderLeaseStore::new(Arc::clone(&authority.store), 30_000);
        let lease = lease.clone();
        let renewals = tokio::spawn(async move {
            let mut renewal = 10;
            loop {
                tokio::time::sleep(RENEWAL_PERIOD).await;
                leader
                    .renew_exact(&lease.owner, lease.token, renewal)
                    .await
                    .unwrap();
                renewal += 1;
            }
        });
        Self {
            authority: LeaderLeaseStore::new(store, 30_000),
            renewals,
        }
    }

    fn for_fixture(authority: &LeaderLeaseStore, fixture: &mut Fixture) -> Self {
        let slow = Self::over(authority, &fixture.lease);
        fixture.assignments = AssignmentSnapshotStore::new(Arc::clone(&slow.authority.store));
        slow
    }
}

impl Drop for SlowAuthority {
    fn drop(&mut self) {
        self.renewals.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn root_staging_preparation_and_commit_complete_while_the_leader_renews() {
    let authority = store(30_000);
    let mut fixture = fixture(&authority).await;
    let slow = SlowAuthority::for_fixture(&authority, &mut fixture);
    let (fixture, input) = prepared_fixture(&slow.authority, fixture).await;
    let committed = commit(&slow.authority, &fixture, &input).await.unwrap();
    assert_eq!(committed.phase, TopologyAdmissionPhase::Committed);
}

#[tokio::test(start_paused = true)]
async fn recovered_installation_and_release_complete_while_the_leader_renews() {
    let authority = store(30_000);
    let (mut fixture, input) = committed(&authority).await;
    let round = recovery_round(&authority, &fixture, &input, 1).await;
    let slow = SlowAuthority::for_fixture(&authority, &mut fixture);
    for (index, process) in input.processes().iter().enumerate() {
        certify_recovered(
            &slow.authority,
            &fixture,
            &round,
            *process,
            100 + index as u128,
            1,
        )
        .await
        .unwrap();
    }
    let released = terminal(&round, input.checkpoint().epoch);
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(15),
            publish(&slow.authority, &fixture, &released)
        )
        .await
        .unwrap()
        .unwrap(),
        RecordRecoveryReleaseCommitResult::Created(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn replacement_assignment_is_decided_while_the_leader_renews() {
    let authority = store(30_000);
    let survivor = owner(1, 11, 1);
    let LeaseOutcome::Acquired(lease) = authority.begin_new_term(&survivor, 0).await.unwrap()
    else {
        panic!("the empty authority must grant the leader term");
    };
    let decision = assignment_recovery_decision(
        &authority,
        1,
        &[survivor.clone(), owner(2, 22, 1)],
        &[survivor, owner(2, 222, 2)],
        lease.proof(),
        1,
    )
    .await;
    let slow = SlowAuthority::over(&authority, &lease);
    let recorded = tokio::time::timeout(
        Duration::from_secs(15),
        slow.authority
            .record_assignment_recovery_decision(&lease.proof(), decision),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        recorded,
        RecordAssignmentRecoveryDecisionResult::Created(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn committed_restore_audit_is_bounded_in_sequential_round_trips() {
    let authority = store(30_000);
    let (mut fixture, input) = committed(&authority).await;
    let slow = SlowAuthority::for_fixture(&authority, &mut fixture);
    let started = tokio::time::Instant::now();
    reconstruct(&slow.authority, &fixture, input.process())
        .await
        .unwrap();
    let round_trips = started.elapsed().as_millis() / STORE_LATENCY.as_millis();
    assert!(round_trips <= 16, "{round_trips} sequential round trips");
}

#[tokio::test(start_paused = true)]
async fn committed_restore_audit_spans_a_peer_installation_receipt() {
    let authority = store(30_000);
    let (mut fixture, input) = committed(&authority).await;
    let round = recovery_round(&authority, &fixture, &input, 1).await;
    let direct = AssignmentSnapshotStore::new(Arc::clone(&authority.store));
    let slow = SlowAuthority::for_fixture(&authority, &mut fixture);
    let peer = async {
        tokio::time::sleep(STORE_LATENCY * 3).await;
        authority
            .certify_topology_recovery_installation(
                &direct,
                &topology_preparation::processes(&authority),
                &input,
                uuid::Uuid::from_u128(100),
                &round,
                input.checkpoint().epoch,
            )
            .await
            .unwrap()
    };
    let (reconstructed, certified) = tokio::join!(
        reconstruct(&slow.authority, &fixture, input.processes()[1]),
        peer
    );
    assert_eq!(certified.phase, TopologyAdmissionPhase::Activating);
    assert!(reconstructed.unwrap().same_restore_requirements(
        &reconstruct(&authority, &fixture, input.processes()[1])
            .await
            .unwrap()
    ));
}

#[tokio::test(start_paused = true)]
async fn committed_restore_audit_is_fenced_by_a_new_leader_term() {
    let authority = store(30_000);
    let (mut fixture, input) = committed(&authority).await;
    let owner = fixture.lease.owner.clone();
    let slow = SlowAuthority::for_fixture(&authority, &mut fixture);
    let successor = async {
        tokio::time::sleep(STORE_LATENCY * 3).await;
        authority.begin_new_term(&owner, 20).await.unwrap();
    };
    let (reconstructed, ()) = tokio::join!(
        reconstruct(&slow.authority, &fixture, input.process()),
        successor
    );
    assert!(matches!(reconstructed, Err(TopologyError::Fenced)));
}

#[tokio::test]
async fn audited_transition_is_appended_over_renewals_only() {
    let abort = |next: &mut LeaderAuthorityRecord, _| {
        next.abort_topology_preparation(TopologyAbortReason::Requested);
        Ok::<_, LeaseError>(())
    };
    let authority = store(30_000);
    let fixture = fixture(&authority).await;
    let audited = authority.load_record().await.unwrap().unwrap();
    for renewal in 10..12 {
        authority
            .renew_exact(&fixture.lease.owner, fixture.lease.token, renewal)
            .await
            .unwrap();
    }
    let renewed = authority.load_record().await.unwrap().unwrap();
    let appended = authority
        .append_audited_transition(&audited, abort)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(appended.lease.seq, renewed.lease.seq + 1);
    assert_eq!(
        appended.lease.renewal_sequence,
        renewed.lease.renewal_sequence
    );
    assert_eq!(
        authority.load_record().await.unwrap(),
        Some(appended.clone())
    );

    authority
        .record_recovery_fault(owner_recovery_fault_publisher(&fixture.lease.owner), 1)
        .await
        .unwrap();
    let faulted = authority.load_record().await.unwrap();
    assert_eq!(
        authority
            .append_audited_transition(&appended, abort)
            .await
            .unwrap(),
        None
    );
    assert_eq!(authority.load_record().await.unwrap(), faulted);

    let audited = faulted.unwrap();
    authority
        .begin_new_term(&fixture.lease.owner, 20)
        .await
        .unwrap();
    let replaced = authority.load_record().await.unwrap();
    assert_eq!(
        authority
            .append_audited_transition(&audited, abort)
            .await
            .unwrap(),
        None
    );
    assert_eq!(authority.load_record().await.unwrap(), replaced);
}
