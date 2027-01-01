use super::super::topology_withdrawal::withdrawal_path;
use super::topology_preparation::{certify, identity, prepare_all, processes, two_process_fixture};
use super::*;
use crate::cluster::control::topology::{
    TopologyAbortReason, TopologyAdmissionPhase, TopologyAdmissionPlan, TopologyAdmissionStatus,
    TopologyError, TopologyWithdrawal,
};
use crate::cluster::control::LocalProcessAuthorityIdentity;

const REASON: &str = "sink 'orders' cannot start: password authentication failed";

struct Change {
    authority: LeaderLeaseStore,
    lease: LeaderLease,
    assignments: AssignmentSnapshotStore,
    plan: TopologyAdmissionPlan,
    target: CatalogManifest,
    admitted: TopologyAdmissionStatus,
}

impl Change {
    async fn admitted() -> Self {
        Self::admitted_by(store(30_000)).await
    }

    async fn admitted_by(authority: LeaderLeaseStore) -> Self {
        let (lease, assignments, plan, target) = two_process_fixture(&authority).await;
        let admitted = authority
            .admit_topology_plan(&lease.proof(), &assignments, &plan, &target)
            .await
            .unwrap();
        Self {
            authority,
            lease,
            assignments,
            plan,
            target,
            admitted,
        }
    }

    async fn process(&self, index: usize) -> LocalProcessAuthorityIdentity {
        identity(&self.authority, self.plan.assignment.participants[index]).await
    }

    async fn withdraw(
        &self,
        process: LocalProcessAuthorityIdentity,
        reason: &str,
    ) -> Result<TopologyAdmissionStatus, TopologyError> {
        self.authority
            .withdraw_topology_plan(
                &self.assignments,
                &processes(&self.authority),
                self.plan.operation_id,
                &self.admitted.plan,
                process,
                reason,
            )
            .await
    }

    async fn status(&self) -> TopologyAdmissionStatus {
        self.authority
            .topology_operation_status(self.plan.operation_id)
            .await
            .unwrap()
            .unwrap()
    }
}

#[tokio::test]
async fn a_process_withdraws_a_change_that_it_cannot_make() {
    let mut change = Change::admitted().await;
    let withdrawn = change
        .withdraw(change.process(1).await, REASON)
        .await
        .unwrap();
    assert_eq!(
        withdrawn.phase,
        TopologyAdmissionPhase::Aborted {
            reason: TopologyAbortReason::Requested
        }
    );
    assert_eq!(change.status().await, withdrawn);
    assert_eq!(
        change
            .authority
            .topology_withdrawal(&withdrawn)
            .await
            .unwrap(),
        Some(TopologyWithdrawal {
            node_id: 2,
            reason: REASON.into()
        })
    );

    let late = change.withdraw(change.process(0).await, "late").await;
    assert_eq!(late.unwrap(), withdrawn);
    let kept = change.authority.topology_withdrawal(&withdrawn).await;
    assert_eq!(kept.unwrap().unwrap().node_id, 2);

    let mut same_id = withdrawn.clone();
    same_id.admitted_sequence += 1;
    let other = change.authority.topology_withdrawal(&same_id).await;
    assert_eq!(other.unwrap(), None);

    change.plan.operation_id = Uuid::from_u128(4_711).try_into().unwrap();
    let next = change
        .authority
        .admit_topology_plan(
            &change.lease.proof(),
            &change.assignments,
            &change.plan,
            &change.target,
        )
        .await
        .unwrap();
    assert_eq!(next.phase, TopologyAdmissionPhase::Planned);
}

#[tokio::test]
async fn a_long_reason_is_cut_between_characters() {
    let change = Change::admitted().await;
    let withdrawn = change
        .withdraw(change.process(1).await, &"€".repeat(2_000))
        .await
        .unwrap();
    let stored = change.authority.topology_withdrawal(&withdrawn).await;
    assert_eq!(stored.unwrap().unwrap().reason, "€".repeat(1_365));
}

#[tokio::test(start_paused = true)]
async fn a_reason_that_cannot_be_written_delays_the_withdrawal_only_once() {
    let same_change = Change::admitted().await.admitted;
    let (stalling, authority) = blocking_store_at(30_000, withdrawal_path(&same_change));
    let change = Change::admitted_by(Arc::into_inner(authority).unwrap()).await;
    let process = change.process(1).await;

    let certified_meanwhile = async {
        stalling.entered.acquire().await.unwrap().forget();
        certify(
            &change.authority,
            &change.assignments,
            &change.plan,
            &change.admitted,
            change.plan.assignment.participants[0],
        )
        .await
    };
    let started = tokio::time::Instant::now();
    let (withdrawn, _) = tokio::join!(change.withdraw(process, REASON), certified_meanwhile);
    let withdrawn = withdrawn.unwrap();
    assert_eq!(
        withdrawn.phase,
        TopologyAdmissionPhase::Aborted {
            reason: TopologyAbortReason::Requested
        }
    );
    assert_eq!(started.elapsed().as_secs(), 5);
    let stored = change.authority.topology_withdrawal(&withdrawn).await;
    assert_eq!(stored.unwrap(), None);
}

#[tokio::test]
async fn only_a_live_process_of_the_admitted_roster_withdraws_the_admitted_plan() {
    let mut change = Change::admitted().await;
    let process = change.process(1).await;

    let mut stranger = process;
    stranger.participant.node_id = 3;
    let mut restarted = process;
    restarted.participant.boot_incarnation = Uuid::from_u128(23);
    let mut expired = process;
    expired.process_term += 1;
    for stale in [stranger, restarted, expired] {
        assert!(matches!(
            change.withdraw(stale, REASON).await,
            Err(TopologyError::Fenced)
        ));
    }

    let admitted = change.admitted.clone();
    change.admitted.plan.sha256 = "0".repeat(64);
    assert!(matches!(
        change.withdraw(process, REASON).await,
        Err(TopologyError::Conflict(_))
    ));
    assert_eq!(change.status().await, admitted);
}

#[tokio::test]
async fn a_process_that_certified_a_change_cannot_withdraw_it() {
    let change = Change::admitted().await;
    let process = change.process(1).await;
    let prepared = prepare_all(
        &change.authority,
        &change.assignments,
        &change.plan,
        &change.admitted,
    )
    .await;
    assert!(matches!(
        change.withdraw(process, REASON).await,
        Err(TopologyError::Conflict(_))
    ));

    let inventory =
        checkpoint_artifact_inventory(&change.authority, &change.plan.assignment, 1).await;
    let quiescing = change
        .authority
        .begin_topology_checkpoint_cut(
            &change.lease.proof(),
            &change.assignments,
            &processes(&change.authority),
            change.plan.operation_id,
            &prepared.plan,
            inventory,
        )
        .await
        .unwrap();
    assert_eq!(quiescing.phase, TopologyAdmissionPhase::Quiescing);
    assert!(matches!(
        change.withdraw(process, REASON).await,
        Err(TopologyError::Conflict(_))
    ));
    assert_eq!(change.status().await, quiescing);
}

#[tokio::test]
async fn a_new_leader_has_already_ended_the_change() {
    let change = Change::admitted().await;
    change
        .authority
        .begin_new_term(&change.lease.owner, 1)
        .await
        .unwrap();
    let ended = change
        .withdraw(change.process(1).await, REASON)
        .await
        .unwrap();
    assert_eq!(
        ended.phase,
        TopologyAdmissionPhase::Aborted {
            reason: TopologyAbortReason::LeaderChanged
        }
    );
    let stored = change.authority.topology_withdrawal(&ended).await;
    assert_eq!(stored.unwrap(), None);
}
