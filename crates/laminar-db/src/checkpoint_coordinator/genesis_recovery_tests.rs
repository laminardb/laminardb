use std::sync::Arc;

use laminar_core::checkpoint::{
    CheckpointAssignmentFence, CheckpointAttempt, CheckpointParticipant, LeaderProof,
    ObjectStoreCheckpointStore, PipelineIdentity,
};
use laminar_core::checkpoint_decision::{CheckpointDecisionStore, CheckpointVerdict};
use laminar_core::cluster::control::{
    ClusterController, ClusterKv, InMemoryKv, LeaderLeaseOwner, LeaderLeaseStore, LeaseOutcome,
};
use laminar_core::cluster::discovery::{NodeId, NodeInfo, NodeMetadata, NodeState};
use object_store::memory::InMemory;

use super::{CheckpointConfig, CheckpointCoordinator};

const LEADER: u64 = 1;
const FOLLOWER: u64 = 2;

/// A follower of the assignment that replaced a process lost before the first commit.
struct Fixture {
    follower: CheckpointCoordinator,
    authority: Arc<LeaderLeaseStore>,
    proof: LeaderProof,
    target: CheckpointAssignmentFence,
}

fn assignment(version: u64, owners: &[u64]) -> CheckpointAssignmentFence {
    let participants = owners.iter().map(|&node_id| CheckpointParticipant {
        node_id,
        boot_incarnation: uuid::Uuid::from_u128(node_id.into()),
    });
    CheckpointAssignmentFence::from_owner_map(version, owners, participants.collect()).unwrap()
}

fn leader() -> LeaderLeaseOwner {
    LeaderLeaseOwner {
        node: NodeId(LEADER),
        boot: uuid::Uuid::from_u128(LEADER.into()),
        process_term: 1,
    }
}

impl Fixture {
    async fn new() -> Self {
        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let decisions = Arc::new(CheckpointDecisionStore::new(Arc::clone(&objects)));
        let authority = Arc::new(LeaderLeaseStore::new(Arc::clone(&objects), 1_000));
        let LeaseOutcome::Acquired(lease) = authority.begin_new_term(&leader(), 0).await.unwrap()
        else {
            panic!("an empty authority must grant its first leader term");
        };

        let control: Arc<dyn ClusterKv> = Arc::new(InMemoryKv::new(NodeId(FOLLOWER)));
        let (_members, members) = tokio::sync::watch::channel(vec![NodeInfo {
            id: NodeId(LEADER),
            name: "leader".into(),
            rpc_address: String::new(),
            state: NodeState::Active,
            metadata: NodeMetadata::default(),
            last_heartbeat_ms: 0,
        }]);
        let controller = Arc::new(ClusterController::new_with_recovery_incarnation(
            NodeId(FOLLOWER),
            Arc::clone(&control),
            control,
            None,
            members,
            uuid::Uuid::from_u128(FOLLOWER.into()),
        ));
        controller.set_leader_lease_store(Arc::clone(&authority));
        let target = assignment(2, &[LEADER, FOLLOWER]);
        controller.publish_checkpoint_assignment_fence(Some(target.clone()));

        let store =
            ObjectStoreCheckpointStore::new(objects, "genesis").with_participant_id(FOLLOWER);
        let mut follower =
            CheckpointCoordinator::new(CheckpointConfig::default(), Box::new(store)).unwrap();
        follower
            .bind_durable_decision_store(decisions)
            .await
            .unwrap();
        follower
            .bind_pipeline_identity(PipelineIdentity::empty())
            .unwrap();
        follower.set_assignment_version(target.assignment_version);
        follower.set_cluster_controller(controller);
        Self {
            follower,
            authority,
            proof: lease.proof(),
            target,
        }
    }

    async fn admit_first_checkpoint(&self, assignment: &CheckpointAssignmentFence) {
        self.follower
            .begin_checkpoint_artifacts_until(
                CheckpointAttempt::canonical(1),
                Some(assignment.clone()),
                Some(&self.proof),
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
    }

    async fn assert_genesis_refused(&mut self) {
        let error = self.follower.recover_to_epoch(0).await.unwrap_err();
        assert!(
            error.to_string().contains("checkpoint artifacts remain"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_follower_recovers_genesis_after_the_leader_opened_its_first_sink_epoch() {
    let mut fixture = Fixture::new().await;
    fixture.admit_first_checkpoint(&fixture.target).await;

    assert!(fixture
        .follower
        .recover_to_epoch(0)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn genesis_is_refused_over_the_predecessors_unsettled_checkpoint() {
    let mut fixture = Fixture::new().await;
    fixture
        .admit_first_checkpoint(&assignment(1, &[LEADER, FOLLOWER, 3]))
        .await;

    fixture.assert_genesis_refused().await;
}

#[tokio::test]
async fn genesis_is_refused_until_an_aborted_checkpoint_is_cleaned_up() {
    let mut fixture = Fixture::new().await;
    fixture.admit_first_checkpoint(&fixture.target).await;
    fixture
        .authority
        .record_cluster_outcome(
            &fixture.proof,
            1,
            1,
            fixture.target.clone(),
            CheckpointVerdict::Abort,
            None,
        )
        .await
        .unwrap();

    fixture.assert_genesis_refused().await;
}

#[tokio::test]
async fn genesis_is_refused_over_a_checkpoint_opened_in_an_earlier_leader_term() {
    let mut fixture = Fixture::new().await;
    fixture.admit_first_checkpoint(&fixture.target).await;
    let outcome = fixture
        .authority
        .begin_new_term(&leader(), 1)
        .await
        .unwrap();
    assert!(matches!(outcome, LeaseOutcome::Acquired(lease) if lease.proof() != fixture.proof));

    fixture.assert_genesis_refused().await;
}
