//! A node whose own check refuses a change withdraws it, and the parent topology goes on.

use laminar_core::cluster::control::{
    AssignmentSnapshotStore, TopologyAbortReason, TopologyAdmissionPhase, TopologyAdmissionStatus,
};

use super::*;
use crate::coordinated_recovery::TopologyDriver;

const WITHDRAWN: TopologyAdmissionPhase = TopologyAdmissionPhase::Aborted {
    reason: TopologyAbortReason::Requested,
};

fn sink_into(destination: &str) -> Vec<String> {
    added_sinks::added_sink(&format!(", 'destination' = '{destination}'"))
}

struct Node {
    fixture: Fixture,
    assignments: AssignmentSnapshotStore,
    driver: TopologyDriver,
}

impl Node {
    async fn new() -> Self {
        let (fixture, assignments) = preparation_fixture().await;
        Self {
            fixture,
            assignments,
            driver: TopologyDriver::default(),
        }
    }

    async fn admit(&self, statements: Vec<String>) -> TopologyAdmissionStatus {
        admit_preparation_statements(&self.fixture, &self.assignments, statements).await
    }

    /// Admit the change that adds a sink with a descriptor that this node does not reproduce.
    async fn admit_edited(
        &self,
        edit: impl FnOnce(&mut ClusterTopologyValidation),
    ) -> TopologyAdmissionStatus {
        let db = &self.fixture.db;
        let compiled = db
            .compile_cluster_topology_change(TopologyVersion::BASELINE, &sink_into("any"), None)
            .await
            .unwrap();
        let mut descriptor = compiled.validation;
        edit(&mut descriptor);
        descriptor.compatibility_sha256 = descriptor.descriptor_digest().unwrap();
        let target = compiled.target;
        admit_preparation_descriptor(&self.fixture, &self.assignments, descriptor, target).await
    }

    async fn poll(&mut self) -> Result<(), DbError> {
        let controller = &self.fixture.authority.controller;
        self.driver.poll(&self.fixture.db, controller).await
    }

    /// Poll every second, as the recovery monitor does, until the change has left `Planned`.
    /// Returns its status and how long that took.
    async fn settle(&mut self, change: &TopologyAdmissionStatus) -> (TopologyAdmissionStatus, u64) {
        let started = tokio::time::Instant::now();
        loop {
            let _ = self.poll().await;
            let status = self.status(change).await;
            let elapsed = started.elapsed().as_secs();
            if status.phase != TopologyAdmissionPhase::Planned {
                return (status, elapsed);
            }
            assert!(elapsed < 170, "the change is still open");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn status(&self, change: &TopologyAdmissionStatus) -> TopologyAdmissionStatus {
        let db = &self.fixture.db;
        let status = db.cluster_topology_operation_status(change.operation_id);
        status.await.unwrap().unwrap()
    }

    async fn withdrawal_reason(&self, change: &TopologyAdmissionStatus) -> String {
        let withdrawal = self.fixture.db.cluster_topology_withdrawal(change);
        let withdrawal = withdrawal.await.unwrap().unwrap();
        let process = self.fixture.authority.lease.owner.node;
        assert_eq!(withdrawal.node_id, process.0);
        withdrawal.reason
    }

    async fn assert_parent_goes_on(&mut self) {
        self.poll().await.unwrap();
        let db = &self.fixture.db;
        assert_eq!(db.pending_recovery_fault.load(Ordering::Acquire), 0);
        assert!(!db.topology_cut_hold.load(Ordering::Acquire));
        assert!(db.topology_validation_lock.try_lock().is_ok());
        assert_eq!(DbState::load(&db.state), DbState::Running);
        assert_eq!(self.fixture.effects.load(Ordering::Acquire), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_withdraws_a_change_whose_target_it_cannot_use() {
    let mut node = Node::new().await;
    let admitted = node.admit(sink_into("missing-topic")).await;
    let (status, elapsed) = node.settle(&admitted).await;
    assert_eq!(status.phase, WITHDRAWN);
    assert!((20..=30).contains(&elapsed), "{elapsed}");
    let reason = node.withdrawal_reason(&status).await;
    assert!(
        reason.contains("sink 'added_sink' cannot start") && reason.contains("missing-topic"),
        "{reason}"
    );
    node.assert_parent_goes_on().await;
}

#[tokio::test(start_paused = true)]
async fn a_node_withdraws_a_change_whose_target_never_answers() {
    let mut node = Node::new().await;
    let admitted = node.admit(sink_into("silent-topic")).await;
    let (status, elapsed) = node.settle(&admitted).await;
    assert_eq!(status.phase, WITHDRAWN);
    assert_eq!(elapsed, 30);
    let reason = node.withdrawal_reason(&status).await;
    assert!(reason.contains("did not answer in time"), "{reason}");
    node.assert_parent_goes_on().await;
}

#[tokio::test(start_paused = true)]
async fn a_node_withdraws_a_change_that_it_compiles_differently() {
    let mut node = Node::new().await;
    let admitted = node
        .admit_edited(|descriptor| descriptor.target_pipeline.sha256 = "0".repeat(64))
        .await;
    let (status, _) = node.settle(&admitted).await;
    assert_eq!(status.phase, WITHDRAWN);
    let reason = node.withdrawal_reason(&status).await;
    assert!(reason.contains("divergent candidate"), "{reason}");
    node.assert_parent_goes_on().await;
}

#[tokio::test(start_paused = true)]
async fn a_node_withdraws_a_change_that_it_cannot_compile() {
    let function = "CREATE STREAM activity AS SELECT * FROM laminar_process('events')";
    for (statements, reason) in [
        (sink_into("${UNSET_ON_THIS_NODE}"), "UNSET_ON_THIS_NODE"),
        (vec![function.into()], "no process function"),
    ] {
        let mut node = Node::new().await;
        let admitted = node
            .admit_edited(|descriptor| descriptor.statements = statements)
            .await;
        let (status, elapsed) = node.settle(&admitted).await;
        assert_eq!(status.phase, WITHDRAWN);
        assert!((20..=30).contains(&elapsed), "{elapsed}");
        let withdrawn = node.withdrawal_reason(&status).await;
        assert!(withdrawn.contains(reason), "{withdrawn}");
        node.assert_parent_goes_on().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_target_that_comes_back_in_time_does_not_end_the_change() {
    let mut node = Node::new().await;
    let admitted = node.admit(sink_into("late-topic")).await;
    let started = tokio::time::Instant::now();
    while started.elapsed() < Duration::from_secs(10) {
        let _ = node.poll().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let topics = &node.fixture.restore_validation.topics;
    topics.lock().push("late-topic".into());
    let (status, elapsed) = node.settle(&admitted).await;
    assert_eq!(status.phase, TopologyAdmissionPhase::Preparing);
    assert!(elapsed <= 5, "{elapsed}");
}

#[tokio::test(start_paused = true)]
async fn a_later_change_under_the_same_operation_id_gets_its_own_thirty_seconds() {
    let mut node = Node::new().await;
    let first = node.admit(sink_into("missing-topic")).await;
    node.settle(&first).await;

    let authority = &node.fixture.authority;
    let leases = &authority.lease_store;
    let input = leases.topology_preparation_input(first.operation_id).await;
    let (_, mut plan, target, _) = input.unwrap();
    let proof = authority.lease.proof();
    while leases
        .topology_operation_status(first.operation_id)
        .await
        .unwrap()
        .is_some()
    {
        plan.operation_id = uuid::Uuid::new_v4().try_into().unwrap();
        let admission = leases.admit_topology_plan(&proof, &node.assignments, &plan, &target);
        let filler = match admission.await {
            // The admission that finds the journal full makes room and has to be repeated.
            Err(TopologyError::Contended) => continue,
            admitted => admitted.unwrap(),
        };
        leases
            .abort_topology_plan(&proof, filler.operation_id, &filler.plan)
            .await
            .unwrap();
    }

    let second = node.admit(sink_into("missing-topic")).await;
    assert_eq!(second.operation_id, first.operation_id);
    let (status, elapsed) = node.settle(&second).await;
    assert_eq!(status.phase, WITHDRAWN);
    assert!((20..=30).contains(&elapsed), "{elapsed}");
}

#[tokio::test(start_paused = true)]
async fn a_node_that_cannot_judge_a_change_leaves_it_open() {
    let mut node = Node::new().await;
    let admitted = node.admit(sink_into("missing-topic")).await;
    let planner = Arc::clone(&node.fixture.db);
    let busy = planner.topology_validation_lock.lock().await;
    for _ in 0..60 {
        assert!(matches!(
            node.poll().await,
            Err(DbError::Topology(TopologyError::PlanningBusy))
        ));
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let status = node.status(&admitted).await;
    assert_eq!(status.phase, TopologyAdmissionPhase::Planned);
    drop(busy);
    let (status, elapsed) = node.settle(&admitted).await;
    assert_eq!(status.phase, WITHDRAWN);
    assert!((20..=30).contains(&elapsed), "{elapsed}");
}

#[tokio::test]
async fn a_node_that_certified_a_withdrawn_change_goes_on_without_a_recovery() {
    let mut node = Node::new().await;
    let admitted = node.admit(sink_into("any-topic")).await;
    let topics = &node.fixture.restore_validation.topics;
    topics.lock().push("any-topic".into());
    node.poll().await.unwrap();
    let certified = node.status(&admitted).await;
    assert_eq!(certified.phase, TopologyAdmissionPhase::Preparing);
    let authority = &node.fixture.authority;
    let aborted = authority
        .lease_store
        .abort_topology_plan(
            &authority.lease.proof(),
            admitted.operation_id,
            &admitted.plan,
        )
        .await
        .unwrap();
    assert_eq!(aborted.phase, WITHDRAWN);
    node.assert_parent_goes_on().await;
}
