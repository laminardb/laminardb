//! A cold-started cluster's first successor waits, for a bounded time, for predecessor nodes that
//! are discovered but still joining.
//!
//! After every process restarts, the leader authorizes a successor from the last committed cut as
//! soon as it seals the catalog. Its peers turn `Active` only after they replay that catalog, and
//! gossip carries the change a moment later. A successor authorized in that gap names the leader
//! alone, and the rotation that then gives the peers vnodes costs a second recovery round.
//!
//! A newly formed cluster has the same gap, but its joining peers run the very processes the
//! initial assignment names. A successor without them must first take over their process leases,
//! which they keep renewing: the attempt fails after a full lease TTL, having closed the leader's
//! shuffle. A shuffle that already held the initial assignment reopens only at a higher version,
//! which a cluster whose processes are all live never publishes, so the cluster never forms.

use std::time::Duration;

use laminar_core::cluster::control::{
    AssignmentSnapshotStore, CheckpointParticipant, ClusterController,
};
use laminar_core::state::NodeId;
use tokio::time::Instant;
use tracing::debug;

/// Long enough for a restarted peer to replay the sealed catalog and gossip `Active`; a peer stuck
/// joining holds the first successor back no longer than this.
pub(super) const JOINING_PREDECESSOR_WAIT: Duration = Duration::from_secs(10);

/// Whether this round should leave the successor for a later one: before `deadline`, a predecessor
/// node is still joining, and either no predecessor process survives or that node's own does. A
/// process survives as placement judges it, by its current process lease. An unreadable head,
/// incarnation roster or lease leaves placement as it would be without the wait.
pub(super) async fn holds_successor(
    deadline: Instant,
    controller: &ClusterController,
    store: &AssignmentSnapshotStore,
) -> bool {
    if Instant::now() >= deadline {
        return false;
    }
    let joining = controller.joining_instances();
    if joining.is_empty() {
        return false;
    }
    let Ok(Ok(Some(current))) = tokio::time::timeout_at(deadline, store.load()).await else {
        return false;
    };
    let predecessor_ids: Vec<u64> = current
        .participants
        .iter()
        .map(|participant| participant.node_id)
        .collect();
    let Ok(Ok(mut registered)) = tokio::time::timeout_at(
        deadline,
        controller.available_recovery_participant_incarnations(&predecessor_ids),
    )
    .await
    else {
        return false;
    };
    // Only a predecessor's own incarnation can survive; a node that registered again carries a new one.
    registered.retain(|participant| current.participants.contains(participant));
    let Ok(surviving) = super::leased_processes(controller, registered, deadline).await else {
        return false;
    };
    if !awaits_joining_predecessor(&current.participants, &surviving, &joining) {
        return false;
    }
    debug!(
        version = current.version,
        ?joining,
        "successor waits for predecessor nodes still joining"
    );
    true
}

fn awaits_joining_predecessor(
    predecessor: &[CheckpointParticipant],
    surviving: &[CheckpointParticipant],
    joining: &[NodeId],
) -> bool {
    let any_survives = predecessor
        .iter()
        .any(|participant| surviving.contains(participant));
    predecessor
        .iter()
        .filter(|participant| joining.contains(&NodeId(participant.node_id)))
        .any(|participant| !any_survives || surviving.contains(participant))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use laminar_core::cluster::control::{AssignmentSnapshot, ClusterKv, InMemoryKv};
    use laminar_core::cluster::discovery::NodeState;
    use uuid::Uuid;

    use super::super::tests::{install_test_process_authority, member, store};
    use super::*;

    fn process(node_id: u64) -> CheckpointParticipant {
        CheckpointParticipant {
            node_id,
            boot_incarnation: Uuid::new_v4(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_restart_holds_the_successor_until_predecessor_nodes_turn_active_or_the_wait_ends(
    ) {
        let store = store();
        let predecessor = AssignmentSnapshot::empty()
            .next_for_participants(
                BTreeMap::from([(0, NodeId(1)), (1, NodeId(2)), (2, NodeId(3))]),
                vec![process(1), process(2), process(3)],
            )
            .unwrap();
        store.save_if_absent(&predecessor).await.unwrap();
        let kv: Arc<dyn ClusterKv> = Arc::new(InMemoryKv::new(NodeId(3)));
        let (members, members_rx) = tokio::sync::watch::channel(vec![
            member(NodeId(1), NodeState::Joining),
            member(NodeId(2), NodeState::Active),
        ]);
        let restarted_leader = ClusterController::new_with_recovery_incarnation(
            NodeId(3),
            Arc::clone(&kv),
            kv,
            None,
            members_rx,
            Uuid::new_v4(),
        );
        let deadline = Instant::now() + JOINING_PREDECESSOR_WAIT;
        assert!(holds_successor(deadline, &restarted_leader, &store).await);

        members.send_replace(vec![
            member(NodeId(1), NodeState::Active),
            member(NodeId(2), NodeState::Active),
        ]);
        assert!(!holds_successor(deadline, &restarted_leader, &store).await);

        members.send_replace(vec![
            member(NodeId(1), NodeState::Joining),
            member(NodeId(2), NodeState::Active),
        ]);
        tokio::time::advance(JOINING_PREDECESSOR_WAIT).await;
        assert!(!holds_successor(deadline, &restarted_leader, &store).await);
    }

    /// A leader beside predecessor node 1, which is joining, and predecessor node 2, which gossip
    /// has not discovered. Node 2's `registered` incarnation is in the roster while `lease_owner`
    /// holds node 2's process lease.
    async fn leader_beside_undiscovered_node(
        registered: CheckpointParticipant,
        lease_owner: CheckpointParticipant,
    ) -> (Arc<ClusterController>, AssignmentSnapshotStore, Instant) {
        let store = store();
        let predecessor = AssignmentSnapshot::empty()
            .next_for_participants(
                BTreeMap::from([(0, NodeId(1)), (1, NodeId(2)), (2, NodeId(3))]),
                vec![process(1), registered, process(3)],
            )
            .unwrap();
        store.save_if_absent(&predecessor).await.unwrap();
        let kv = Arc::new(InMemoryKv::new(NodeId(3)));
        kv.seed(
            NodeId(2),
            "control:recovery-incarnation",
            registered.boot_incarnation.to_string(),
        );
        let (_members, members_rx) =
            tokio::sync::watch::channel(vec![member(NodeId(1), NodeState::Joining)]);
        let leader = Arc::new(ClusterController::new_with_recovery_incarnation(
            NodeId(3),
            kv.clone(),
            kv,
            None,
            members_rx,
            Uuid::new_v4(),
        ));
        install_test_process_authority(&leader, &[lease_owner]).await;
        (leader, store, Instant::now() + JOINING_PREDECESSOR_WAIT)
    }

    #[tokio::test]
    async fn a_stale_predecessor_registration_does_not_end_the_hold() {
        let undiscovered = process(2);
        let restarted = process(2);
        let (leader, store, deadline) =
            leader_beside_undiscovered_node(undiscovered, restarted).await;
        assert!(holds_successor(deadline, &leader, &store).await);

        let (leader, store, deadline) =
            leader_beside_undiscovered_node(undiscovered, undiscovered).await;
        assert!(
            !holds_successor(deadline, &leader, &store).await,
            "a predecessor process that still holds its lease survives"
        );
    }

    #[test]
    fn a_new_cluster_holds_the_successor_for_a_joining_peer_whose_process_survives() {
        let predecessor = [process(1), process(2), process(3)];
        assert!(
            awaits_joining_predecessor(
                &predecessor,
                &[predecessor[0], predecessor[1], predecessor[2]],
                &[NodeId(1)],
            ),
            "a successor without the joining peer would have to take over a lease it renews"
        );
    }

    #[test]
    fn a_surviving_predecessor_process_keeps_failed_owner_recovery_prompt() {
        let predecessor = [process(1), process(2), process(3)];
        assert!(!awaits_joining_predecessor(
            &predecessor,
            &[predecessor[0], predecessor[1]],
            &[NodeId(3)],
        ));
    }

    #[test]
    fn a_joining_node_outside_the_predecessor_roster_is_not_awaited() {
        let predecessor = [process(1), process(2)];
        assert!(!awaits_joining_predecessor(&predecessor, &[], &[NodeId(4)]));
    }
}
