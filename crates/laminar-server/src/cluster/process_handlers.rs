//! Every node of a cluster runs the same process function handlers with the same manifests, and reads
//! the state that the others write. A node advertises the digest of its manifests and state format
//! and does not start beside nodes that have another one. A new handler, or a release with another
//! state format, therefore starts only after every node of the old one has stopped.

use laminar_core::cluster::discovery::{NodeInfo, NodeState};

const MANIFESTS_TAG: &str = "laminardb.process-manifests";

pub(super) fn advertise(node: &mut NodeInfo, manifests_sha256: &str) {
    node.metadata
        .tags
        .insert(MANIFESTS_TAG.into(), manifests_sha256.into());
}

/// `peers` are all other configured nodes. Those that already run decide which handlers the cluster
/// has; when none does, all nodes start together and must agree.
pub(super) fn require_shared(local: &NodeInfo, peers: &[NodeInfo]) -> Result<(), String> {
    let cluster_runs = peers.iter().any(|peer| peer.state == NodeState::Active);
    let other = peers.iter().find(|peer| {
        (!cluster_runs || peer.state == NodeState::Active)
            && manifests_sha256(peer) != manifests_sha256(local)
    });
    let Some(peer) = other else {
        return Ok(());
    };
    Err(format!(
        "the process function manifests of this node (digest {}) differ from those of node '{}' \
         (digest {}); every node needs the same handler, manifest and state format, so a new \
         handler, or a release that changes the format, starts only after every node has stopped",
        manifests_sha256(local).unwrap_or("none"),
        peer.name,
        manifests_sha256(peer).unwrap_or("none"),
    ))
}

fn manifests_sha256(node: &NodeInfo) -> Option<&str> {
    node.metadata.tags.get(MANIFESTS_TAG).map(String::as_str)
}

#[cfg(test)]
mod tests {
    use laminar_core::cluster::discovery::{NodeId, NodeMetadata};

    use super::*;

    fn node(id: u64, state: NodeState, digest: Option<&str>) -> NodeInfo {
        let mut node = NodeInfo {
            id: NodeId(id),
            name: format!("node-{id}"),
            rpc_address: String::new(),
            state,
            metadata: NodeMetadata::default(),
            last_heartbeat_ms: 0,
        };
        if let Some(digest) = digest {
            advertise(&mut node, digest);
        }
        node
    }

    #[test]
    fn nodes_that_start_together_need_the_same_handlers() {
        let peers = |second| {
            [
                node(2, NodeState::Joining, Some("old")),
                node(3, NodeState::Joining, second),
            ]
        };
        let starting = node(1, NodeState::Joining, Some("old"));
        assert_eq!(require_shared(&starting, &peers(Some("old"))), Ok(()));
        let error = require_shared(&starting, &peers(Some("new"))).unwrap_err();
        assert!(error.contains("node-3") && error.contains("new"), "{error}");
        assert!(require_shared(&starting, &peers(None)).is_err());
    }

    #[test]
    fn a_running_cluster_decides_which_handlers_a_node_needs() {
        let peers = [
            node(2, NodeState::Active, Some("old")),
            node(3, NodeState::Joining, Some("new")),
        ];
        let restarted = node(1, NodeState::Joining, Some("old"));
        assert_eq!(require_shared(&restarted, &peers), Ok(()));
        let upgraded = node(1, NodeState::Joining, Some("new"));
        let error = require_shared(&upgraded, &peers).unwrap_err();
        assert!(error.contains("node-2"), "{error}");
    }

    #[test]
    fn a_cluster_without_process_functions_is_not_affected() {
        let peers = [node(2, NodeState::Active, None)];
        assert_eq!(
            require_shared(&node(1, NodeState::Joining, None), &peers),
            Ok(())
        );
    }
}
