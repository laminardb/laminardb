//! Every node of a cluster runs a process function with the same handler and manifest, and reads the
//! state that the others write. A node advertises the digest of the manifest and the state format of
//! each function that it offers, and does not start beside a node that offers the function with
//! another one. A new handler, or a release with another state format, therefore starts only after
//! every node of the old one has stopped. A function that only some nodes offer does not run yet.

use std::collections::BTreeMap;

use laminar_core::cluster::discovery::{NodeInfo, NodeState};

/// Followed by the main output of the function.
const MANIFEST_TAG: &str = "laminardb.process-manifest.";
/// Release 0.47.0 advertises one digest over all its functions, and has another state format.
const COMBINED_MANIFESTS_TAG: &str = "laminardb.process-manifests";

/// `manifest_digests` are by the main output of the function.
pub(super) fn advertise(node: &mut NodeInfo, manifest_digests: &BTreeMap<String, String>) {
    let tags = manifest_digests
        .iter()
        .map(|(output, digest)| (format!("{MANIFEST_TAG}{output}"), digest.clone()));
    node.metadata.tags.extend(tags);
}

/// `peers` are all other configured nodes. Those that already run decide which handlers the cluster
/// has; when none does, all nodes start together and must agree.
pub(super) fn require_shared(local: &NodeInfo, peers: &[NodeInfo]) -> Result<(), String> {
    let cluster_runs = peers.iter().any(|peer| peer.state == NodeState::Active);
    let peers = peers
        .iter()
        .filter(|peer| !cluster_runs || peer.state == NodeState::Active);
    let mut offered = local
        .metadata
        .tags
        .iter()
        .filter_map(|(tag, digest)| Some((tag.strip_prefix(MANIFEST_TAG)?, tag, digest)))
        .collect::<Vec<_>>();
    offered.sort_unstable();
    for peer in peers {
        let tags = &peer.metadata.tags;
        if !offered.is_empty() && tags.contains_key(COMBINED_MANIFESTS_TAG) {
            return Err(format!(
                "node '{}' runs process functions in release 0.47.0, whose state format differs; \
                 this release starts only after every node has stopped",
                peer.name
            ));
        }
        for (output, tag, digest) in &offered {
            let Some(other) = tags.get(*tag).filter(|other| other != digest) else {
                continue;
            };
            return Err(format!(
                "process function '{output}' of this node (digest {digest}) differs from that of \
                 node '{}' (digest {other}); every node needs the same handler, manifest and state \
                 format, so a new handler, or a release that changes the format, starts only after \
                 every node has stopped",
                peer.name
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use laminar_core::cluster::discovery::{NodeId, NodeMetadata};

    use super::*;

    /// A node that offers functions, each given by its main output and the digest of its manifest.
    fn node(id: u64, state: NodeState, functions: &[(&str, &str)]) -> NodeInfo {
        let mut node = NodeInfo {
            id: NodeId(id),
            name: format!("node-{id}"),
            rpc_address: String::new(),
            state,
            metadata: NodeMetadata::default(),
            last_heartbeat_ms: 0,
        };
        let digests = functions
            .iter()
            .map(|(output, digest)| ((*output).into(), (*digest).into()));
        advertise(&mut node, &digests.collect());
        node
    }

    #[test]
    fn nodes_that_start_together_need_the_same_handlers() {
        let peers = |second| {
            [
                node(2, NodeState::Joining, &[("activity", "old")]),
                node(3, NodeState::Joining, &[("activity", second)]),
            ]
        };
        let starting = node(1, NodeState::Joining, &[("activity", "old")]);
        assert_eq!(require_shared(&starting, &peers("old")), Ok(()));
        let error = require_shared(&starting, &peers("new")).unwrap_err();
        for part in ["activity", "node-3", "new"] {
            assert!(error.contains(part), "{error}");
        }
    }

    #[test]
    fn a_running_cluster_decides_which_handlers_a_node_needs() {
        let peers = [
            node(2, NodeState::Active, &[("activity", "old")]),
            node(3, NodeState::Joining, &[("activity", "new")]),
        ];
        let restarted = node(1, NodeState::Joining, &[("activity", "old")]);
        assert_eq!(require_shared(&restarted, &peers), Ok(()));
        let upgraded = node(1, NodeState::Joining, &[("activity", "new")]);
        let error = require_shared(&upgraded, &peers).unwrap_err();
        assert!(error.contains("node-2"), "{error}");
    }

    #[test]
    fn nodes_offer_a_new_function_one_after_another() {
        let activity = ("activity", "old");
        let peers = [
            node(2, NodeState::Active, &[activity, ("alerts", "first")]),
            node(3, NodeState::Active, &[activity]),
        ];
        let next = node(1, NodeState::Joining, &[activity, ("alerts", "first")]);
        assert_eq!(require_shared(&next, &peers), Ok(()));
        let without = node(1, NodeState::Joining, &[activity]);
        assert_eq!(require_shared(&without, &peers), Ok(()));
        let divergent = node(1, NodeState::Joining, &[activity, ("alerts", "second")]);
        let error = require_shared(&divergent, &peers).unwrap_err();
        assert!(error.contains("alerts"), "{error}");
    }

    #[test]
    fn a_function_does_not_start_beside_one_of_release_0_47() {
        let mut peer = node(2, NodeState::Active, &[]);
        let tag = (COMBINED_MANIFESTS_TAG.to_owned(), "old".to_owned());
        peer.metadata.tags.extend([tag]);
        let peers = [peer];
        let offering = node(1, NodeState::Joining, &[("activity", "new")]);
        let error = require_shared(&offering, &peers).unwrap_err();
        assert!(error.contains("node-2"), "{error}");
        assert_eq!(
            require_shared(&node(1, NodeState::Joining, &[]), &peers),
            Ok(())
        );
    }
}
