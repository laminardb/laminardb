use sha2::{Digest as _, Sha256};

use super::*;

#[test]
fn test_node_id_display() {
    assert_eq!(NodeId(42).to_string(), "node-42");
}

#[test]
fn test_node_id_unassigned() {
    assert!(NodeId::UNASSIGNED.is_unassigned());
    assert!(!NodeId(1).is_unassigned());
}

#[test]
fn test_node_state_display() {
    assert_eq!(NodeState::Active.to_string(), "active");
    assert_eq!(NodeState::Suspected.to_string(), "suspected");
    assert_eq!(NodeState::Draining.to_string(), "draining");
}

fn info_with(id: u64, state: NodeState) -> NodeInfo {
    NodeInfo {
        id: NodeId(id),
        name: format!("n{id}"),
        rpc_address: String::new(),
        state,
        metadata: NodeMetadata::default(),
        last_heartbeat_ms: 0,
    }
}

#[test]
fn assignable_includes_only_active_sorted_deduped() {
    let members = vec![
        info_with(5, NodeState::Active),
        info_with(2, NodeState::Joining),
        info_with(3, NodeState::Suspected),
        info_with(4, NodeState::Draining),
        info_with(6, NodeState::Left),
        info_with(1, NodeState::Active),
        info_with(1, NodeState::Active), // dup
    ];
    assert_eq!(assignable_node_ids(&members), vec![NodeId(1), NodeId(5)]);
}

#[test]
fn assignable_drops_unassigned() {
    let mut unassigned = info_with(7, NodeState::Active);
    unassigned.id = NodeId::UNASSIGNED;
    let members = vec![unassigned, info_with(7, NodeState::Active)];
    assert_eq!(assignable_node_ids(&members), vec![NodeId(7)]);
}

#[test]
fn test_node_metadata_default() {
    let meta = NodeMetadata::default();
    assert_eq!(meta.cores, 1);
    assert_eq!(meta.memory_bytes, 0);
    assert!(meta.failure_domain.is_none());
    assert!(meta.tags.is_empty());
}

#[test]
fn test_node_id_serialization() {
    let id = NodeId(123);
    let json = serde_json::to_string(&id).unwrap();
    let back: NodeId = serde_json::from_str(&json).unwrap();
    assert_eq!(id, back);
}

#[test]
fn test_node_info_serialization() {
    let info = NodeInfo {
        id: NodeId(1),
        name: "test-node".into(),
        rpc_address: "127.0.0.1:9000".into(),
        state: NodeState::Active,
        metadata: NodeMetadata::default(),
        last_heartbeat_ms: 1000,
    };
    let json = serde_json::to_string(&info).unwrap();
    let back: NodeInfo = serde_json::from_str(&json).unwrap();
    assert_eq!(back.id, info.id);
    assert_eq!(back.name, "test-node");
}

/// Versions of external formats, which the nodes of a cluster do not agree on among themselves.
const EXTERNAL_FORMATS: [&str; 7] = [
    "ANTHROPIC_VERSION",
    "CGROUP_V1_UNLIMITED",
    "CONFLUENT_MAGIC",
    "FIX50_DICTIONARY_VERSION",
    "MONGODB_8_WIRE_VERSION",
    "NATIVE_FORMAT",
    "PARQUET_MAGIC",
];

fn names_a_format(name: &str) -> bool {
    let numbered = name
        .split("_V")
        .skip(1)
        .any(|rest| rest.starts_with(|first: char| first.is_ascii_digit()));
    let suffixed = ["VERSION", "_ABI", "MAGIC", "_FORMAT"]
        .iter()
        .any(|suffix| name.ends_with(suffix));
    (numbered || suffixed)
        && name != "CLUSTER_PROTOCOL_VERSION"
        && !EXTERNAL_FORMATS.contains(&name)
}

/// Digests of the messages that the nodes of a cluster send each other.
fn wire_schemas() -> Vec<String> {
    ["barrier", "shuffle"]
        .iter()
        .map(|name| {
            let path = format!("{}/proto/{name}.proto", env!("CARGO_MANIFEST_DIR"));
            let schema = std::fs::read_to_string(path).unwrap().replace('\r', "");
            format!("{name}.proto sha256 {:x}", Sha256::digest(schema))
        })
        .collect()
}

/// Format versions declared in the crates whose bytes the nodes of a cluster share.
fn declared_format_versions() -> Vec<String> {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let mut pending = ["core", "db", "connectors", "server"]
        .map(|name| crates.join(format!("laminar-{name}/src")))
        .to_vec();
    let mut versions = Vec::new();
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(
                std::fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
            continue;
        }
        let file = path.strip_prefix(crates).unwrap().display().to_string();
        let file = file.replace('\\', "/");
        if path.extension().is_none_or(|extension| extension != "rs") || file.contains("tests") {
            continue;
        }
        for line in std::fs::read_to_string(&path).unwrap().lines() {
            let Some((_, declaration)) = line.split_once("const ") else {
                continue;
            };
            let Some((name, value)) = declaration.split_once(": ") else {
                continue;
            };
            let Some((_, value)) = value.split_once(" = ") else {
                continue;
            };
            let literal = value.starts_with(|first: char| first.is_ascii_digit() || first == '"')
                || value.contains("b\"");
            if names_a_format(name) && literal {
                versions.push(format!("{file} {name} = {}", value.trim_end_matches(';')));
            }
        }
    }
    versions.sort_unstable();
    versions
}

#[test]
fn changed_formats_are_weighed_against_the_cluster_protocol_version() {
    let recorded = include_str!("shared_formats.txt").replace('\r', "");
    let current = format!(
        "cluster protocol {CLUSTER_PROTOCOL_VERSION}\n{}\n{}\n",
        wire_schemas().join("\n"),
        declared_format_versions().join("\n")
    );
    assert!(
        recorded == current,
        "A shared format changed. Raise CLUSTER_PROTOCOL_VERSION unless nodes of the last release \
         read what this one writes, then record this in shared_formats.txt:\n{current}"
    );
}
