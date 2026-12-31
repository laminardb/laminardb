//! Three-node `kill -9` rounds shared by soak legs. Each round kills the observed leader (every
//! `NODES`th round) or a follower while it is paused inside a checkpoint, requires the survivors
//! to commit, then restarts it and requires it to rejoin and commit again. A per-node counter
//! metric must grow on every node before the first kill, on each restarted node after it rejoins,
//! and on every node through the steady phase, so a run in which one node does all the work fails.
//!
//! Every wait also calls the leg's `live` check, which panics when the leg's own input or oracle
//! thread has stopped.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::paused_leader::{PauseGate, RoundFault};
use super::{
    assert_running_nodes, cluster_key_group_count, cluster_node_config,
    configured_cluster_checkpoint_timeout, custom_s3_endpoint_configured, env_u64,
    has_full_membership, observed_leader, recovery_ceiling, remaining_progress_window,
    select_follower_victim, validate_checkpoint_liveness, wait_for,
    wait_for_converged_durable_checkpoint, DurableCheckpointStatus, JoinDelivery, Node,
    ResolvedExecutable, BASE_PORT, NODES,
};

/// Grows on every node that commits checkpoints.
#[cfg(any(
    feature = "rabbitmq",
    feature = "ibmmq",
    feature = "mongodb-cdc",
    feature = "nats",
    feature = "postgres-cdc",
    feature = "delta-lake-s3"
))]
pub(super) const CHECKPOINTS_COMPLETED: &str = "laminardb_checkpoints_completed_total";
/// Grows only on the nodes that read the source.
pub(super) const EVENTS_INGESTED: &str = "laminardb_events_ingested_total";

/// Add every node that has read the source since it last started.
#[cfg(any(
    feature = "rabbitmq",
    feature = "ibmmq",
    feature = "mongodb-cdc",
    feature = "nats",
    feature = "delta-lake-s3",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
pub(super) fn record_consumers(nodes: &[Node], consumers: &mut BTreeSet<usize>) {
    consumers.extend(
        nodes
            .iter()
            .filter(|node| node.metric(EVENTS_INGESTED).is_some_and(|rows| rows > 0.0))
            .map(|node| node.id),
    );
}

/// When `node` last opened the placed source `name`: the fixed-width UTC timestamp its log line
/// starts with.
#[cfg(any(
    feature = "mongodb-cdc",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
fn last_opened(node: &Node, name: &str) -> Option<String> {
    let opened = format!("placed singleton source opened on this node source={name} ");
    let log = node.log_since(0);
    let line = log.lines().rfind(|line| line.contains(&opened))?;
    line.split_whitespace().next().map(str::to_owned)
}

/// Every node whose log shows it opened the placed source `name`, which must be more than one.
/// Logs are appended across restarts, and a survivor may hold the source only for the seconds
/// before the dead owner rejoins, too briefly to count events on.
#[cfg(any(
    feature = "mongodb-cdc",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
pub(super) fn source_owners(nodes: &[Node], name: &str) -> BTreeSet<usize> {
    let owners: BTreeSet<usize> = nodes
        .iter()
        .filter(|node| last_opened(node, name).is_some())
        .map(|node| node.id)
        .collect();
    assert!(
        owners.len() > 1,
        "only node {owners:?} ever opened source {name}: it never moved"
    );
    owners
}

/// The node that opened the placed source `name` last.
#[cfg(all(
    feature = "mongodb-cdc",
    feature = "delta-lake-s3",
    feature = "postgres-cdc",
    feature = "postgres-sink"
))]
pub(super) fn source_reader(nodes: &[Node], name: &str) -> usize {
    nodes
        .iter()
        .filter_map(|node| Some((last_opened(node, name)?, node.id)))
        .max()
        .unwrap_or_else(|| panic!("no node ever opened source {name}"))
        .1
}

/// Each node's `metric`, zero where a node does not report it.
#[cfg(any(
    feature = "delta-lake-s3",
    feature = "mongodb-cdc",
    feature = "nats",
    feature = "process-remote",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
pub(super) fn per_node(nodes: &[Node], metric: &str) -> Vec<f64> {
    nodes
        .iter()
        .map(|node| node.metric(metric).unwrap_or(0.0))
        .collect()
}

/// The one node whose `metric` grows over `window`, as `what` describes it.
#[cfg(any(
    feature = "delta-lake-s3",
    feature = "mongodb-cdc",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
pub(super) fn growing_node(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    metric: &str,
    window: Duration,
    what: &str,
) -> usize {
    let grew = growing_nodes(nodes, live, settings, metric, window, what, |grew| {
        grew.len() == 1
    });
    *grew.first().expect("the wait returned a node")
}

/// The nodes whose `metric` grows over one `window`, once `accept` takes them, as `what`
/// describes the wait.
#[cfg(any(
    feature = "delta-lake-s3",
    feature = "mongodb-cdc",
    feature = "nats",
    all(feature = "postgres-cdc", feature = "postgres-sink")
))]
pub(super) fn growing_nodes(
    nodes: &[Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    metric: &str,
    window: Duration,
    what: &str,
    accept: impl Fn(&BTreeSet<usize>) -> bool,
) -> BTreeSet<usize> {
    let mut grew = BTreeSet::new();
    wait_for(what, settings.recovery_ceiling, || {
        live();
        let before = per_node(nodes, metric);
        std::thread::sleep(window);
        grew = per_node(nodes, metric)
            .iter()
            .zip(&before)
            .enumerate()
            .filter(|(_, (after, before))| after > before)
            .map(|(id, _)| id)
            .collect();
        accept(&grew)
    });
    grew
}

pub(super) struct SoakSettings {
    pub delivery: JoinDelivery,
    pub interval_ms: u64,
    pub checkpoint_timeout: Duration,
    pub recovery_ceiling: Duration,
    pub kills: u64,
    pub steady: Duration,
    pub rps: u64,
    pub key_groups: u32,
}

impl SoakSettings {
    pub fn from_environment(delivery: JoinDelivery) -> Self {
        let interval_ms = env_u64("LAMINAR_SOAK_INTERVAL_MS", 500);
        assert!(
            interval_ms >= 100,
            "LAMINAR_SOAK_INTERVAL_MS must be at least 100"
        );
        let recovery_ceiling = recovery_ceiling();
        let checkpoint_timeout =
            configured_cluster_checkpoint_timeout(delivery, custom_s3_endpoint_configured());
        validate_checkpoint_liveness(interval_ms, checkpoint_timeout, recovery_ceiling);
        let kills = env_u64("LAMINAR_SOAK_KILLS", 4);
        assert!(
            cfg!(debug_assertions) || kills == 0,
            "killing inside a checkpoint needs the debug-only gate of `cargo test --profile soak`"
        );
        let rps = env_u64("LAMINAR_SOAK_RPS", 400);
        assert!(rps > 0, "LAMINAR_SOAK_RPS must be greater than zero");
        Self {
            delivery,
            interval_ms,
            checkpoint_timeout,
            recovery_ceiling,
            kills,
            steady: Duration::from_secs(env_u64("LAMINAR_SOAK_SECONDS", 30)),
            rps,
            key_groups: cluster_key_group_count(),
        }
    }
}

/// Write each node's configuration: `preamble` holds the top-level keys that must
/// precede every TOML table, `workload` the source, pipeline and sink tables.
pub(super) fn cluster_nodes(
    executable: &Arc<ResolvedExecutable>,
    dir: &Path,
    log_dir: &Path,
    settings: &SoakSettings,
    checkpoint_url: &str,
    preamble: &str,
    workload: &str,
) -> Vec<Node> {
    (0..NODES)
        .map(|id| {
            let config = format!(
                "{preamble}{}{workload}",
                cluster_node_config(
                    id,
                    settings.interval_ms,
                    settings.checkpoint_timeout,
                    settings.key_groups,
                    checkpoint_url,
                    settings.delivery,
                )
            );
            let config_path = dir.join(format!("node{id}.toml"));
            std::fs::write(&config_path, config).expect("write node config");
            Node {
                id,
                executable: Arc::clone(executable),
                config_path,
                log_path: log_dir.join(format!("node{id}.log")),
                child: None,
                process_generation: 0,
                http_port: BASE_PORT + id as u16,
                fault_trigger_path: None,
                checkpoint_gate_path: Some(dir.join(format!("checkpoint-node-{id}.arm"))),
                // Only armed by a paused-leader round; setting it alone changes nothing.
                sink_commit_gate_path: (settings.delivery == JoinDelivery::ExactlyOnce)
                    .then(|| dir.join(format!("sink-commit-node-{id}.arm"))),
            }
        })
        .collect()
}

/// Start every node, wait for one durable cluster checkpoint, and require `metric` to grow on
/// every node.
pub(super) fn boot(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    metric: &str,
) -> DurableCheckpointStatus {
    for node in nodes.iter_mut() {
        let permit = node.verify_executable_for_spawn();
        node.spawn(permit);
        // Stagger process startup to reduce formation churn, as the join soak does.
        std::thread::sleep(Duration::from_millis(500));
    }
    wait_for(
        "every node to become ready",
        Duration::from_secs(60),
        || {
            live();
            nodes.iter_mut().all(|node| {
                node.assert_running();
                node.epoch().is_some() && node.is_ready()
            })
        },
    );
    wait_for(
        "every node to observe full cluster membership",
        Duration::from_secs(60),
        || {
            assert_running_nodes(nodes);
            live();
            has_full_membership(nodes)
        },
    );
    // A pre-join epoch can burn a full gate timeout before the first durable checkpoint.
    let deadline = Instant::now() + settings.recovery_ceiling + Duration::from_secs(60);
    let first = wait_for_converged_durable_checkpoint(nodes, deadline, "first checkpoint", None);
    wait_for(
        &format!("every node to advance {metric}"),
        remaining_progress_window(deadline, "first publication"),
        || {
            assert_running_nodes(nodes);
            live();
            nodes
                .iter()
                .all(|node| node.metric(metric).is_some_and(|value| value > 0.0))
        },
    );
    first
}

pub(super) fn stable_leader(nodes: &mut [Node], live: &mut dyn FnMut()) -> usize {
    let mut candidate = None;
    let mut samples = 0_u8;
    wait_for(
        "one stable observed cluster leader",
        Duration::from_secs(30),
        || {
            assert_running_nodes(nodes);
            live();
            let leader = observed_leader(nodes);
            samples = if leader.is_some() && leader == candidate {
                samples + 1
            } else {
                1
            };
            candidate = leader;
            candidate.is_some() && samples >= 3
        },
    );
    candidate.expect("stable leader wait completed without a leader")
}

/// Kill the leader (every `NODES`th round) or a follower while it is paused inside a checkpoint,
/// require the survivors to commit, then restart it and require it to advance `metric` and commit
/// again. Returns the restarted node and the checkpoint committed after it rejoined.
pub(super) fn kill_round(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    round: u64,
    killed_followers: &mut BTreeSet<usize>,
    settings: &SoakSettings,
    metric: &str,
    latest: DurableCheckpointStatus,
) -> (usize, DurableCheckpointStatus) {
    let leader = stable_leader(nodes, live);
    let (victim, role) = if round.is_multiple_of(NODES as u64) {
        (leader, "leader")
    } else {
        let rotation = usize::try_from(round).unwrap_or(usize::MAX);
        let victim = select_follower_victim(leader, killed_followers, rotation);
        (victim, "follower")
    };
    if role == "follower" {
        killed_followers.insert(victim);
    }
    let rejoined = fault_round(
        nodes,
        live,
        victim,
        RoundFault::Kill9(role),
        settings,
        metric,
        latest,
    );
    eprintln!(
        "soak round {round}: node {victim} rejoined; checkpoint {} committed",
        rejoined.checkpoint_id
    );
    (victim, rejoined)
}

/// Freeze the observed leader with `SIGSTOP` inside `gate`, require the survivors to commit, then
/// resume it, require it to fence itself and exit, and restart it. Returns the checkpoint
/// committed after it rejoined.
pub(super) fn pause_round(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    gate: PauseGate,
    settings: &SoakSettings,
    metric: &str,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let leader = stable_leader(nodes, live);
    fault_round(
        nodes,
        live,
        leader,
        RoundFault::PauseLeader(gate),
        settings,
        metric,
        latest,
    )
}

/// Take `victim` out with `fault` once it is held inside the armed gate, require the survivors to
/// commit, resume a paused victim until it fences itself and exits, then restart it as [`rejoin`]
/// does.
fn fault_round(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    victim: usize,
    fault: RoundFault,
    settings: &SoakSettings,
    metric: &str,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    fault.arm(&nodes[victim]);
    // A spontaneous recovery round exposes no checkpoint to arm until it completes.
    wait_for(
        "the selected node to pause inside its armed checkpoint phase",
        settings.recovery_ceiling + Duration::from_secs(45),
        || {
            assert_running_nodes(nodes);
            live();
            fault.held(&nodes[victim])
        },
    );
    let failover_deadline = Instant::now() + settings.recovery_ceiling;
    let paused = fault.deliver(&mut nodes[victim]);
    eprintln!("soak: {fault:?} delivered to node {victim} inside a checkpoint");
    let floor = match paused {
        // A frozen leader may have committed past `latest` before it stopped. Resumed once the
        // survivors pass only `latest`, it could still hold its lease and lead again.
        Some(_) => wait_for_converged_durable_checkpoint(
            nodes,
            failover_deadline,
            "the durable checkpoint the paused leader left",
            None,
        ),
        None => latest,
    };
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        failover_deadline,
        "survivor progress after the fault",
        Some(floor),
    );
    if let Some(paused) = paused {
        wait_for(
            "a survivor to lead while the paused leader is stopped",
            settings.recovery_ceiling,
            || {
                assert_running_nodes(nodes);
                live();
                nodes
                    .iter()
                    .filter(|node| node.id != victim && node.child.is_some())
                    .any(|node| node.is_leader() == Some(true))
            },
        );
        let status = paused.resume_until_fenced_exit(settings.recovery_ceiling);
        eprintln!("soak: resumed stale leader node {victim} fenced itself and exited ({status})");
    }
    rejoin(nodes, live, victim, settings, metric, survived)
}

/// Freeze the one node reading `input` past its process lease, require a survivor to read it from
/// the committed cut, then resume the frozen node: it must exit fenced. The reading node is the one
/// whose ingest grows over `window`. Returns the checkpoint the cluster commits after the node
/// rejoined.
#[cfg(any(feature = "delta-lake-s3", feature = "mongodb-cdc"))]
pub(super) fn paused_reader_round(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    input: &str,
    window: Duration,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let reader = growing_node(
        nodes,
        live,
        settings,
        EVENTS_INGESTED,
        window,
        &format!("one node to read {input}"),
    );
    let before = per_node(nodes, EVENTS_INGESTED);
    pause_reader(
        nodes,
        live,
        settings,
        input,
        reader,
        |nodes| {
            nodes.iter().any(|node| {
                node.id != reader
                    && node
                        .metric(EVENTS_INGESTED)
                        .is_some_and(|rows| rows > before[node.id])
            })
        },
        latest,
    )
}

/// [`paused_reader_round`] for the known `reader`, with `taken_over` telling from the nodes whether a
/// survivor reads `input` instead.
#[cfg(any(feature = "delta-lake-s3", feature = "mongodb-cdc"))]
pub(super) fn pause_reader(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    input: &str,
    reader: usize,
    taken_over: impl Fn(&[Node]) -> bool,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let paused = nodes[reader].pause();
    eprintln!("soak: SIGSTOP delivered to node {reader}, which reads {input}");
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        &format!("survivor progress with the reader of {input} paused"),
        Some(latest),
    );
    wait_for(
        &format!("a survivor to read {input}"),
        settings.recovery_ceiling,
        || {
            live();
            taken_over(nodes)
        },
    );
    eprintln!("soak: a survivor reads {input} in place of node {reader}");
    paused.resume_until_fenced_exit(settings.recovery_ceiling);
    rejoin(
        nodes,
        live,
        reader,
        settings,
        CHECKPOINTS_COMPLETED,
        survived,
    )
}

/// Kill node `reader`, which reads `input`, and wait in `await_successor` for a survivor to read on
/// in its place. Returns the checkpoint the cluster commits after the node rejoined.
#[cfg(all(feature = "postgres-cdc", feature = "postgres-sink"))]
pub(super) fn kill_reader(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    input: &str,
    reader: usize,
    await_successor: impl FnOnce(&mut [Node], &mut dyn FnMut()),
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let failover_deadline = Instant::now() + settings.recovery_ceiling;
    nodes[reader].kill9();
    eprintln!("soak: kill -9 delivered to node {reader}, which reads {input}");
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        failover_deadline,
        &format!("survivor progress after the reader of {input} was killed"),
        Some(latest),
    );
    await_successor(nodes, live);
    rejoin(
        nodes,
        live,
        reader,
        settings,
        CHECKPOINTS_COMPLETED,
        survived,
    )
}

/// Restart the stopped node `victim`, require it to rejoin and advance `metric`, and return the
/// checkpoint the cluster commits after `survived`.
pub(super) fn rejoin(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    victim: usize,
    settings: &SoakSettings,
    metric: &str,
    survived: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let permit = nodes[victim].verify_executable_for_spawn();
    let rejoin_deadline = Instant::now() + settings.recovery_ceiling;
    nodes[victim].spawn(permit);
    wait_for(
        &format!("the restarted node to rejoin and advance {metric}"),
        remaining_progress_window(rejoin_deadline, "restarted-node recovery"),
        || {
            assert_running_nodes(nodes);
            live();
            has_full_membership(nodes)
                && nodes[victim]
                    .metric(metric)
                    .is_some_and(|value| value > 0.0)
        },
    );
    wait_for_converged_durable_checkpoint(
        nodes,
        rejoin_deadline,
        "progress after rejoin",
        Some(survived),
    )
}

fn counter(node: &Node, metric: &str) -> f64 {
    let mut value = None;
    wait_for(
        &format!("node{} to expose {metric}", node.id),
        Duration::from_secs(10),
        || {
            value = node.metric(metric);
            value.is_some()
        },
    );
    value.expect("metric wait completed without a value")
}

/// Run the steady phase and require `metric` to grow on every node through it, so a node that
/// worked once and then stalled cannot pass.
pub(super) fn steady_phase(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    steady: Duration,
    metric: &str,
) {
    let before: Vec<f64> = nodes.iter().map(|node| counter(node, metric)).collect();
    let until = Instant::now() + steady;
    while Instant::now() < until {
        assert_running_nodes(nodes);
        live();
        std::thread::sleep(Duration::from_millis(500));
    }
    let after: Vec<f64> = nodes.iter().map(|node| counter(node, metric)).collect();
    let during: Vec<f64> = after.iter().zip(&before).map(|(a, b)| a - b).collect();
    eprintln!("soak: {metric} per node during the steady phase: {during:?}");
    assert!(
        during.iter().all(|value| *value > 0.0),
        "every node must keep advancing {metric} through the steady phase: {during:?}"
    );
}
