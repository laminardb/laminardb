//! Table sinks added to a running cluster one change at a time, while rows arrive. No target
//! exists yet, so the leader creates each one, and each change meets the next [`Kill`]. Every row
//! produced after a change is active has to reach its sink, under exactly-once only once.

use std::time::{Duration, Instant};

use laminar_core::cluster::control::{TopologyAdmissionPhase, TopologyVersion};

use super::{
    admit_migration, every_node_runs, finish_migration, migrate_topology, migration_cut,
    operation_status, two_checkpoints_after, AddedSink, Destination, InputProducer, SoakSettings,
};
use crate::kill_rejoin::stable_leader;
use crate::{has_full_membership, wait_for, DurableCheckpointStatus, Node, NODES};

/// How long a change may make no progress before the cluster aborts it. Until then a node that died
/// during the checks gets no vnodes, and its process gives up after a minute.
const STALLED_CHANGE_TIMEOUT: Duration = Duration::from_secs(180);

/// Which processes die, and when.
#[derive(Clone, Copy, Debug)]
enum Kill {
    /// Once the change is admitted, while the nodes check it. The change aborts, unless the node
    /// had finished its checks.
    Follower,
    /// Once the change is committed, before every node runs it. The change completes.
    Leader,
    /// Before the change.
    EveryNode,
}

/// Add a sink for each destination, and return them with the latest checkpoint.
pub(super) fn add_table_sinks<'a>(
    nodes: &mut [Node],
    producer: &mut InputProducer,
    settings: &SoakSettings,
    destinations: &[&'a dyn Destination],
    run_id: &str,
) -> (Vec<AddedSink<'a>>, DurableCheckpointStatus) {
    let mut added = Vec::new();
    let mut latest = None;
    let mut topology = TopologyVersion::BASELINE;
    let kills = [Kill::Follower, Kill::Leader, Kill::EveryNode];
    for (&destination, kill) in destinations.iter().zip(kills.into_iter().cycle()) {
        let target = destination.name(run_id);
        let sink = format!("added_{}", destination.connector().replace('-', "_"));
        let statement = format!(
            "CREATE SINK {sink} FROM sink_forwarded {}",
            into_sql(destination, &target)
        );
        let started = Instant::now();
        let cut = add_sink(nodes, producer, settings, topology, &statement, kill);
        eprintln!(
            "soak: {sink} added in {:?} beside {kill:?} kill",
            started.elapsed()
        );
        added.push(AddedSink {
            name: sink,
            start_oracle: Box::new(move || destination.spawn_oracle(&target)),
            first_id: producer.enqueued(),
        });
        latest = Some(two_checkpoints_after(nodes, settings, cut));
        topology = topology.successor().expect("a successor topology version");
    }
    (added, latest.expect("the exercise adds a sink"))
}

/// Add the sink of `statement` to `topology` under `kill`, again if the kill aborted the change.
fn add_sink(
    nodes: &mut [Node],
    producer: &mut InputProducer,
    settings: &SoakSettings,
    topology: TopologyVersion,
    statement: &str,
    kill: Kill,
) -> DurableCheckpointStatus {
    let live = &mut || producer.assert_running();
    if matches!(kill, Kill::EveryNode) {
        nodes.iter_mut().for_each(Node::kill9);
        nodes.iter_mut().for_each(start);
        wait_for(
            "every restarted node to run the changed topology",
            settings.recovery_ceiling,
            || {
                live();
                every_node_runs(nodes, topology) && has_full_membership(nodes)
            },
        );
    }
    let leader = stable_leader(nodes, live);
    let operation = admit_migration(nodes, live, topology, vec![statement.into()]);
    match kill {
        Kill::Follower => {
            let killed = (leader + 1) % NODES;
            nodes[killed].kill9();
            start(&mut nodes[killed]);
            wait_for(
                "the change to end and the killed node to be ready",
                STALLED_CHANGE_TIMEOUT + settings.recovery_ceiling,
                || {
                    live();
                    start_if_exited(&mut nodes[killed]);
                    operation_status(&nodes[leader], operation).is_some_and(|status| {
                        matches!(
                            status.phase,
                            TopologyAdmissionPhase::Active | TopologyAdmissionPhase::Aborted { .. }
                        )
                    }) && nodes.iter().all(Node::is_ready)
                        && has_full_membership(nodes)
                },
            );
        }
        Kill::Leader => {
            let observer = (leader + 1) % NODES;
            wait_for(
                "the change to commit under the same leader",
                settings.recovery_ceiling,
                || {
                    operation_status(&nodes[observer], operation)
                        .is_some_and(|status| status.commit.is_some())
                        && nodes[leader].is_leader() == Some(true)
                },
            );
            nodes[leader].kill9();
            let mut last = None;
            wait_for(
                "the status after the kill",
                settings.recovery_ceiling,
                || {
                    last = operation_status(&nodes[observer], operation);
                    last.is_some()
                },
            );
            let phase = last.expect("the operation has a status").phase;
            eprintln!("soak: phase {phase:?} after the leader was killed");
            assert_ne!(
                phase,
                TopologyAdmissionPhase::Active,
                "soak: the change may have been active before the leader died"
            );
            start(&mut nodes[leader]);
        }
        Kill::EveryNode => {}
    }
    let ended = finish_migration(nodes, live, settings, topology, operation);
    if matches!(kill, Kill::Follower) && ended.phase != TopologyAdmissionPhase::Active {
        eprintln!("soak: {:?}, adding the sink again", ended.phase);
        return migrate_topology(nodes, live, settings, topology, vec![statement.into()]);
    }
    migration_cut(&ended)
}

/// Start the node again if its process gave up, as a supervisor does.
fn start_if_exited(node: &mut Node) {
    let child = node.child.as_mut().expect("the node was started");
    if child.try_wait().expect("inspect the node").is_some() {
        start(node);
    }
}

fn start(node: &mut Node) {
    let executable = node.verify_executable_for_spawn();
    node.spawn(executable);
}

/// The `INTO` clause of a sink that writes `name`, which it creates.
fn into_sql(destination: &dyn Destination, name: &str) -> String {
    // A node's configuration escapes the references to its environment, and SQL does not.
    let properties = destination.sink_properties(name).replace("$${", "${");
    let mut properties: toml::Table = properties.parse().expect("sink properties are TOML");
    properties.insert(destination.create_option().into(), "true".into());
    let options: Vec<String> = properties
        .iter()
        .map(|(key, value)| format!("'{key}' = '{}'", value.as_str().expect("a text option")))
        .collect();
    format!(
        "INTO \"{}\" ({})",
        destination.connector(),
        options.join(", ")
    )
}
