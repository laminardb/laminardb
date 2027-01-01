//! Three-node soaks of a Python process function between two Kafka topics. Every node has its own
//! worker and runs the function for the accounts it owns. The servers run the workers in one
//! at-least-once soak and in the exactly-once soak; in the other at-least-once soak they are separate
//! processes behind Unix sockets, as sidecars are. The handler adds each row to its account's total
//! and ticks once for every second of event time that passes.
//!
//! The leader and a follower are hard-killed inside a checkpoint. The running cluster gains a
//! second sink on the function's output, and loses the leader and a follower again. The leader is
//! then frozen until it is fenced. One node loses its worker and must go on without a recovery. A
//! sidecar then stays away until calls time out, and the cluster must go on once it is back. The
//! next time it stays away until its node gives up, and the others must go on without that node. A
//! node leaves on SIGTERM and rejoins while one input partition is silent past the idle timeout. A
//! node that then starts with a new handler must be refused beside the running ones, and all nodes
//! must continue with it after a full stop, although the stored state lacks a column of the new
//! one. At the end each account must have ticked for every second, up to the same last one, and
//! that tick must hold every produced row once, although rows are replayed after a fault. A row
//! sent behind the watermark must be counted and added to nothing, and no killed server may leave
//! its worker behind. The gained sink's topic must hold every later tick, with the same last
//! totals: they count the rows from before the change too.
//!
//! Exactly-once, the topic must also hold the addition of every row and every tick once only, and a
//! second leader is frozen while it publishes a checkpoint. There the function has three more
//! outputs, each with its own topic: samples of the rows, the dead letters of rows that the handler
//! refuses and of late rows, and reports of the totals by a timer of the wall clock. The topics must
//! hold each of their rows once only, and the last total of each account must be reported.
//!
//! Without sidecars more stages read the function: a second one adds up the numbers that the first
//! one gives the rows of an account, a window counts the rows of the second, and a third one adds up
//! these counts. A cluster admits no more remote exchanges in one pipeline. Every fault moves keys of
//! all these stages, and at the end their totals must hold every row once too.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,process-remote --test cluster_soak \
//!   process_function::three_node_process_function_kill9_soak -- --ignored --exact --nocapture
//! # or process_function::three_node_sidecar_process_function_kill9_soak
//! # or process_function::three_node_exactly_once_process_function_kill9_soak
//! ```
//!
//! `LAMINAR_PROCESS_PYTHON` names a Python that has `python/laminardb_process/requirements.lock`
//! installed. The other settings are those of `multi_writer_sinks`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::Utc;
use laminar_core::cluster::control::TopologyVersion;
use laminar_db::process_function::{
    LateRowPolicy, NamedOutput, ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime,
    RecordErrorPolicy,
};
use sha2::{Digest, Sha256};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, pause_round, per_node, rejoin, steady_phase, SoakSettings,
};
use super::multi_writer_sinks::kafka::{
    commit_topic, exactly_once_into_sql, exactly_once_properties, read_output, OUTPUT_PARTITIONS,
};
use super::multi_writer_sinks::{migrate_topology, two_checkpoints_after, InputProducer, InputRow};
use super::paused_leader::{signal, PauseGate};
use super::{
    assert_running_nodes, cluster_kafka_partition_count, json_timestamp_ms,
    kafka_create_compacted_topic, kafka_create_topic, produce_temporal_payloads,
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    DurableCheckpointStatus, JoinDelivery, Node, ResolvedExecutable, NODES,
    SOAK_SOURCE_IDLE_TIMEOUT,
};

/// Prime, so that each account's rows are spread over every partition.
const ACCOUNTS: i64 = 61;
/// Goes silent while a node leaves and rejoins.
const SILENT_PARTITION: i32 = 0;
/// A total holds its number of rows above this bit and the sum of their ids below it.
const ONE_ROW: i64 = 1 << 40;
const TICK_MS: i64 = 1_000;
/// Covers the disorder between partitions that are read again after a fault.
pub(super) const WATERMARK_DELAY_MS: i64 = 60_000;
/// How far the closing rows take the watermark past the last row.
const CLOSING_GAP_MS: i64 = 30_000;
const SINK: &str = "ticks_out";
/// The outputs of the functions after the first one, in their order.
const LATER_OUTPUTS: [&str; 2] = ["number_sums", "window_counts"];
/// Stands for the id of each node in the configuration that all nodes share.
const NODE_ID: &str = "@node@";
/// A container runtime needs some time to notice an exit and start the container again.
const SIDECAR_RESTART_DELAY: Duration = Duration::from_secs(1);
/// How long a node waits for its sidecar before it gives up.
const SIDECAR_OUTAGE_LIMIT: Duration = Duration::from_secs(180);
/// Its rows only take the watermark past every other row.
pub(super) const CLOSING_ACCOUNT: &str = "closing";
const LATE_ROWS: i64 = 100;
/// Grows on every node whose function publishes.
const EVENTS_EMITTED: &str = "laminardb_events_emitted_total";
const RECOVERIES: &str = "laminardb_coordinated_recoveries_total";
const LATE_ROW_COUNTERS: [&str; 2] = [
    "laminardb_events_dropped_total",
    "laminardb_process_late_rows_total",
];

const HANDLER: &str = r#"import pyarrow as pa

from laminardb_process import ActivationRows, Changes, DueTimers, RecordError, TimerChange

ONE_ROW = 1 << 40
TICK_US = 1_000_000
REPORT_US = 500_000
OUTPUT = pa.schema([
    pa.field("account", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ticked", pa.bool_(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])
REPORTS = pa.schema([
    pa.field("account", pa.utf8(), nullable=False),
    pa.field("id", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def handle(call):
    if isinstance(call, DueTimers) and call.names[0].as_py() == "report":
        reports = [call.keys, call.state.column("total"), call.event_times]
        return Changes(named_outputs={"reports": ActivationRows(pa.record_batch(reports, schema=REPORTS))})
    if isinstance(call, DueTimers):
        times = call.times.cast(pa.int64()).to_pylist()
        return Changes(output=_publish(call.keys, call.state.column("total"), True, call.times),
                       timers=[_next_tick(timer, at_us) for timer, at_us in enumerate(times)])
    totals_by_account = call.state.column("total").to_pylist()
    added, totals, timers, samples, errors = [], [], [], [], []
    for row, (account, id, at_us) in enumerate(zip(
            call.key_indices.to_pylist(), call.rows.column("id").to_pylist(),
            call.rows.column("ts").cast(pa.int64()).to_pylist())):
        if HAS_SIDE_OUTPUTS and id >= FIRST_ROWS and id % 50 == 7:
            errors.append(RecordError(row, "refused"))
            continue
        if HAS_SIDE_OUTPUTS and id % 10 == 3:
            samples.append(row)
        if totals_by_account[account] is None:
            timers.append(_next_tick(row, at_us))
        if HAS_SIDE_OUTPUTS:
            timers.append(TimerChange(row, "report", (call.processing_time_us // REPORT_US + 1) * REPORT_US))
        totals_by_account[account] = (totals_by_account[account] or 0) + ONE_ROW + id
        added.append(row)
        totals.append(totals_by_account[account])
    totals = pa.array(totals, pa.int64())
    rows = _take(call.rows, added)
    return Changes(output=_publish(rows.column("account"), totals, False, rows.column("ts"), added),
                   state=ActivationRows(pa.record_batch([totals], schema=call.state.schema), added),
                   timers=timers, errors=errors,
                   named_outputs={"samples": ActivationRows(_take(call.rows, samples), samples)} if samples else {})


def _take(rows, positions):
    return rows.take(pa.array(positions, pa.int64()))


def _next_tick(activation, at_us):
    return TimerChange(activation, "tick", at_us - at_us % TICK_US + TICK_US)


def _publish(accounts, totals, ticked, times, activations=None):
    ticked = pa.array([ticked] * len(times), pa.bool_())
    return ActivationRows(pa.record_batch([accounts, totals, ticked, times], schema=OUTPUT), activations)
"#;

/// Appended to the handler, makes its second version, which also keeps the id of each account's last
/// row.
const SECOND_VERSION: &str = r#"

from dataclasses import replace

_first_version = handle


def handle(call):
    changes = _first_version(replace(call, state=call.state.select(["total"])))
    if isinstance(call, DueTimers):
        return changes
    activations = changes.state.activations
    ids = call.rows.column("id").take(pa.array(activations, pa.int64()))
    states = pa.record_batch([changes.state.rows.column("total"), ids], schema=call.state.schema)
    return replace(changes, state=ActivationRows(states, activations))
"#;

/// Whether a handler that has side outputs also writes the row to its samples.
fn is_sample(id: i64) -> bool {
    id % 10 == 3
}

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python workers with Kafka and S3"]
fn three_node_process_function_kill9_soak() {
    process_function_soak(JoinDelivery::AtLeastOnce, |_| Workers::Supervised);
}

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python sidecars with Kafka and S3"]
fn three_node_sidecar_process_function_kill9_soak() {
    process_function_soak(JoinDelivery::AtLeastOnce, Workers::sidecars);
}

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python workers with Kafka and S3"]
fn three_node_exactly_once_process_function_kill9_soak() {
    process_function_soak(JoinDelivery::ExactlyOnce, |_| Workers::Supervised);
}

fn process_function_soak(delivery: JoinDelivery, start_workers: impl FnOnce(&Path) -> Workers) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(delivery);
    let run_id = soak_run_id();
    let topics = Topics::with_input(delivery, &run_id);
    assert!(
        topics.input_partitions > 1,
        "one input partition goes silent, so the soak needs at least two"
    );
    let mut outputs = vec![topics.output.clone(), topics.gained()];
    if topics.has_side_outputs() {
        outputs.extend([topics.samples(), topics.dead_letters(), topics.reports()]);
    }
    outputs.extend(LATER_OUTPUTS.map(|output| topics.later(output)));
    for output in &outputs {
        topics.create_output(output);
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: process function node logs in {}", log_dir.display());
    let has_side_outputs = if topics.has_side_outputs() {
        "True"
    } else {
        "False"
    };
    let first_rows = topics.first_rows();
    let handler =
        format!("{HANDLER}\nHAS_SIDE_OUTPUTS = {has_side_outputs}\nFIRST_ROWS = {first_rows}\n");
    let manifest = write_handler(
        dir.path(),
        "account_ticks",
        &handler,
        &[],
        topics.has_side_outputs(),
    );
    let mut workers = start_workers(&manifest);
    let mut workload = workload(&topics, &manifest, &workers.settings(&manifest));
    let later_ticks = matches!(workers, Workers::Supervised).then(|| {
        workload += &later_functions(&topics, dir.path(), &workers);
        LATER_OUTPUTS.map(|output| TickReader::spawn(&topics.brokers, &topics.later(output)))
    });
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints"),
        "",
        &workload,
    );
    for node in &nodes {
        let config = std::fs::read_to_string(&node.config_path).expect("read the node config");
        let config = config.replace(NODE_ID, &node.id.to_string());
        std::fs::write(&node.config_path, config).expect("write the node config");
    }
    let mut writer = AccountWriter::spawn(&topics, settings.rps);
    let ticks = TickReader::spawn(&topics.brokers, &topics.output);

    let mut latest = boot(
        &mut nodes,
        &mut || writer.assert_running(),
        &settings,
        EVENTS_EMITTED,
    );
    let mut killed_followers = BTreeSet::new();
    let kills_before = settings.kills / 2;
    for round in 0..kills_before {
        latest = kill_a_node(
            &mut nodes,
            &mut writer,
            &manifest,
            round,
            &mut killed_followers,
            &settings,
            latest,
        );
    }
    let gained;
    (gained, latest) = gain_a_sink(&mut nodes, &mut writer, &topics, &settings);
    for round in kills_before..settings.kills {
        latest = kill_a_node(
            &mut nodes,
            &mut writer,
            &manifest,
            round,
            &mut killed_followers,
            &settings,
            latest,
        );
    }
    // Only debug builds compile the gates.
    if cfg!(debug_assertions) {
        let publishes =
            (delivery == JoinDelivery::ExactlyOnce).then_some(PauseGate::SinkCommit(SINK));
        for gate in std::iter::once(PauseGate::CommittedIndex).chain(publishes) {
            latest = pause_round(
                &mut nodes,
                &mut || writer.assert_running(),
                gate,
                &settings,
                EVENTS_EMITTED,
                latest,
            );
        }
    }
    latest = lose_a_worker(&mut nodes, &mut workers, &manifest, &settings, latest);
    if let Workers::Sidecars(sidecars) = &mut workers {
        latest = outlast_a_sidecar_outage(&mut nodes, &mut sidecars[0], &settings, latest);
        latest = give_up_on_a_sidecar(&mut nodes, &mut sidecars[0], &mut writer, &settings, latest);
    }
    latest = rescale_with_a_silent_partition(&mut nodes, &mut writer, &ticks, &settings, latest);
    let second_version = format!("{handler}{SECOND_VERSION}");
    write_handler(
        dir.path(),
        "account_ticks",
        &second_version,
        &["last_id"],
        topics.has_side_outputs(),
    );
    latest = upgrade_the_handler(&mut nodes, &mut workers, &mut writer, &settings, latest);
    require_one_worker_per_node(&manifest);

    drop_late_rows(&nodes, &writer);
    steady_phase(
        &mut nodes,
        &mut || {
            writer.assert_running();
            ticks.assert_running();
        },
        settings.steady,
        EVENTS_EMITTED,
    );
    wait_for_converged_durable_checkpoint(
        &mut nodes,
        Instant::now() + settings.recovery_ceiling,
        "steady durable progress",
        Some(latest),
    );

    let written = writer.close();
    let last_tick_ms = written.closed_at_ms / TICK_MS * TICK_MS;
    wait_for(
        &format!("every account to tick at {last_tick_ms}"),
        settings.recovery_ceiling + Duration::from_secs(60),
        || {
            assert_running_nodes(&mut nodes);
            ticks.assert_running();
            [&ticks, &gained.ticks]
                .iter()
                .all(|ticks| ticks.accounts_ticked_at(last_tick_ms) == written.totals.len())
        },
    );
    let published = ticks.finish();
    let first_tick_ms = tick_after(written.started_ms);
    published.require_ticks(&written, first_tick_ms, last_tick_ms);
    for (account, ticks) in &published.ticks {
        let first = ticks.keys().next();
        assert_eq!(
            first,
            Some(&first_tick_ms),
            "{account} must tick from its first row"
        );
    }
    let published_by_gained_sink = gained.ticks.finish();
    let gained_from_ms = gained.first_tick_ms.max(first_tick_ms);
    published_by_gained_sink.require_ticks(&written, gained_from_ms, last_tick_ms);
    if delivery == JoinDelivery::ExactlyOnce {
        published.require_no_repeats(&written.totals);
        assert_eq!(published.additions(), written.added_rows());
        published_by_gained_sink.require_no_repeats(&written.totals);
    }
    if topics.has_side_outputs() {
        topics.require_side_outputs_once(&written, settings.recovery_ceiling);
    }
    if let Some(ticks) = later_ticks {
        require_rows_in_later_functions(ticks, &written, delivery, settings.recovery_ceiling);
    }
    let replayed = published.additions() - written.added_rows();
    eprintln!(
        "soak: process function across {NODES} nodes: rows={} replayed={replayed} kills={} \
         (followers {killed_followers:?})",
        written.rows, settings.kills
    );
}

/// The stages after the first function, which all have one manifest and one handler.
fn later_functions(topics: &Topics, dir: &Path, workers: &Workers) -> String {
    let handler = format!("{HANDLER}\nHAS_SIDE_OUTPUTS = False\n");
    let manifest = write_handler(dir, "later_functions", &handler, &[], false);
    let worker = workers.settings(&manifest);
    let [sums, counts] = LATER_OUTPUTS;
    let mut sections = format!(
        r#"
[[pipeline]]
name = "numbered_rows"
sql = "SELECT account, total / {ONE_ROW} AS id, ts FROM account_ticks WHERE NOT ticked"

[[pipeline]]
name = "rows_per_window"
sql = """
SELECT account, COUNT(*) AS id, tumble_end(ts, INTERVAL '10' SECOND) AS ts
FROM {sums} WHERE NOT ticked
GROUP BY account, tumble(ts, INTERVAL '10' SECOND), tumble_end(ts, INTERVAL '10' SECOND)
EMIT ON WINDOW CLOSE
"""
"#
    );
    for (source, output) in [("numbered_rows", sums), ("rows_per_window", counts)] {
        sections += &format!(
            r#"
[[process_function]]
source = "{source}"
output = "{output}"
manifest = "{}"
{worker}
{}"#,
            manifest.display(),
            topics.sink(&format!("{output}_out"), output, &topics.later(output))
        );
    }
    sections
}

/// The rows of an account have the numbers from one on, so the first of these functions ends with
/// their sum, and the second one with their count.
fn require_rows_in_later_functions(
    ticks: [TickReader; 2],
    written: &Written,
    delivery: JoinDelivery,
    window: Duration,
) {
    let ends_with: [fn(i64) -> i64; 2] = [|rows| rows * (rows + 1) / 2, |rows| rows];
    for ((output, ticks), ends_with) in LATER_OUTPUTS.iter().zip(ticks).zip(ends_with) {
        let expected = each_total(&written.totals, |total| ends_with(total / ONE_ROW));
        let rows_in = |totals: &_| each_total(totals, |total| total % ONE_ROW);
        wait_for(
            &format!("every row in the totals of {output}"),
            window,
            || {
                ticks.assert_running();
                rows_in(&ticks.last_totals()) == expected
            },
        );
        let published = ticks.finish();
        let totals = published.last_totals();
        assert_eq!(
            rows_in(&totals),
            expected,
            "{output} must hold every row once"
        );
        if delivery == JoinDelivery::ExactlyOnce {
            published.require_no_repeats(&totals);
        }
        eprintln!(
            "soak: {output} holds every row of {} accounts once",
            totals.len()
        );
    }
}

fn each_total(
    totals: &BTreeMap<String, i64>,
    change: impl Fn(i64) -> i64,
) -> BTreeMap<String, i64> {
    let totals = totals.iter();
    totals
        .map(|(account, total)| (account.clone(), change(*total)))
        .collect()
}

fn kill_a_node(
    nodes: &mut [Node],
    writer: &mut AccountWriter,
    manifest: &Path,
    round: u64,
    killed_followers: &mut BTreeSet<usize>,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let mut assert_writes = || writer.assert_running();
    let (_, latest) = kill_round(
        nodes,
        &mut assert_writes,
        round,
        killed_followers,
        settings,
        EVENTS_EMITTED,
        latest,
    );
    require_one_worker_per_node(manifest);
    latest
}

/// A sink that the running cluster gained.
struct GainedSink {
    ticks: TickReader,
    /// Every tick from here on came after the sink.
    first_tick_ms: i64,
}

/// Add a sink on the function's output to the running cluster, while rows arrive.
fn gain_a_sink(
    nodes: &mut [Node],
    writer: &mut AccountWriter,
    topics: &Topics,
    settings: &SoakSettings,
) -> (GainedSink, DurableCheckpointStatus) {
    let recoveries = per_node(nodes, RECOVERIES);
    let topic = topics.gained();
    let gained = TickReader::spawn(&topics.brokers, &topic);
    let cut = migrate_topology(
        nodes,
        &mut || writer.assert_running(),
        settings,
        TopologyVersion::BASELINE,
        vec![topics.sink_sql("gained_out", "account_ticks", &topic)],
    );
    // Rows carry the time at which they were sent, so the watermark was behind this at the cut.
    let watermark_ms = Utc::now().timestamp_millis() - WATERMARK_DELAY_MS;
    let latest = two_checkpoints_after(nodes, settings, cut);
    assert_eq!(
        per_node(nodes, RECOVERIES),
        recoveries,
        "a topology migration must not start a recovery"
    );
    let gained = GainedSink {
        ticks: gained,
        first_tick_ms: tick_after(watermark_ms),
    };
    (gained, latest)
}

fn tick_after(at_ms: i64) -> i64 {
    (at_ms / TICK_MS + 1) * TICK_MS
}

/// Kill one node's worker under load. The node must go on with the next one, without a recovery.
fn lose_a_worker(
    nodes: &mut [Node],
    workers: &mut Workers,
    manifest: &Path,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let recoveries = per_node(nodes, RECOVERIES);
    let server = nodes[0].child.as_ref().expect("the server runs").id();
    let restarted = match workers {
        Workers::Supervised => {
            let children = || processes(&["-P", &server.to_string(), "-f"], manifest);
            let [worker] = children()[..] else {
                panic!("node 0 must run one worker, not {:?}", children());
            };
            signal(worker, "KILL");
            wait_for(
                "node 0 to restart its worker",
                Duration::from_secs(10),
                || matches!(children()[..], [restarted] if restarted != worker),
            );
            1.0
        }
        Workers::Sidecars(sidecars) => {
            sidecars[0].stop();
            std::thread::sleep(SIDECAR_RESTART_DELAY);
            sidecars[0].start();
            0.0
        }
    };
    let progressed = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "progress after a node lost its worker",
        Some(latest),
    );
    assert_eq!(
        nodes[0].metric("laminardb_process_worker_restarts_total"),
        Some(restarted)
    );
    assert_eq!(
        per_node(nodes, RECOVERIES),
        recoveries,
        "a lost worker must not start a recovery"
    );
    eprintln!("soak: node 0 went on after it lost its worker");
    progressed
}

/// Keep one node without its sidecar until calls have timed out and the cluster has recovered without
/// it. The cluster must go on once the sidecar is back.
fn outlast_a_sidecar_outage(
    nodes: &mut [Node],
    sidecar: &mut Sidecar,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let recoveries = per_node(nodes, RECOVERIES);
    sidecar.stop();
    wait_for(
        "a recovery while node 0 has no worker",
        2 * settings.recovery_ceiling,
        || {
            assert_running_nodes(nodes);
            per_node(nodes, RECOVERIES) != recoveries
        },
    );
    sidecar.start();
    let progressed = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "progress after a sidecar outage",
        Some(latest),
    );
    eprintln!("soak: the cluster went on after a sidecar outage");
    progressed
}

/// Keep one node without its sidecar until it gives up. The others must take its keys over and then
/// go on without another recovery, even while the node fails to start without its sidecar. It must
/// rejoin once the sidecar is back.
fn give_up_on_a_sidecar(
    nodes: &mut [Node],
    sidecar: &mut Sidecar,
    writer: &mut AccountWriter,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    sidecar.stop();
    let status = wait_for_exit(
        &mut nodes[0],
        SIDECAR_OUTAGE_LIMIT + settings.recovery_ceiling,
    );
    assert!(!status.success(), "node 0 left with {status}");
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "survivor progress after a node gave up on its sidecar",
        Some(latest),
    );

    let recoveries = per_node(&nodes[1..], RECOVERIES);
    require_failed_start(&mut nodes[0], settings, "connect process worker at unix:");
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "survivor progress after a node did not start",
        Some(survived),
    );
    assert_eq!(
        per_node(&nodes[1..], RECOVERIES),
        recoveries,
        "a node without its sidecar must not disturb the others"
    );

    sidecar.start();
    let rejoined = rejoin(
        nodes,
        &mut || writer.assert_running(),
        0,
        settings,
        EVENTS_EMITTED,
        survived,
    );
    eprintln!("soak: the cluster went on without a node that gave up on its sidecar");
    rejoined
}

/// Stop one node with SIGTERM, keep a partition silent until it no longer holds the watermark, and
/// start the node again before the partition resumes.
fn rescale_with_a_silent_partition(
    nodes: &mut [Node],
    writer: &mut AccountWriter,
    ticks: &TickReader,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    writer.set_silent(true);
    let silent_since_ms = Utc::now().timestamp_millis();
    let leaving = nodes.len() - 1;
    terminate(&mut nodes[leaving], settings);
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "survivor progress after a node left",
        Some(latest),
    );
    // The watermark is the lowest of all partitions that are not idle, less the delay.
    wait_for(
        "ticks to pass the event time at which a partition went silent",
        SOAK_SOURCE_IDLE_TIMEOUT
            + Duration::from_millis(WATERMARK_DELAY_MS.unsigned_abs())
            + settings.recovery_ceiling,
        || {
            assert_running_nodes(nodes);
            ticks.latest_ms() > Some(silent_since_ms)
        },
    );
    let rejoined = rejoin(
        nodes,
        &mut || writer.assert_running(),
        leaving,
        settings,
        EVENTS_EMITTED,
        survived,
    );
    writer.set_silent(false);
    eprintln!(
        "soak: node {leaving} left and rejoined while partition {SILENT_PARTITION} was silent"
    );
    rejoined
}

/// The files hold a new handler version. Require one node to refuse it beside the others, then stop
/// every node and require all of them to continue the state with it.
fn upgrade_the_handler(
    nodes: &mut [Node],
    workers: &mut Workers,
    writer: &mut AccountWriter,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let upgraded = nodes.len() - 1;
    terminate(&mut nodes[upgraded], settings);
    workers.load_new_handler(upgraded);
    require_failed_start(
        &mut nodes[upgraded],
        settings,
        "process function 'account_ticks' of this node",
    );
    let mut survived = latest;
    for progress in ["when a node with another handler was refused", "after it"] {
        survived = wait_for_converged_durable_checkpoint(
            nodes,
            Instant::now() + settings.recovery_ceiling,
            &format!("survivor progress {progress}"),
            Some(survived),
        );
    }

    for node in &mut nodes[..upgraded] {
        signal(node.child.as_ref().expect("the server runs").id(), "TERM");
    }
    // The last nodes report an error, because nobody is left to take their keys.
    for node in &mut nodes[..upgraded] {
        wait_for_exit(node, settings.recovery_ceiling);
        workers.load_new_handler(node.id);
    }
    let logged = nodes.iter().map(Node::log_len).collect::<Vec<_>>();
    let resumed = boot(
        nodes,
        &mut || writer.assert_running(),
        settings,
        EVENTS_EMITTED,
    );
    assert!(resumed.checkpoint_id > survived.checkpoint_id);
    for (node, logged) in nodes.iter().zip(logged) {
        assert!(
            node.log_since(logged)
                .contains("continues the state of another handler version"),
            "node {} must continue the state of the first handler",
            node.id
        );
    }
    eprintln!("soak: every node continued with the second handler after a full stop");
    resumed
}

/// Start a node that has to stop by itself, and name `reason` in its log.
fn require_failed_start(node: &mut Node, settings: &SoakSettings, reason: &str) {
    let permit = node.verify_executable_for_spawn();
    let logged = node.log_len();
    node.spawn(permit);
    let status = wait_for_exit(node, settings.recovery_ceiling);
    assert!(!status.success(), "node {} left with {status}", node.id);
    assert!(
        node.log_since(logged).contains(reason),
        "node {} must stop because of \"{reason}\"",
        node.id
    );
}

/// Stop a node with SIGTERM and require a clean exit.
pub(super) fn terminate(node: &mut Node, settings: &SoakSettings) {
    signal(node.child.as_ref().expect("the server runs").id(), "TERM");
    let status = wait_for_exit(node, settings.recovery_ceiling);
    assert!(status.success(), "node {} left with {status}", node.id);
}

fn wait_for_exit(node: &mut Node, window: Duration) -> std::process::ExitStatus {
    let mut status = None;
    wait_for(&format!("node {} to exit", node.id), window, || {
        let child = node.child.as_mut().expect("the node runs");
        status = child.try_wait().expect("inspect the node");
        status.is_some()
    });
    node.child = None;
    status.expect("the wait returned an exit")
}

/// No node restarts after this, so each late row is counted once.
fn drop_late_rows(nodes: &[Node], writer: &AccountWriter) {
    let dropped = || -> f64 {
        LATE_ROW_COUNTERS
            .iter()
            .flat_map(|counter| per_node(nodes, counter))
            .sum()
    };
    let before = dropped();
    writer.send_late_rows();
    wait_for(
        "every late row to be counted",
        Duration::from_secs(60),
        || dropped() - before >= LATE_ROWS as f64,
    );
    assert_eq!(dropped() - before, LATE_ROWS as f64, "rows dropped as late");
}

/// Require one live worker for each node: a killed server's worker must exit with it.
fn require_one_worker_per_node(manifest: &Path) {
    wait_for(
        "exactly one Python worker per node",
        Duration::from_secs(10),
        || processes(&["-f"], manifest).len() == NODES,
    );
}

/// The processes that `pgrep` finds with these options and the manifest in their command line.
fn processes(options: &[&str], manifest: &Path) -> Vec<u32> {
    let listed = Command::new("pgrep")
        .args(options)
        .arg(manifest)
        .output()
        .expect("list the Python workers");
    String::from_utf8_lossy(&listed.stdout)
        .lines()
        .map(|pid| pid.parse().expect("a process id"))
        .collect()
}

pub(super) enum Workers {
    /// Each server runs its own.
    Supervised,
    /// They run beside the servers, one for each node.
    Sidecars(Vec<Sidecar>),
}

impl Workers {
    fn sidecars(manifest: &Path) -> Self {
        let dir = manifest.parent().expect("the directory of this run");
        let sidecar = |node: usize| {
            let mut command = Command::new(python());
            let socket = sidecar_socket(dir, &node.to_string());
            command
                .args(["-m", "laminardb_process.worker", "--bind", &socket])
                .arg("--manifest")
                .arg(manifest)
                .arg("--handler-file")
                .arg(manifest.with_extension("py"))
                .env("PYTHONPATH", python_sdk())
                .stdout(Stdio::null());
            let child = command.spawn().expect("start a sidecar");
            Sidecar { command, child }
        };
        Self::Sidecars((0..NODES).map(sidecar).collect())
    }

    /// The worker's part of the process function's configuration. `NODE_ID` stands for the node.
    pub(super) fn settings(&self, manifest: &Path) -> String {
        match self {
            Self::Supervised => format!(
                "handler_file = \"{}\"\npython = \"{}\"\npython_paths = [\"{}\"]",
                manifest.with_extension("py").display(),
                python(),
                python_sdk().display()
            ),
            Self::Sidecars(_) => {
                let dir = manifest.parent().expect("the directory of this run");
                format!("endpoint = \"{}\"", sidecar_socket(dir, NODE_ID))
            }
        }
    }

    /// A server loads the handler when it starts, but a sidecar has to restart.
    fn load_new_handler(&mut self, node: usize) {
        if let Self::Sidecars(sidecars) = self {
            sidecars[node].stop();
            sidecars[node].start();
        }
    }
}

pub(super) struct Sidecar {
    command: Command,
    child: Child,
}

impl Sidecar {
    fn stop(&mut self) {
        self.child.kill().expect("kill a sidecar");
        self.child.wait().expect("reap a sidecar");
    }

    fn start(&mut self) {
        self.child = self.command.spawn().expect("start a sidecar");
    }
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn sidecar_socket(dir: &Path, node: &str) -> String {
    format!("unix:{}/worker-{node}.sock", dir.display())
}

fn python() -> String {
    std::env::var("LAMINAR_PROCESS_PYTHON").unwrap_or_else(|_| "python3".into())
}

fn python_sdk() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/laminardb_process")
}

#[derive(Clone)]
pub(super) struct Topics {
    pub(super) brokers: String,
    pub(super) input: String,
    pub(super) output: String,
    pub(super) delivery: JoinDelivery,
    pub(super) input_partitions: i32,
}

impl Topics {
    /// Create the input topic of a run.
    pub(super) fn with_input(delivery: JoinDelivery, run_id: &str) -> Self {
        let brokers = std::env::var("LAMINAR_SOAK_KAFKA_SOURCE_BROKERS")
            .expect("the process function soaks require LAMINAR_SOAK_KAFKA_SOURCE_BROKERS");
        let topics = Self {
            input: format!("soak-process-in-{run_id}"),
            output: format!("soak-process-out-{run_id}"),
            delivery,
            input_partitions: cluster_kafka_partition_count(),
            brokers,
        };
        kafka_create_topic(&topics.brokers, &topics.input, topics.input_partitions);
        topics
    }

    pub(super) fn create_output(&self, topic: &str) {
        kafka_create_topic(&self.brokers, topic, OUTPUT_PARTITIONS);
        if self.delivery == JoinDelivery::ExactlyOnce {
            kafka_create_compacted_topic(&self.brokers, &commit_topic(topic), 1);
        }
    }

    /// The at-least-once soaks keep the manifest of a function with one output.
    fn has_side_outputs(&self) -> bool {
        self.delivery == JoinDelivery::ExactlyOnce
    }

    /// Send rows as (partition, key, payload) and wait until Kafka has them.
    fn send_input(&self, rows: &[(i32, String, String)]) {
        produce_temporal_payloads(&self.brokers, &self.input, self.input_partitions, rows);
    }

    /// One row of each account on each partition, all with the same time.
    pub(super) fn first_rows(&self) -> i64 {
        ACCOUNTS * i64::from(self.input_partitions)
    }

    /// Whether the handler refuses the row. It takes the first rows, because a refused one sets no
    /// timer, and an account would start to tick with a later row of that partition.
    fn refuses(&self, id: i64) -> bool {
        self.has_side_outputs() && id >= self.first_rows() && id % 50 == 7
    }

    /// The topic of the sink that the running cluster gains.
    fn gained(&self) -> String {
        format!("{}-gained", self.output)
    }

    pub(super) fn later(&self, output: &str) -> String {
        format!("{}-{output}", self.output)
    }

    fn samples(&self) -> String {
        format!("{}-samples", self.output)
    }

    fn dead_letters(&self) -> String {
        format!("{}-dead-letters", self.output)
    }

    fn reports(&self) -> String {
        format!("{}-reports", self.output)
    }

    /// The statement that creates a sink from `stream` into `topic`.
    pub(super) fn sink_sql(&self, name: &str, stream: &str, topic: &str) -> String {
        let brokers = &self.brokers;
        let into = match self.delivery {
            JoinDelivery::AtLeastOnce => {
                format!("INTO KAFKA ('bootstrap.servers' = '{brokers}', 'topic' = '{topic}')")
            }
            JoinDelivery::ExactlyOnce => exactly_once_into_sql(brokers, topic),
        };
        format!("CREATE SINK {name} FROM {stream} {into} FORMAT JSON")
    }

    /// The section of a sink from `stream` into `topic`.
    pub(super) fn sink(&self, name: &str, stream: &str, topic: &str) -> String {
        let exactly_once = match self.delivery {
            JoinDelivery::AtLeastOnce => String::new(),
            JoinDelivery::ExactlyOnce => exactly_once_properties(topic),
        };
        let brokers = &self.brokers;
        format!(
            r#"
[[sink]]
name = "{name}"
pipeline = "{stream}"
connector = "kafka"
format = "json"
[sink.properties]
"bootstrap.servers" = "{brokers}"
topic = "{topic}"
{exactly_once}"#
        )
    }

    /// The sinks of one checkpoint do not commit at the same moment, so these topics can be behind
    /// the ticks.
    fn require_side_outputs_once(&self, written: &Written, window: Duration) {
        let samples = (0..written.rows)
            .filter(|&id| is_sample(id))
            .map(|id| ("sample".to_owned(), id));
        let refused = (0..written.rows)
            .filter(|&id| self.refuses(id))
            .map(|id| ("row_error".to_owned(), id));
        let late = (0..LATE_ROWS).map(|id| ("late_row".to_owned(), id));
        let mut dead_letters = refused.chain(late).collect::<Vec<_>>();
        dead_letters.sort_unstable();
        for (topic, expected) in [
            (self.samples(), samples.collect::<Vec<_>>()),
            (self.dead_letters(), dead_letters),
        ] {
            let mut rows = Vec::new();
            wait_for(&format!("every row of {topic}"), window, || {
                rows = self.sorted_rows(&topic, "dead_letter_reason");
                rows.len() >= expected.len()
            });
            assert!(rows == expected, "{topic} must hold each row once");
            eprintln!("soak: {topic} holds each of its {} rows once", rows.len());
        }

        let topic = self.reports();
        let mut reports = Vec::new();
        wait_for("a report of every last total", window, || {
            reports = self.sorted_rows(&topic, "account");
            let mut last_totals = written.totals.iter();
            last_totals.all(|(account, &total)| {
                let report = (account.clone(), total);
                reports.binary_search(&report).is_ok()
            })
        });
        assert!(
            reports.windows(2).all(|pair| pair[0] < pair[1]),
            "{topic} must hold each total once"
        );
        eprintln!("soak: {topic} holds {} totals, each once", reports.len());
    }

    /// The text in `column` and the id of each row of a side output.
    fn sorted_rows(&self, topic: &str, column: &str) -> Vec<(String, i64)> {
        let rows = self.rows(topic).into_iter();
        let rows = rows.map(|row| {
            let text = row[column].as_str().unwrap_or("sample");
            (text.to_owned(), row["id"].as_i64().expect("an id"))
        });
        let mut rows = rows.collect::<Vec<_>>();
        rows.sort_unstable();
        rows
    }

    /// The rows of `topic` until now.
    pub(super) fn rows(&self, topic: &str) -> Vec<serde_json::Value> {
        let mut rows = Vec::new();
        read_output(&self.brokers, topic, &AtomicBool::new(true), |payload| {
            rows.push(serde_json::from_slice(payload).expect("a JSON row"));
        });
        rows
    }
}

/// Write the handler and its manifest under this name; returns the manifest's path.
fn write_handler(
    dir: &Path,
    name: &str,
    handler: &str,
    added_state_columns: &[&str],
    has_side_outputs: bool,
) -> PathBuf {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("ts", timestamp.clone(), false),
    ]));
    let mut descriptor = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython {
            handler_function: "handle".into(),
        },
        function_id: name.into(),
        pipeline_state_id: format!("{name}_v1"),
        implementation_digest: format!("{:x}", Sha256::digest(handler)),
        input_schema,
        output_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("total", DataType::Int64, false),
            Field::new("ticked", DataType::Boolean, false),
            Field::new("ts", timestamp, false),
        ])),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(
            std::iter::once("total")
                .chain(added_state_columns.iter().copied())
                .map(|column| Field::new(column, DataType::Int64, true))
                .collect::<Vec<_>>(),
        )),
        added_state_columns: added_state_columns
            .iter()
            .map(ToString::to_string)
            .collect(),
        timer_names: vec!["tick".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        named_outputs: Vec::new(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
    };
    if has_side_outputs {
        descriptor.named_outputs = ["samples", "reports"]
            .map(|name| NamedOutput {
                name: name.into(),
                schema: Arc::clone(&descriptor.input_schema),
                event_time_column: "ts".into(),
            })
            .into();
        descriptor.processing_time_timer_names.push("report".into());
        // Longer than the soak, so a total that is lost to it is an error.
        descriptor.state_ttl = Some(Duration::from_secs(24 * 60 * 60));
        descriptor.record_error_policy = RecordErrorPolicy::DeadLetter;
        descriptor.late_row_policy = LateRowPolicy::DeadLetter;
    }
    write_function(dir, handler, &descriptor)
}

/// Write the files of a function under its id, and return the manifest's path.
pub(super) fn write_function(
    dir: &Path,
    handler: &str,
    descriptor: &ProcessFunctionDescriptor,
) -> PathBuf {
    let manifest = dir.join(&descriptor.function_id).with_extension("json");
    std::fs::write(manifest.with_extension("py"), handler).expect("write the handler");
    let json = descriptor.to_manifest_json().expect("a valid manifest");
    std::fs::write(&manifest, json).expect("write the manifest");
    manifest
        .canonicalize()
        .expect("the manifest path as its worker shows it")
}

fn workload(topics: &Topics, manifest: &Path, worker: &str) -> String {
    let Topics {
        brokers,
        input,
        output,
        ..
    } = topics;
    let mut sinks = topics.sink(SINK, "account_ticks", output);
    if topics.has_side_outputs() {
        sinks += &topics.sink("samples_out", "account_ticks_samples", &topics.samples());
        sinks += &topics.sink("reports_out", "account_ticks_reports", &topics.reports());
        sinks += &topics.sink(
            "dead_letters_out",
            "account_ticks_dead_letter",
            &topics.dead_letters(),
        );
    }
    format!(
        r#"
[[process_function]]
source = "account_rows"
output = "account_ticks"
source_sql = """
CREATE SOURCE account_rows (account VARCHAR NOT NULL, id BIGINT NOT NULL, ts TIMESTAMP NOT NULL,
  WATERMARK FOR ts AS ts - INTERVAL '{delay}' SECOND)
FROM KAFKA ('bootstrap.servers' = '{brokers}', 'topic' = '{input}', 'group.id' = '{input}',
  'startup.mode' = 'earliest') FORMAT JSON
"""
manifest = "{manifest}"
{worker}
{sinks}"#,
        delay = WATERMARK_DELAY_MS / 1_000,
        manifest = manifest.display(),
    )
}

fn account_of(id: i64) -> String {
    format!("account-{}", id % ACCOUNTS)
}

fn input_row(account: &str, id: i64, at_ms: i64) -> String {
    format!(r#"{{"account":"{account}","id":{id},"ts":{at_ms}}}"#)
}

/// What the function must end up with.
pub(super) struct Written {
    pub(super) rows: i64,
    /// Of the rows that the handler does not refuse.
    totals: BTreeMap<String, i64>,
    /// The time in the first row of each account.
    started_ms: i64,
    /// The watermark that the closing rows bring.
    closed_at_ms: i64,
}

impl Written {
    fn added_rows(&self) -> i64 {
        self.totals.values().map(|total| total / ONE_ROW).sum()
    }
}

/// Rows round-robin over the partitions: one of each account on each partition at once, then paced.
pub(super) struct AccountWriter {
    topics: Topics,
    silent: Arc<AtomicBool>,
    started_ms: i64,
    rows: InputProducer,
}

impl AccountWriter {
    pub(super) fn spawn(topics: &Topics, rps: u64) -> Self {
        let silent = Arc::new(AtomicBool::new(false));
        let (is_silent, partitions) = (Arc::clone(&silent), topics.input_partitions);
        let (brokers, input) = (topics.brokers.clone(), topics.input.clone());
        let started_ms = Utc::now().timestamp_millis();
        let first_rows = topics.first_rows();
        let burst = first_rows.unsigned_abs();
        let rows = InputProducer::spawn(brokers, input, burst, rps, move |id| {
            let id = i64::try_from(id).expect("a row id fits i64");
            let mut partition = i32::try_from(id % i64::from(partitions)).expect("a partition");
            if partition == SILENT_PARTITION && is_silent.load(Ordering::Acquire) {
                partition = (SILENT_PARTITION + 1) % partitions;
            }
            // The first row of an account can come from any partition, so all of them start alike.
            let at_ms = if id < first_rows {
                started_ms
            } else {
                Utc::now().timestamp_millis()
            };
            InputRow {
                partition,
                payload: input_row(&account_of(id), id, at_ms),
            }
        });
        Self {
            topics: topics.clone(),
            silent,
            started_ms,
            rows,
        }
    }

    pub(super) fn assert_running(&mut self) {
        self.rows.assert_running();
    }

    fn set_silent(&self, silent: bool) {
        self.silent.store(silent, Ordering::Release);
    }

    /// Send rows an hour behind the first one.
    fn send_late_rows(&self) {
        let at_ms = Utc::now().timestamp_millis() - 3_600_000;
        let rows = (0..LATE_ROWS).map(|id| {
            let partition = i32::try_from(id).expect("a small id") % self.topics.input_partitions;
            let account = account_of(id);
            let row = input_row(&account, id, at_ms);
            (partition, account, row)
        });
        self.topics.send_input(&rows.collect::<Vec<_>>());
    }

    /// Stop the rows and take the watermark past the last one on every partition.
    pub(super) fn close(self) -> Written {
        let rows = i64::try_from(self.rows.stop()).expect("the row count fits i64");
        let closed_at_ms = Utc::now().timestamp_millis() + CLOSING_GAP_MS;
        let row = input_row(CLOSING_ACCOUNT, 0, closed_at_ms + WATERMARK_DELAY_MS);
        let closing = (0..self.topics.input_partitions)
            .map(|partition| (partition, CLOSING_ACCOUNT.to_owned(), row.clone()));
        self.topics.send_input(&closing.collect::<Vec<_>>());
        let mut totals = BTreeMap::new();
        for id in (0..rows).filter(|&id| !self.topics.refuses(id)) {
            *totals.entry(account_of(id)).or_default() += ONE_ROW + id;
        }
        Written {
            rows,
            totals,
            started_ms: self.started_ms,
            closed_at_ms,
        }
    }
}

/// Everything the function published.
#[derive(Default)]
struct Published {
    /// The total of each tick of an account, by its time. A replayed tick replaces the earlier one.
    ticks: BTreeMap<String, BTreeMap<i64, i64>>,
    replayed_ticks: i64,
    /// The totals of an account after each of its rows, and again after each replay of a row.
    additions: BTreeMap<String, Vec<i64>>,
}

impl Published {
    fn add(&mut self, payload: &[u8]) {
        let row: serde_json::Value = serde_json::from_slice(payload).expect("a JSON output row");
        let account = row["account"].as_str().expect("account");
        if account == CLOSING_ACCOUNT {
            return;
        }
        let total = row["total"].as_i64().expect("total");
        if !row["ticked"].as_bool().expect("ticked") {
            let additions = self.additions.entry(account.to_owned()).or_default();
            additions.push(total);
            return;
        }
        let at_ms = json_timestamp_ms(&row, "ts", "tick").unwrap_or_else(|error| panic!("{error}"));
        let ticks = self.ticks.entry(account.to_owned()).or_default();
        self.replayed_ticks += i64::from(ticks.insert(at_ms, total).is_some());
    }

    fn last_totals(&self) -> BTreeMap<String, i64> {
        let ticks = self.ticks.iter();
        ticks
            .filter_map(|(account, ticks)| {
                let (_, total) = ticks.last_key_value()?;
                Some((account.clone(), *total))
            })
            .collect()
    }

    fn additions(&self) -> i64 {
        let additions = self.additions.values().map(Vec::len).sum::<usize>();
        i64::try_from(additions).expect("the row count fits i64")
    }

    /// Every account ticked in each second from the first tick to the last one, which holds every
    /// row once.
    fn require_ticks(&self, written: &Written, first_tick_ms: i64, last_tick_ms: i64) {
        let expected =
            usize::try_from((last_tick_ms - first_tick_ms) / TICK_MS + 1).expect("a tick count");
        for (account, total) in &written.totals {
            let ticks = &self.ticks[account];
            assert_eq!(
                ticks.last_key_value(),
                Some((&last_tick_ms, total)),
                "{account} must close with every row once"
            );
            assert_eq!(
                ticks.range(first_tick_ms..).count(),
                expected,
                "{account} must tick every second from {first_tick_ms}"
            );
        }
    }

    /// From the first one that the topic holds, every row added to its account and every tick
    /// reached it once only.
    fn require_no_repeats(&self, last_totals: &BTreeMap<String, i64>) {
        assert_eq!(self.replayed_ticks, 0, "ticks were published again");
        for (account, last) in last_totals {
            let additions = self.additions[account].iter().map(|total| total / ONE_ROW);
            let rows = additions.collect::<BTreeSet<_>>();
            assert_eq!(
                rows.len(),
                self.additions[account].len(),
                "{account} published rows again"
            );
            let first = *rows.first().expect("an account with rows");
            assert!(
                rows.into_iter().eq(first..=last / ONE_ROW),
                "{account} did not publish every row from {first}"
            );
        }
    }
}

/// Reads a topic of the function's output from its beginning.
struct TickReader {
    published: Arc<Mutex<Published>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl TickReader {
    fn spawn(brokers: &str, topic: &str) -> Self {
        let published = Arc::<Mutex<Published>>::default();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (published, stop) = (Arc::clone(&published), Arc::clone(&stop));
            let (brokers, topic) = (brokers.to_owned(), topic.to_owned());
            std::thread::spawn(move || {
                read_output(&brokers, &topic, &stop, |payload| {
                    published.lock().expect("published rows").add(payload);
                });
            })
        };
        Self {
            published,
            stop,
            handle: Some(handle),
        }
    }

    fn assert_running(&self) {
        assert!(
            self.handle.as_ref().is_some_and(|rows| !rows.is_finished()),
            "the output reader stopped before the soak completed"
        );
    }

    fn latest_ms(&self) -> Option<i64> {
        let published = self.published.lock().expect("published rows");
        let latest = published
            .ticks
            .values()
            .filter_map(|ticks| ticks.last_key_value());
        latest.map(|(at_ms, _)| *at_ms).max()
    }

    fn last_totals(&self) -> BTreeMap<String, i64> {
        self.published.lock().expect("published rows").last_totals()
    }

    fn accounts_ticked_at(&self, at_ms: i64) -> usize {
        let published = self.published.lock().expect("published rows");
        published
            .ticks
            .values()
            .filter(|ticks| ticks.contains_key(&at_ms))
            .count()
    }

    /// Read the topic to its end and return what it held.
    fn finish(mut self) -> Published {
        self.stop.store(true, Ordering::Release);
        let handle = self.handle.take().expect("the reader runs until it ends");
        handle.join().expect("the output reader failed");
        std::mem::take(&mut *self.published.lock().expect("published rows"))
    }
}

impl Drop for TickReader {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}
