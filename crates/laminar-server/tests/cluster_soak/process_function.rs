//! Three-node at-least-once soak of a Python process function between two Kafka topics. Every node
//! supervises its own worker and runs the function for the accounts it owns. The handler adds each
//! row to its account's total and ticks once for every second of event time that passes.
//!
//! The leader and followers are hard-killed inside a checkpoint, the leader is then frozen until it
//! is fenced, one node loses its worker, and a node leaves on SIGTERM and rejoins while one input
//! partition is silent past the idle timeout. A node that then starts with a new handler must be
//! refused beside the running ones, and all nodes must continue with it after a full stop. At the
//! end each account must have ticked for every second, up to the same last one, and that tick must
//! hold every produced row once, although rows are replayed after a fault. A row sent behind the
//! watermark must be counted and added to nothing, and no killed server may leave its worker behind.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,process-remote --test cluster_soak \
//!   process_function::three_node_process_function_kill9_soak -- --ignored --exact --nocapture
//! ```
//!
//! `LAMINAR_PROCESS_PYTHON` names a Python that has `python/laminardb_process/requirements.lock`
//! installed. The other settings are those of `multi_writer_sinks`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::Utc;
use laminar_db::process_function::{
    ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime, RecordErrorPolicy,
};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use sha2::{Digest, Sha256};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, pause_round, per_node, rejoin, steady_phase, SoakSettings,
};
use super::multi_writer_sinks::{InputProducer, InputRow};
use super::paused_leader::{signal, PauseGate};
use super::{
    assert_running_nodes, cluster_kafka_partition_count, json_timestamp_ms, kafka_create_topic,
    produce_temporal_payloads, scoped_soak_storage_url, soak_run_id, wait_for,
    wait_for_converged_durable_checkpoint, DurableCheckpointStatus, JoinDelivery, Node,
    ResolvedExecutable, NODES, SOAK_SOURCE_IDLE_TIMEOUT,
};

/// Prime, so that each account's rows are spread over every partition.
const ACCOUNTS: i64 = 61;
const OUTPUT_PARTITIONS: i32 = 4;
/// Goes silent while a node leaves and rejoins.
const SILENT_PARTITION: i32 = 0;
/// A total holds its number of rows above this bit and the sum of their ids below it.
const ONE_ROW: i64 = 1 << 40;
const TICK_MS: i64 = 1_000;
/// Covers the disorder between partitions that are read again after a fault.
const WATERMARK_DELAY_MS: i64 = 60_000;
/// How far the closing rows take the watermark past the last row.
const CLOSING_GAP_MS: i64 = 30_000;
/// Its rows only take the watermark past every other row.
const CLOSING_ACCOUNT: &str = "closing";
const LATE_ROWS: i64 = 100;
/// Grows on every node whose function publishes.
const EVENTS_EMITTED: &str = "laminardb_events_emitted_total";
const LATE_ROW_COUNTERS: [&str; 2] = [
    "laminardb_events_dropped_total",
    "laminardb_process_late_rows_total",
];

const HANDLER: &str = r#"import pyarrow as pa

from laminardb_process import ActivationResult, Mutation, TimerSet

ONE_ROW = 1 << 40
TICK_US = 1_000_000
OUTPUT = pa.schema([
    pa.field("account", pa.utf8(), nullable=False),
    pa.field("total", pa.int64(), nullable=False),
    pa.field("ticked", pa.bool_(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def handle(activations):
    return tuple(_apply(activation) for activation in activations)


def _apply(activation):
    at_us = activation.event_time_us
    ticked = activation.timer_name is not None
    total = activation.state.value or 0
    if not ticked:
        total += ONE_ROW + activation.input.column(1)[0].as_py()
    timers = ()
    if ticked or not activation.state.present:
        timers = (TimerSet("tick", at_us - at_us % TICK_US + TICK_US),)
    row = pa.record_batch([
        pa.array([activation.key_text], type=pa.utf8()),
        pa.array([total], type=pa.int64()),
        pa.array([ticked], type=pa.bool_()),
        pa.array([at_us], type=pa.timestamp("us")),
    ], schema=OUTPUT)
    return ActivationResult(activation.id, (row,), Mutation.set(total), timers)
"#;

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python workers with Kafka and S3"]
fn three_node_process_function_kill9_soak() {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(JoinDelivery::AtLeastOnce);
    let brokers = std::env::var("LAMINAR_SOAK_KAFKA_SOURCE_BROKERS")
        .expect("the process function soak requires LAMINAR_SOAK_KAFKA_SOURCE_BROKERS");
    let run_id = soak_run_id();
    let topics = Topics {
        input: format!("soak-process-in-{run_id}"),
        output: format!("soak-process-out-{run_id}"),
        input_partitions: cluster_kafka_partition_count(),
        brokers,
    };
    assert!(
        topics.input_partitions > 1,
        "one input partition goes silent, so the soak needs at least two"
    );
    kafka_create_topic(&topics.brokers, &topics.input, topics.input_partitions);
    kafka_create_topic(&topics.brokers, &topics.output, OUTPUT_PARTITIONS);

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: process function node logs in {}", log_dir.display());
    let manifest = write_handler(dir.path(), HANDLER);
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints"),
        "",
        &workload(&topics, dir.path(), &manifest),
    );
    let mut writer = AccountWriter::spawn(&topics, settings.rps);
    let ticks = TickReader::spawn(&topics);

    let mut latest = boot(
        &mut nodes,
        &mut || writer.assert_running(),
        &settings,
        EVENTS_EMITTED,
    );
    let mut killed_followers = BTreeSet::new();
    for round in 0..settings.kills {
        (_, latest) = kill_round(
            &mut nodes,
            &mut || writer.assert_running(),
            round,
            &mut killed_followers,
            &settings,
            EVENTS_EMITTED,
            latest,
        );
        require_one_worker_per_node(&manifest);
    }
    // Only debug builds compile the gate.
    if cfg!(debug_assertions) {
        latest = pause_round(
            &mut nodes,
            &mut || writer.assert_running(),
            PauseGate::CommittedIndex,
            &settings,
            EVENTS_EMITTED,
            latest,
        );
    }
    latest = lose_a_worker(&mut nodes, &mut writer, &manifest, &settings, latest);
    latest = rescale_with_a_silent_partition(&mut nodes, &mut writer, &ticks, &settings, latest);
    write_handler(dir.path(), &format!("{HANDLER}\n# The second version.\n"));
    latest = upgrade_the_handler(&mut nodes, &mut writer, &settings, latest);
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
            ticks.accounts_ticked_at(last_tick_ms) == written.totals.len()
        },
    );
    let replayed = ticks
        .finish()
        .require_every_row_once(&written, last_tick_ms);
    eprintln!(
        "soak: process function across {NODES} nodes: rows={} replayed={replayed} kills={} \
         (followers {killed_followers:?})",
        written.rows, settings.kills
    );
}

/// Kill one node's worker, require its server to stop itself with an error, and start it again.
fn lose_a_worker(
    nodes: &mut [Node],
    writer: &mut AccountWriter,
    manifest: &Path,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let server = nodes[0].child.as_ref().expect("the server runs").id();
    let workers = processes(&["-P", &server.to_string(), "-f"], manifest);
    let [worker] = workers[..] else {
        panic!("node 0 must supervise one worker, not {workers:?}");
    };
    signal(worker, "KILL");
    let status = wait_for_exit(&mut nodes[0], settings.recovery_ceiling);
    assert!(!status.success(), "a server without its worker must fail");
    let survived = wait_for_converged_durable_checkpoint(
        nodes,
        Instant::now() + settings.recovery_ceiling,
        "survivor progress after a node lost its worker",
        Some(latest),
    );
    rejoin(
        nodes,
        &mut || writer.assert_running(),
        0,
        settings,
        EVENTS_EMITTED,
        survived,
    )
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
    writer: &mut AccountWriter,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let upgraded = nodes.len() - 1;
    terminate(&mut nodes[upgraded], settings);
    let permit = nodes[upgraded].verify_executable_for_spawn();
    let logged = nodes[upgraded].log_len();
    nodes[upgraded].spawn(permit);
    let status = wait_for_exit(&mut nodes[upgraded], settings.recovery_ceiling);
    assert!(!status.success(), "a second handler joined the cluster");
    assert!(
        nodes[upgraded]
            .log_since(logged)
            .contains("the process function manifests of this node"),
        "node {upgraded} must name the handler as the reason why it stopped"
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

/// Stop a node with SIGTERM and require a clean exit.
fn terminate(node: &mut Node, settings: &SoakSettings) {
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

#[derive(Clone)]
struct Topics {
    brokers: String,
    input: String,
    output: String,
    input_partitions: i32,
}

impl Topics {
    /// Send rows as (partition, key, payload) and wait until Kafka has them.
    fn send_input(&self, rows: &[(i32, String, String)]) {
        produce_temporal_payloads(&self.brokers, &self.input, self.input_partitions, rows);
    }
}

/// Write the handler and its manifest; returns the manifest's path.
fn write_handler(dir: &Path, handler: &str) -> PathBuf {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let descriptor = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython,
        function_id: "account_ticks".into(),
        pipeline_state_id: "account_ticks_v1".into(),
        implementation_digest: format!("{:x}", Sha256::digest(handler)),
        input_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("ts", timestamp.clone(), false),
        ])),
        output_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("total", DataType::Int64, false),
            Field::new("ticked", DataType::Boolean, false),
            Field::new("ts", timestamp, false),
        ])),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        value_state_name: "total".into(),
        timer_names: vec!["tick".into()],
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
    };
    std::fs::write(dir.join("account_ticks.py"), handler).expect("write the handler");
    let manifest = dir.join("manifest.json");
    let json = descriptor.to_manifest_json().expect("a valid manifest");
    std::fs::write(&manifest, json).expect("write the manifest");
    manifest
        .canonicalize()
        .expect("the manifest path as its worker shows it")
}

fn workload(topics: &Topics, dir: &Path, manifest: &Path) -> String {
    let python = std::env::var("LAMINAR_PROCESS_PYTHON").unwrap_or_else(|_| "python3".into());
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/laminardb_process");
    let Topics {
        brokers,
        input,
        output,
        ..
    } = topics;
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
handler_file = "{dir}/account_ticks.py"
function = "handle"
python = "{python}"
python_paths = ["{sdk}"]

[[sink]]
name = "ticks_out"
pipeline = "account_ticks"
connector = "kafka"
format = "json"
[sink.properties]
"bootstrap.servers" = "{brokers}"
topic = "{output}"
"#,
        delay = WATERMARK_DELAY_MS / 1_000,
        manifest = manifest.display(),
        dir = dir.display(),
        sdk = sdk.display(),
    )
}

fn account_of(id: i64) -> String {
    format!("account-{}", id % ACCOUNTS)
}

fn input_row(account: &str, id: i64, at_ms: i64) -> String {
    format!(r#"{{"account":"{account}","id":{id},"ts":{at_ms}}}"#)
}

/// What the function must end up with.
struct Written {
    rows: i64,
    totals: BTreeMap<String, i64>,
    /// When every partition had a row of every account. Partitions are read in order, so whichever
    /// row of an account comes first is not later.
    started_by_ms: i64,
    /// The watermark that the closing rows bring.
    closed_at_ms: i64,
}

/// Paced rows with the current time, round-robin over the partitions.
struct AccountWriter {
    topics: Topics,
    silent: Arc<AtomicBool>,
    started_by_ms: Arc<AtomicI64>,
    rows: InputProducer,
}

impl AccountWriter {
    fn spawn(topics: &Topics, rps: u64) -> Self {
        let silent = Arc::new(AtomicBool::new(false));
        let (is_silent, partitions) = (Arc::clone(&silent), topics.input_partitions);
        let (brokers, input) = (topics.brokers.clone(), topics.input.clone());
        let started_by_ms = Arc::new(AtomicI64::new(i64::MIN));
        let started_by = Arc::clone(&started_by_ms);
        let rows = InputProducer::spawn(brokers, input, rps, move |id| {
            let id = i64::try_from(id).expect("a row id fits i64");
            let mut partition = i32::try_from(id % i64::from(partitions)).expect("a partition");
            if partition == SILENT_PARTITION && is_silent.load(Ordering::Acquire) {
                partition = (SILENT_PARTITION + 1) % partitions;
            }
            let at_ms = Utc::now().timestamp_millis();
            if id < ACCOUNTS * i64::from(partitions) {
                started_by.store(at_ms, Ordering::Release);
            }
            InputRow {
                partition,
                payload: input_row(&account_of(id), id, at_ms),
            }
        });
        Self {
            topics: topics.clone(),
            silent,
            started_by_ms,
            rows,
        }
    }

    fn assert_running(&mut self) {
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
    fn close(self) -> Written {
        let rows = i64::try_from(self.rows.stop()).expect("the row count fits i64");
        let closed_at_ms = Utc::now().timestamp_millis() + CLOSING_GAP_MS;
        let row = input_row(CLOSING_ACCOUNT, 0, closed_at_ms + WATERMARK_DELAY_MS);
        let closing = (0..self.topics.input_partitions)
            .map(|partition| (partition, CLOSING_ACCOUNT.to_owned(), row.clone()));
        self.topics.send_input(&closing.collect::<Vec<_>>());
        let mut totals = BTreeMap::new();
        for id in 0..rows {
            *totals.entry(account_of(id)).or_default() += ONE_ROW + id;
        }
        Written {
            rows,
            totals,
            started_by_ms: self.started_by_ms.load(Ordering::Acquire),
            closed_at_ms,
        }
    }
}

/// Everything the function published.
#[derive(Default)]
struct Published {
    /// The total of each tick of an account, by its time. A replayed tick replaces the earlier one.
    ticks: BTreeMap<String, BTreeMap<i64, i64>>,
    /// Once per row and again for each replay of it.
    additions: i64,
}

impl Published {
    fn add(&mut self, payload: &[u8]) {
        let row: serde_json::Value = serde_json::from_slice(payload).expect("a JSON output row");
        let account = row["account"].as_str().expect("account");
        if account == CLOSING_ACCOUNT {
            return;
        }
        if !row["ticked"].as_bool().expect("ticked") {
            self.additions += 1;
            return;
        }
        let at_ms = json_timestamp_ms(&row, "ts", "tick").unwrap_or_else(|error| panic!("{error}"));
        let total = row["total"].as_i64().expect("total");
        let ticks = self.ticks.entry(account.to_owned()).or_default();
        ticks.insert(at_ms, total);
    }

    /// Returns how many rows were added again after a fault.
    fn require_every_row_once(&self, written: &Written, last_tick_ms: i64) -> i64 {
        for (account, total) in &written.totals {
            let ticks = &self.ticks[account];
            assert_eq!(
                ticks.last_key_value(),
                Some((&last_tick_ms, total)),
                "{account} must close with every row once"
            );
            let first = *ticks.first_key_value().expect("a tick").0;
            assert!(
                first <= written.started_by_ms + TICK_MS,
                "{account} must tick from its first row, not from {first}"
            );
            let expected = usize::try_from((last_tick_ms - first) / TICK_MS + 1).expect("a count");
            assert_eq!(ticks.len(), expected, "{account} must tick every second");
        }
        self.additions - written.rows
    }
}

/// Reads the output topic from its beginning.
struct TickReader {
    published: Arc<Mutex<Published>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl TickReader {
    fn spawn(topics: &Topics) -> Self {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &topics.brokers)
            .set("group.id", &topics.output)
            .set("enable.auto.commit", "false")
            .create()
            .expect("output reader");
        let mut assignment = TopicPartitionList::new();
        for partition in 0..OUTPUT_PARTITIONS {
            assignment
                .add_partition_offset(&topics.output, partition, Offset::Beginning)
                .expect("output offset");
        }
        consumer.assign(&assignment).expect("assign the output");
        let published = Arc::<Mutex<Published>>::default();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (published, stop) = (Arc::clone(&published), Arc::clone(&stop));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let Some(message) = consumer.poll(Duration::from_millis(200)) else {
                        continue;
                    };
                    let message = message.expect("read the output");
                    let payload = message.payload().expect("an output row");
                    published.lock().expect("published rows").add(payload);
                }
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

    fn accounts_ticked_at(&self, at_ms: i64) -> usize {
        let published = self.published.lock().expect("published rows");
        published
            .ticks
            .values()
            .filter(|ticks| ticks.contains_key(&at_ms))
            .count()
    }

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
