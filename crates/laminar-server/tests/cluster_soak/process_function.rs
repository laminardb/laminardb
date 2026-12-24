//! Three-node at-least-once soak of a Python process function between two Kafka topics. Every node
//! supervises its own worker and runs the function for the accounts it owns. The handler adds each
//! row to its account's total and ticks once for every second of event time that passes.
//!
//! The leader and followers are hard-killed inside a checkpoint, the leader is then frozen until it
//! is fenced, one node loses its worker, and a node leaves on SIGTERM and rejoins while one input
//! partition is silent past the idle timeout. At the end each account must have ticked for every
//! second, up to the same last one, and that tick must hold every produced row once, although rows
//! are replayed after a fault. A row sent behind the watermark must be counted and added to nothing,
//! and no killed server may leave its worker behind.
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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use laminar_db::process_function::{
    ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime, RecordErrorPolicy,
};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use sha2::{Digest, Sha256};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, pause_round, per_node, rejoin, steady_phase, SoakSettings,
};
use super::paused_leader::{signal, PauseGate};
use super::{
    assert_running_nodes, cluster_kafka_partition_count, kafka_create_topic,
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    DurableCheckpointStatus, JoinDelivery, Node, ResolvedExecutable, NODES,
    SOAK_SOURCE_IDLE_TIMEOUT,
};

/// Prime, so that each account's rows are spread over every partition.
const ACCOUNTS: i64 = 61;
const OUTPUT_PARTITIONS: i32 = 4;
/// Goes silent while a node leaves and rejoins.
const SILENT_PARTITION: i32 = 0;
/// A total holds its number of rows above this bit and the sum of their ids below it.
const ROW_COUNT: i64 = 1 << 40;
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

ROW_COUNT = 1 << 40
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
        total += ROW_COUNT + activation.input.column(1)[0].as_py()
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
        partitions: cluster_kafka_partition_count(),
        brokers,
    };
    kafka_create_topic(&topics.brokers, &topics.input, topics.partitions);
    kafka_create_topic(&topics.brokers, &topics.output, OUTPUT_PARTITIONS);

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: process function node logs in {}", log_dir.display());
    let manifest = write_handler(dir.path());
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints"),
        "",
        &workload(&topics, dir.path(), &manifest),
    );
    let writer = AccountWriter::spawn(&topics, settings.rps);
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
    // Pausing signals the process, which only Unix does, at gates only debug builds compile.
    if cfg!(unix) && cfg!(debug_assertions) {
        latest = pause_round(
            &mut nodes,
            &mut || writer.assert_running(),
            PauseGate::CommittedIndex,
            &settings,
            EVENTS_EMITTED,
            latest,
        );
    }
    latest = lose_a_worker(&mut nodes, &writer, &manifest, &settings, latest);
    latest = rescale_with_a_silent_partition(&mut nodes, &writer, &ticks, &settings, latest);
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
    writer: &AccountWriter,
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
    writer: &AccountWriter,
    ticks: &TickReader,
    settings: &SoakSettings,
    latest: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let silent_since_ms = writer.silence_partition(true);
    let leaving = nodes.len() - 1;
    let server = nodes[leaving].child.as_ref().expect("the server runs").id();
    signal(server, "TERM");
    let status = wait_for_exit(&mut nodes[leaving], settings.recovery_ceiling);
    assert!(status.success(), "node {leaving} left with {status}");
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
            ticks.latest_ms() > silent_since_ms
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
    writer.silence_partition(false);
    eprintln!(
        "soak: node {leaving} left and rejoined while partition {SILENT_PARTITION} was silent"
    );
    rejoined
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
    /// Of the input.
    partitions: i32,
}

impl Topics {
    fn producer(&self) -> BaseProducer {
        ClientConfig::new()
            .set("bootstrap.servers", &self.brokers)
            .set("enable.idempotence", "true")
            .set("linger.ms", "5")
            .create()
            .expect("producer")
    }

    fn send_input(
        &self,
        producer: &BaseProducer,
        partition: i32,
        account: &str,
        id: i64,
        at_ms: i64,
    ) {
        let row = format!(r#"{{"account":"{account}","id":{id},"ts":{at_ms}}}"#);
        producer
            .send(
                BaseRecord::<(), _>::to(&self.input)
                    .partition(partition)
                    .payload(&row),
            )
            .map_err(|(error, _)| error)
            .expect("enqueue a row");
    }
}

/// Write the handler and its manifest; returns the manifest's path.
fn write_handler(dir: &Path) -> PathBuf {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let descriptor = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython,
        function_id: "account_ticks".into(),
        pipeline_state_id: "account_ticks_v1".into(),
        implementation_digest: format!("{:x}", Sha256::digest(HANDLER)),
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
    std::fs::write(dir.join("account_ticks.py"), HANDLER).expect("write the handler");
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

fn now_ms() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970");
    i64::try_from(elapsed.as_millis()).expect("milliseconds fit i64")
}

fn account_of(id: i64) -> String {
    format!("account-{}", id % ACCOUNTS)
}

/// What the function must end up with.
struct Written {
    rows: i64,
    totals: BTreeMap<String, i64>,
    /// The watermark that the closing rows bring.
    closed_at_ms: i64,
}

/// Paced rows with ids `0..` and the current time, round-robin over the partitions.
struct AccountWriter {
    topics: Topics,
    silent: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<i64>>,
}

impl AccountWriter {
    fn spawn(topics: &Topics, rps: u64) -> Self {
        let silent = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (topics, silent, stop) = (topics.clone(), Arc::clone(&silent), Arc::clone(&stop));
            std::thread::spawn(move || write_rows(&topics, rps, &silent, &stop))
        };
        Self {
            topics: topics.clone(),
            silent,
            stop,
            handle: Some(handle),
        }
    }

    fn assert_running(&self) {
        assert!(
            self.handle.as_ref().is_some_and(|rows| !rows.is_finished()),
            "the Kafka writer stopped before the soak completed"
        );
    }

    /// Returns the event time from which on the partition is silent or not.
    fn silence_partition(&self, silent: bool) -> i64 {
        self.silent.store(silent, Ordering::Release);
        now_ms()
    }

    /// Send rows an hour behind the first one.
    fn send_late_rows(&self) {
        let at_ms = now_ms() - 3_600_000;
        let producer = self.topics.producer();
        for id in 0..LATE_ROWS {
            let partition = i32::try_from(id).expect("small id") % self.topics.partitions;
            self.topics
                .send_input(&producer, partition, &account_of(id), id, at_ms);
        }
        producer
            .flush(Duration::from_secs(10))
            .expect("flush the late rows");
    }

    /// Stop the rows and take the watermark past the last one on every partition.
    fn close(mut self) -> Written {
        self.stop.store(true, Ordering::Release);
        let handle = self.handle.take().expect("the writer runs until it closes");
        let rows = handle.join().expect("the Kafka writer failed");
        let closed_at_ms = now_ms() + CLOSING_GAP_MS;
        let producer = self.topics.producer();
        for partition in 0..self.topics.partitions {
            let at_ms = closed_at_ms + WATERMARK_DELAY_MS;
            self.topics
                .send_input(&producer, partition, CLOSING_ACCOUNT, 0, at_ms);
        }
        producer
            .flush(Duration::from_secs(10))
            .expect("flush the closing rows");
        let mut totals = BTreeMap::new();
        for id in 0..rows {
            *totals.entry(account_of(id)).or_default() += ROW_COUNT + id;
        }
        Written {
            rows,
            totals,
            closed_at_ms,
        }
    }
}

impl Drop for AccountWriter {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn write_rows(topics: &Topics, rps: u64, silent: &AtomicBool, stop: &AtomicBool) -> i64 {
    let producer = topics.producer();
    let interval = Duration::from_secs_f64(1.0 / rps as f64);
    let start = Instant::now();
    let mut id = 0_i64;
    while !stop.load(Ordering::Acquire) {
        let mut partition = i32::try_from(id % i64::from(topics.partitions)).expect("partition");
        if partition == SILENT_PARTITION && silent.load(Ordering::Acquire) {
            partition = (SILENT_PARTITION + 1) % topics.partitions;
        }
        topics.send_input(&producer, partition, &account_of(id), id, now_ms());
        id += 1;
        producer.poll(Duration::ZERO);
        let due = start + interval * u32::try_from(id).expect("soak row count fits u32");
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
    }
    producer
        .flush(Duration::from_secs(10))
        .expect("flush the input");
    id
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
    fn add(&mut self, payload: &[u8]) -> Option<i64> {
        let row: serde_json::Value = serde_json::from_slice(payload).expect("a JSON output row");
        let account = row["account"].as_str().expect("account");
        if account == CLOSING_ACCOUNT {
            return None;
        }
        if !row["ticked"].as_bool().expect("ticked") {
            self.additions += 1;
            return None;
        }
        let at_ms = event_time_ms(&row["ts"]);
        let total = row["total"].as_i64().expect("total");
        let ticks = self.ticks.entry(account.to_owned()).or_default();
        ticks.insert(at_ms, total);
        Some(at_ms)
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
            let expected = usize::try_from((last_tick_ms - first) / TICK_MS + 1).expect("a count");
            assert_eq!(ticks.len(), expected, "{account} must tick every second");
        }
        self.additions - written.rows
    }
}

/// The Kafka sink writes a timestamp as RFC 3339 text.
fn event_time_ms(value: &serde_json::Value) -> i64 {
    let text = value.as_str().expect("an event time");
    let parsed = arrow_cast::parse::string_to_timestamp_nanos(text).expect("an RFC 3339 time");
    parsed / 1_000_000
}

/// Reads the output topic from its beginning.
struct TickReader {
    published: Arc<Mutex<Published>>,
    latest_ms: Arc<AtomicI64>,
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
        let latest_ms = Arc::new(AtomicI64::new(i64::MIN));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (published, latest_ms) = (Arc::clone(&published), Arc::clone(&latest_ms));
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let Some(message) = consumer.poll(Duration::from_millis(200)) else {
                        continue;
                    };
                    let message = message.expect("read the output");
                    let payload = message.payload().expect("an output row");
                    let tick = published.lock().expect("published rows").add(payload);
                    if let Some(at_ms) = tick {
                        latest_ms.fetch_max(at_ms, Ordering::AcqRel);
                    }
                }
            })
        };
        Self {
            published,
            latest_ms,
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

    fn latest_ms(&self) -> i64 {
        self.latest_ms.load(Ordering::Acquire)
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
