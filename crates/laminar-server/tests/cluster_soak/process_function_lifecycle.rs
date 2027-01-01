//! Three-node soaks that give a running cluster a Python process function and take it away again.
//!
//! The cluster starts without the function and forwards every row of its Kafka input to a topic.
//! While rows arrive, its nodes restart one after another with the function in their configuration:
//! each offers it, and none runs it. One topology change then creates the function, a window over it
//! and a sink for each. The leader and a follower are hard-killed inside a checkpoint. A second
//! change drops all of them, and a third one creates them again with other topics. Every node is
//! killed after that change has committed and before its target takes rows.
//!
//! The function gives each row of an account the next number. For each of its two lives its topic
//! must hold an unbroken run of the rows of every partition, and the rows of each account must have
//! the numbers from one on: the second life starts empty, after the rows of the first one. The
//! windows of the second life must count each of its rows, and the forwarded rows must be the whole
//! input. Exactly-once, each topic must hold each row once only.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,process-remote --test cluster_soak \
//!   process_function_lifecycle::three_node_process_function_lifecycle_soak \
//!   -- --ignored --exact --nocapture
//! # or process_function_lifecycle::three_node_exactly_once_process_function_lifecycle_soak
//! ```
//!
//! The settings are those of `process_function`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use laminar_core::cluster::control::{
    TopologyAdmissionPhase, TopologyOperationId, TopologyVersion,
};
use laminar_db::process_function::{
    LateRowPolicy, ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime,
    RecordErrorPolicy,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, rejoin, steady_phase, SoakSettings, EVENTS_INGESTED,
};
use super::multi_writer_sinks::{
    admit_migration, migrate_topology, operation_status, two_checkpoints_after,
};
use super::process_function::{
    terminate, write_function, AccountWriter, Topics, Workers, CLOSING_ACCOUNT, WATERMARK_DELAY_MS,
};
use super::{
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    DurableCheckpointStatus, JoinDelivery, Node, ResolvedExecutable, NODES,
};

const FUNCTION: &str = "numbered_rows";
/// In the order in which one change can drop them.
const DROPS: [&str; 4] = [
    "DROP SINK windows_out",
    "DROP SINK numbered_rows_out",
    "DROP STREAM rows_per_window",
    "DROP STREAM numbered_rows",
];

const HANDLER: &str = r#"import pyarrow as pa

from laminardb_process import ActivationRows, Changes

OUTPUT = pa.schema([
    pa.field("account", pa.utf8(), nullable=False),
    pa.field("id", pa.int64(), nullable=False),
    pa.field("number", pa.int64(), nullable=False),
    pa.field("ts", pa.timestamp("us"), nullable=False),
])


def handle(call):
    handled = call.state.column("handled").to_pylist()
    numbers = []
    for account in call.key_indices.to_pylist():
        handled[account] = (handled[account] or 0) + 1
        numbers.append(handled[account])
    numbers = pa.array(numbers, pa.int64())
    account, id, ts = (call.rows.column(name) for name in ("account", "id", "ts"))
    return Changes(output=ActivationRows(pa.record_batch([account, id, numbers, ts], schema=OUTPUT)),
                   state=ActivationRows(pa.record_batch([numbers], schema=call.state.schema)))
"#;

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python workers with Kafka and S3"]
fn three_node_process_function_lifecycle_soak() {
    lifecycle_soak(JoinDelivery::AtLeastOnce);
}

#[test]
#[ignore = "spawns 3 real laminardb processes and their Python workers with Kafka and S3"]
fn three_node_exactly_once_process_function_lifecycle_soak() {
    lifecycle_soak(JoinDelivery::ExactlyOnce);
}

fn lifecycle_soak(delivery: JoinDelivery) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(delivery);
    let run_id = soak_run_id();
    let topics = Topics::with_input(delivery, &run_id);
    let lives = ["first", "second"].map(|life| Life::new(&topics, life));
    topics.create_output(&topics.output);

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!(
        "soak: process function lifecycle node logs in {}",
        log_dir.display()
    );
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints"),
        "",
        &workload_without_function(&topics),
    );
    let mut writer = AccountWriter::spawn(&topics, settings.rps);
    let booted = boot(
        &mut nodes,
        &mut || writer.assert_running(),
        &settings,
        EVENTS_INGESTED,
    );
    let section = function_section(dir.path());
    offer_on_each_node(&mut nodes, &mut writer, &section, &settings, booted);

    let [first, second] = &lives;
    let mut topology = TopologyVersion::BASELINE;
    let mut change = |nodes: &mut [Node], writer: &mut AccountWriter, statements| {
        let mut live = || writer.assert_running();
        let cut = migrate_topology(nodes, &mut live, &settings, topology, statements);
        topology = topology.successor().expect("a successor topology version");
        two_checkpoints_after(nodes, &settings, cut)
    };
    let before_first = last_forwarded_rows(&topics);
    let mut latest = change(&mut nodes, &mut writer, first.creation(&topics));
    require_function_on_every_node(&nodes, true);
    let mut killed_followers = BTreeSet::new();
    for round in 0..settings.kills {
        (_, latest) = kill_round(
            &mut nodes,
            &mut || writer.assert_running(),
            round,
            &mut killed_followers,
            &settings,
            EVENTS_INGESTED,
            latest,
        );
    }
    let drops = DROPS.map(str::to_owned).into();
    change(&mut nodes, &mut writer, drops);
    require_function_on_every_node(&nodes, false);

    let before_second = last_forwarded_rows(&topics);
    let creation = admit_migration(
        &mut nodes,
        &mut || writer.assert_running(),
        topology,
        second.creation(&topics),
    );
    kill_every_node_after_the_commit(&mut nodes, creation, &settings);
    latest = boot(
        &mut nodes,
        &mut || writer.assert_running(),
        &settings,
        EVENTS_INGESTED,
    );
    require_function_on_every_node(&nodes, true);
    steady_phase(
        &mut nodes,
        &mut || writer.assert_running(),
        settings.steady,
        EVENTS_INGESTED,
    );
    wait_for_converged_durable_checkpoint(
        &mut nodes,
        Instant::now() + settings.recovery_ceiling,
        "steady durable progress",
        Some(latest),
    );

    let written = writer.close();
    let window = settings.recovery_ceiling + Duration::from_secs(60);
    require_forwarded_rows(&topics, written.rows, window);
    let ended = first.require_rows(&topics);
    second.wait_for_the_last_rows(&topics, written.rows, window);
    let resumed = second.require_rows(&topics);
    for (partition, run) in &ended {
        assert!(
            before_second[partition] > run.last,
            "the cluster had handled no row of partition {partition} without the function"
        );
    }
    for (runs, before) in [(&ended, before_first), (&resumed, before_second)] {
        for (partition, last) in before {
            let first = runs[&partition].first;
            assert!(
                first > last,
                "the function read partition {partition} from id {first}, and the cluster had \
                 handled id {last} before it created the function"
            );
        }
    }
    second.require_windows(&topics, window);
    eprintln!(
        "soak: process function lifecycle across {NODES} nodes: rows={} first life {ended:?} \
         second life {resumed:?} kills={} (followers {killed_followers:?})",
        written.rows, settings.kills
    );
}

/// The source, and the stream and the sink that take every row of it. A cluster sink may not read a
/// source directly.
fn workload_without_function(topics: &Topics) -> String {
    let Topics { brokers, input, .. } = topics;
    format!(
        r#"
[[source]]
name = "account_rows"
connector = "kafka"
format = "json"
[source.properties]
"bootstrap.servers" = "{brokers}"
topic = "{input}"
"group.id" = "{input}"
"startup.mode" = "earliest"
[[source.schema]]
name = "account"
type = "VARCHAR"
nullable = false
[[source.schema]]
name = "id"
type = "BIGINT"
nullable = false
[[source.schema]]
name = "ts"
type = "TIMESTAMP"
nullable = false
[source.watermark]
column = "ts"
max_out_of_orderness = "{WATERMARK_DELAY_MS}ms"

[[pipeline]]
name = "forwarded_rows"
sql = "SELECT account, id, ts FROM account_rows"
{}"#,
        topics.sink("forwarded_rows_out", "forwarded_rows", &topics.output)
    )
}

/// Write the function into `dir`, and return its section of a node's configuration.
fn function_section(dir: &Path) -> String {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let schema = |fields: &[(&str, &DataType)]| {
        let fields = fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, (*data_type).clone(), false));
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    };
    let (text, integer) = (&DataType::Utf8, &DataType::Int64);
    let descriptor = ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemotePython {
            handler_function: "handle".into(),
        },
        function_id: FUNCTION.into(),
        pipeline_state_id: format!("{FUNCTION}_v1"),
        implementation_digest: format!("{:x}", Sha256::digest(HANDLER)),
        input_schema: schema(&[("account", text), ("id", integer), ("ts", &timestamp)]),
        output_schema: schema(&[
            ("account", text),
            ("id", integer),
            ("number", integer),
            ("ts", &timestamp),
        ]),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![Field::new(
            "handled",
            DataType::Int64,
            true,
        )])),
        added_state_columns: Vec::new(),
        timer_names: Vec::new(),
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        named_outputs: Vec::new(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
    };
    let manifest = write_function(dir, HANDLER, &descriptor);
    format!(
        r#"
[[process_function]]
source = "account_rows"
output = "{FUNCTION}"
manifest = "{}"
{}
"#,
        manifest.display(),
        Workers::Supervised.settings(&manifest)
    )
}

/// Restart the nodes one after another with the function in their configuration, which the sealed
/// catalog does not hold.
fn offer_on_each_node(
    nodes: &mut [Node],
    writer: &mut AccountWriter,
    section: &str,
    settings: &SoakSettings,
    mut latest: DurableCheckpointStatus,
) {
    for restarted in 0..nodes.len() {
        terminate(&mut nodes[restarted], settings);
        let mut config = std::fs::OpenOptions::new();
        let config = config.append(true).open(&nodes[restarted].config_path);
        config
            .and_then(|mut config| config.write_all(section.as_bytes()))
            .expect("write the node config");
        let survived = wait_for_converged_durable_checkpoint(
            nodes,
            Instant::now() + settings.recovery_ceiling,
            "survivor progress while a node restarts",
            Some(latest),
        );
        latest = rejoin(
            nodes,
            &mut || writer.assert_running(),
            restarted,
            settings,
            EVENTS_INGESTED,
            survived,
        );
    }
    require_function_on_every_node(nodes, false);
    eprintln!("soak: every node offers the function after its own restart");
}

/// Require that every node offers the function, and that it runs or does not run.
fn require_function_on_every_node(nodes: &[Node], runs: bool) {
    for node in nodes {
        let functions = node.http_get("/api/v1/process-functions");
        let functions: Value =
            serde_json::from_str(&functions.expect("the functions of a node")).expect("JSON");
        assert_eq!(functions[0]["output"], FUNCTION, "node {}", node.id);
        assert_eq!(functions[0]["running"], runs, "node {}", node.id);
    }
}

/// The nodes need more than a second from `Committed` to `Active`, and take no row of the new topology
/// before that.
fn kill_every_node_after_the_commit(
    nodes: &mut [Node],
    operation: TopologyOperationId,
    settings: &SoakSettings,
) {
    let deadline = Instant::now() + settings.recovery_ceiling;
    let phase = loop {
        if let Some(status) = operation_status(&nodes[0], operation) {
            if status.commit.is_some() {
                break status.phase;
            }
        }
        assert!(Instant::now() < deadline, "the change did not commit");
        std::thread::sleep(Duration::from_millis(10));
    };
    for node in nodes {
        node.kill9();
    }
    assert_eq!(
        phase,
        TopologyAdmissionPhase::Committed,
        "the nodes may have run the new topology before they were killed"
    );
    eprintln!("soak: every node was killed right after the commit of a change");
}

/// The time between a creation of the function and its drop, or the end of the soak.
struct Life {
    rows: String,
    windows: String,
}

/// A row of an account with the number that the function gave it.
struct NumberedRow {
    account: String,
    id: i64,
    number: i64,
}

/// The ids of the rows of one input partition that a life of the function handled.
#[derive(Debug)]
struct Run {
    first: i64,
    last: i64,
}

impl Life {
    fn new(topics: &Topics, name: &str) -> Self {
        let life = Self {
            rows: topics.later(&format!("{name}-rows")),
            windows: topics.later(&format!("{name}-windows")),
        };
        topics.create_output(&life.rows);
        topics.create_output(&life.windows);
        life
    }

    fn creation(&self, topics: &Topics) -> Vec<String> {
        vec![
            format!("CREATE STREAM {FUNCTION} AS SELECT * FROM laminar_process('account_rows')"),
            format!(
                "CREATE STREAM rows_per_window AS \
                 SELECT account, COUNT(*) AS handled, tumble_end(ts, INTERVAL '10' SECOND) AS ts \
                 FROM {FUNCTION} GROUP BY account, tumble(ts, INTERVAL '10' SECOND), \
                 tumble_end(ts, INTERVAL '10' SECOND) EMIT ON WINDOW CLOSE"
            ),
            topics.sink_sql("numbered_rows_out", FUNCTION, &self.rows),
            topics.sink_sql("windows_out", "rows_per_window", &self.windows),
        ]
    }

    fn numbered_rows(&self, topics: &Topics) -> Vec<NumberedRow> {
        let rows = rows_in(topics, &self.rows);
        rows.iter()
            .map(|row| NumberedRow {
                account: text(row, "account"),
                id: integer(row, "id"),
                number: integer(row, "number"),
            })
            .collect()
    }

    fn wait_for_the_last_rows(&self, topics: &Topics, written: i64, window: Duration) {
        let last = written - i64::from(topics.input_partitions)..written;
        wait_for("the last rows to pass the function", window, || {
            let rows = self.numbered_rows(topics);
            let ids = rows.iter().map(|row| row.id).collect::<BTreeSet<_>>();
            last.clone().all(|id| ids.contains(&id))
        });
    }

    /// Require an unbroken run of the rows of every partition, and the numbers from one on for the
    /// rows of each account.
    fn require_rows(&self, topics: &Topics) -> BTreeMap<i64, Run> {
        let rows = self.numbered_rows(topics);
        let partitions = i64::from(topics.input_partitions);
        let ids = rows.iter().map(|row| row.id).collect::<BTreeSet<_>>();
        let mut runs = BTreeMap::<_, Run>::new();
        for &id in &ids {
            let partition = id % partitions;
            let run = runs.entry(partition).or_insert(Run {
                first: id,
                last: id - partitions,
            });
            assert_eq!(
                run.last + partitions,
                id,
                "{}: partition {partition} misses a row",
                self.rows
            );
            run.last = id;
        }
        assert_eq!(runs.len(), topics.input_partitions as usize);
        if topics.delivery == JoinDelivery::ExactlyOnce {
            assert_eq!(rows.len(), ids.len(), "{} holds a row again", self.rows);
        }
        let mut accounts = BTreeMap::<_, (BTreeSet<_>, BTreeSet<_>)>::new();
        for row in &rows {
            let (ids, numbers) = accounts.entry(&row.account).or_default();
            ids.insert(row.id);
            numbers.insert(row.number);
        }
        for (account, (ids, numbers)) in accounts {
            let handled = i64::try_from(ids.len()).expect("a row count");
            assert!(
                numbers.into_iter().eq(1..=handled),
                "{}: {account} must have the numbers 1 to {handled}",
                self.rows
            );
        }
        runs
    }

    /// Require that the closed windows of each account count every row that the function published.
    fn require_windows(&self, topics: &Topics, window: Duration) {
        let mut handled = BTreeMap::<_, BTreeSet<_>>::new();
        for row in self.numbered_rows(topics) {
            handled.entry(row.account).or_default().insert(row.id);
        }
        let handled = handled
            .into_iter()
            .map(|(account, ids)| (account, i64::try_from(ids.len()).expect("a row count")))
            .collect::<BTreeMap<_, _>>();
        wait_for("the windows to count every row", window, || {
            let rows = rows_in(topics, &self.windows);
            // A replay publishes a window again.
            let windows = rows.iter().map(|row| {
                let end = row["ts"].to_string();
                ((text(row, "account"), end), integer(row, "handled"))
            });
            let windows = windows.collect::<BTreeMap<_, _>>();
            if topics.delivery == JoinDelivery::ExactlyOnce {
                assert_eq!(
                    windows.len(),
                    rows.len(),
                    "{} repeats a window",
                    self.windows
                );
            }
            let mut counted = BTreeMap::<_, i64>::new();
            for ((account, _), rows) in windows {
                *counted.entry(account).or_default() += rows;
            }
            counted == handled
        });
    }
}

fn require_forwarded_rows(topics: &Topics, written: i64, window: Duration) {
    let expected = usize::try_from(written).expect("a row count");
    let mut ids = Vec::new();
    wait_for("every row to be forwarded", window, || {
        let rows = rows_in(topics, &topics.output);
        ids = rows.iter().map(|row| integer(row, "id")).collect();
        ids.iter().collect::<BTreeSet<_>>().len() >= expected
    });
    if topics.delivery == JoinDelivery::ExactlyOnce {
        assert_eq!(ids.len(), expected, "a row was forwarded again");
    }
}

/// The last id of each input partition that the projection beside the function has forwarded. The
/// cluster has read these rows, so a function that it creates later must not get them.
fn last_forwarded_rows(topics: &Topics) -> BTreeMap<i64, i64> {
    let mut last = BTreeMap::new();
    for row in rows_in(topics, &topics.output) {
        let id = integer(&row, "id");
        let partition = last
            .entry(id % i64::from(topics.input_partitions))
            .or_insert(id);
        *partition = id.max(*partition);
    }
    assert_eq!(last.len(), topics.input_partitions as usize);
    last
}

/// The rows of `topic` until now, without those of the closing account.
fn rows_in(topics: &Topics, topic: &str) -> Vec<Value> {
    let mut rows = topics.rows(topic);
    rows.retain(|row| row["account"] != CLOSING_ACCOUNT);
    rows
}

fn text(row: &Value, column: &str) -> String {
    row[column].as_str().expect("a text").to_owned()
}

fn integer(row: &Value, column: &str) -> i64 {
    row[column].as_i64().expect("an integer")
}
