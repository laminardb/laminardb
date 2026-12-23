//! Exactly-once delivery from an Iceberg append read into a Delta Lake append sink across process
//! kills. The parent appends snapshots of ids `0..` to a REST-catalog table on S3 while a child
//! process (this test binary, re-executed) runs an exactly-once pipeline that forwards them
//! through a stream into an append table, and the parent kills the child without warning several
//! times. The table buckets ids into 16 partitions, so every snapshot adds several data files
//! of more rows than one poll returns, and snapshots are written before the first child starts,
//! so kills land inside the bootstrap, inside a snapshot's appended files and inside a file.
//! Every appended id must be committed to the output exactly once, unsplit and with
//! `read.splits`. This is process-kill evidence only; it does not model power loss.
//!
//! A second check reads a large bootstrap without kills: its first commit must hold only a part of
//! it, since a barrier waits for one data file at most.
//!
//! The tests are ignored by default: they need the Iceberg REST catalog on localhost:8181 and S3
//! on localhost:9000, which `tests/docker/iceberg-compose.yml` provides (start it with its own
//! `-p` project name).

#![cfg(all(feature = "iceberg", feature = "delta-lake"))]

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use laminar_connectors::config::{encode_arrow_schema_ipc, ConnectorConfig};
use laminar_connectors::connector::SinkConnector as _;
use laminar_connectors::lakehouse::iceberg::IcebergSink;
use laminar_connectors::lakehouse::iceberg_config::IcebergSinkConfig;

#[path = "common/committed_ids.rs"]
mod committed_ids;
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;

use committed_ids::{assert_every_id_once, forward_ids_to_output, kill_generations, output_table};
use killed_pipeline::{run_until_killed, ChildPipeline};

const CHILD_DIR: &str = "LAMINAR_ICEBERG_EXACT_DIR";
const CHILD_SOURCE: &str = "LAMINAR_ICEBERG_EXACT_SOURCE";
/// The S3 secret, which durable DDL may name only as a variable.
const CHILD_S3_SECRET: &str = "LAMINAR_ICEBERG_EXACT_S3_SECRET";
const S3_SECRET: &str = "minioadmin";
const NAMESPACE: &str = "laminardb_exactly_once";
const KILLS: u64 = 4;
/// Partitions of the input table, and so data files per snapshot.
const BUCKETS: i64 = 16;
/// Ids per snapshot: about 10,000 to a data file, many polls of at most 1,024 rows, and enough
/// that reading one appended snapshot outlasts the wait before a kill.
const ROWS_PER_SNAPSHOT: i64 = 10_000 * BUCKETS;
/// Snapshots written before the first child starts, which its bootstrap reads.
const BACKLOG_SNAPSHOTS: i64 = 3;
const WRITE_INTERVAL: Duration = Duration::from_millis(250);
/// Snapshots the large bootstrap reads: over a hundred data files, read for many checkpoint
/// intervals.
const LARGE_BOOTSTRAP_SNAPSHOTS: i64 = 10;

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn exact_child_pipeline() {
    let (Some(dir), Ok(source_options)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_SOURCE),
    ) else {
        return;
    };
    let mut statements = vec![format!(
        "CREATE SOURCE events (id BIGINT NOT NULL) FROM ICEBERG ({source_options})"
    )];
    statements.extend(forward_ids_to_output(&dir));
    run_until_killed(
        &dir.join("storage"),
        &statements,
        laminar_db::DeliveryGuarantee::ExactlyOnce,
    )
    .await;
}

/// The input table on the REST catalog and its S3 warehouse.
struct InputTable {
    name: String,
}

impl InputTable {
    /// A fresh table named after `case`.
    fn new(case: &str) -> Self {
        // A persistent catalog may still hold an earlier run's table under a reused process id.
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after 1970")
            .as_nanos();
        Self {
            name: format!("{case}_{}_{started}", std::process::id()),
        }
    }

    /// The catalog and storage options the source and the writer share.
    fn options(&self, secret: &str) -> Vec<(&'static str, String)> {
        vec![
            ("catalog.type", "rest".into()),
            ("catalog.uri", "http://localhost:8181".into()),
            ("catalog.warehouse", "s3://warehouse/wh".into()),
            ("storage.type", "s3".into()),
            ("storage.endpoint", "http://localhost:9000".into()),
            ("storage.region", "us-east-1".into()),
            ("storage.path_style", "true".into()),
            ("storage.property.s3.access-key-id", "minioadmin".into()),
            ("storage.property.s3.secret-access-key", secret.into()),
            ("namespace", NAMESPACE.into()),
            ("table.name", self.name.clone()),
        ]
    }

    /// The source options of an append read with `read.splits` when given.
    fn source_options(&self, splits: Option<u32>) -> String {
        let mut options = self.options(&format!("${{{CHILD_S3_SECRET}}}"));
        options.extend([
            ("read.mode", "append".to_string()),
            ("poll.interval", "100ms".to_string()),
        ]);
        options.extend(splits.map(|splits| ("read.splits", splits.to_string())));
        options
            .iter()
            .map(|(key, value)| format!("'{key}' = '{value}'"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn sink_config(&self) -> ConnectorConfig {
        let mut config = ConnectorConfig::new("iceberg");
        for (key, value) in self.options(S3_SECRET) {
            config.set(key, value);
        }
        config.set("auto.create", "true");
        config.set(
            "partition.spec",
            format!(
                r#"[{{"source": "id", "name": "id_bucket", "transform": "bucket[{BUCKETS}]"}}]"#
            ),
        );
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        config.set("_arrow_schema", encode_arrow_schema_ipc(&Arc::new(schema)));
        config
    }
}

/// Appends snapshots of `ROWS_PER_SNAPSHOT` ids `0..` to the input table. A failed commit fails
/// the run, since a retry after a lost acknowledgement could append ids twice.
struct Writer {
    sink: IcebergSink,
    snapshots: i64,
}

impl Writer {
    async fn open(input: &InputTable) -> Self {
        let config = input.sink_config();
        let mut sink = IcebergSink::new(
            IcebergSinkConfig::from_config(&config).expect("sink config"),
            None,
        );
        sink.open(&config).await.expect("open the Iceberg writer");
        Self { sink, snapshots: 0 }
    }

    async fn append_snapshots(&mut self, snapshots: i64) {
        for _ in 0..snapshots {
            let first = self.snapshots * ROWS_PER_SNAPSHOT;
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            // One write takes at most `max.buffer.rows` (65,536).
            for chunk in (first..first + ROWS_PER_SNAPSHOT).step_by(40_000) {
                let ids = Int64Array::from_iter_values(chunk..chunk + 40_000);
                let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
                    .expect("id batch");
                self.sink.write_batch(&batch).await.expect("write ids");
            }
            self.sink.flush().await.expect("commit a snapshot");
            self.snapshots += 1;
        }
    }

    /// Append one snapshot per `WRITE_INTERVAL` until `stop`; returns how many ids were appended.
    async fn append_until(mut self, stop: Arc<AtomicBool>) -> i64 {
        while !stop.load(Ordering::Acquire) {
            tokio::time::sleep(WRITE_INTERVAL).await;
            self.append_snapshots(1).await;
        }
        self.snapshots * ROWS_PER_SNAPSHOT
    }
}

fn spawn_child(dir: &Path, source_options: &str) -> ChildPipeline {
    ChildPipeline::spawn(
        "exact_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_SOURCE, OsStr::new(source_options)),
            (CHILD_S3_SECRET, OsStr::new(S3_SECRET)),
        ],
    )
}

/// Kill the child pipeline `KILLS` times while snapshots are appended, then require every
/// appended id in the output exactly once; `case` names the run in the report.
async fn process_kills_commit_every_id_once(case: &str, splits: Option<u32>) {
    let dir = tempfile::tempdir().expect("dir");
    let output = output_table(dir.path());
    let input = InputTable::new(case);
    let source_options = input.source_options(splits);
    let mut writer = Writer::open(&input).await;
    writer.append_snapshots(BACKLOG_SNAPSHOTS).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn(writer.append_until(Arc::clone(&stop)));
    let child = kill_generations(&output, KILLS, || spawn_child(dir.path(), &source_options)).await;
    stop.store(true, Ordering::Release);
    let written = writer.await.expect("writer");
    assert_every_id_once(child, &output, written).await;
    eprintln!(
        "exactly-once Iceberg process-kill run ({case}): {KILLS} kills, {written} ids committed once"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Iceberg REST catalog on localhost:8181 and S3 on localhost:9000"]
async fn process_kills_commit_every_appended_row_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    process_kills_commit_every_id_once("unsplit", None).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Iceberg REST catalog on localhost:8181 and S3 on localhost:9000"]
async fn process_kills_commit_every_split_appended_row_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    process_kills_commit_every_id_once("split", Some(4)).await;
}

/// The rows of the first commit that added any to the local Delta table at `output`, from the
/// row counts its log records for each added file.
fn first_commit_rows(output: &Path) -> i64 {
    let mut commits: Vec<PathBuf> = std::fs::read_dir(output.join("_delta_log"))
        .expect("read the output's Delta log")
        .map(|entry| entry.expect("Delta log entry").path())
        .filter(|path| path.extension() == Some(OsStr::new("json")))
        .collect();
    commits.sort();
    commits
        .iter()
        .map(|commit| {
            let log = std::fs::read_to_string(commit).expect("read a Delta commit");
            log.lines()
                .map(|action| serde_json::from_str::<serde_json::Value>(action).expect("action"))
                .filter_map(|action| action["add"]["stats"].as_str().map(str::to_owned))
                .map(|stats| {
                    let stats: serde_json::Value = serde_json::from_str(&stats).expect("stats");
                    stats["numRecords"]
                        .as_i64()
                        .expect("an added file's row count")
                })
                .sum::<i64>()
        })
        .find(|rows| *rows > 0)
        .expect("a commit added rows")
}

/// An exactly-once read commits parts of its bootstrap: a barrier waits for one data file at most.
/// A barrier that waited for the whole bootstrap would commit all of it at once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Iceberg REST catalog on localhost:8181 and S3 on localhost:9000"]
async fn an_exactly_once_bootstrap_commits_before_it_is_read_to_the_end() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let dir = tempfile::tempdir().expect("dir");
    let output = output_table(dir.path());
    let input = InputTable::new("large_bootstrap");
    Writer::open(&input)
        .await
        .append_snapshots(LARGE_BOOTSTRAP_SNAPSHOTS)
        .await;
    let started = Instant::now();
    let child = spawn_child(dir.path(), &input.source_options(None));
    let written = LARGE_BOOTSTRAP_SNAPSHOTS * ROWS_PER_SNAPSHOT;
    assert_every_id_once(child, &output, written).await;
    let first_commit = first_commit_rows(&output);
    assert!(
        (1..written).contains(&first_commit),
        "the first commit held {first_commit} of the bootstrap's {written} ids"
    );
    eprintln!(
        "exactly-once Iceberg bootstrap of {written} ids committed in {:?}, the first commit \
         holding {first_commit}",
        started.elapsed()
    );
}
