//! A native process function over a Kafka topic, across process kills.
//!
//! The parent produces rows into an input topic of several partitions while a child process (this
//! test binary, re-executed) sums them per account, and it kills the child without warning several
//! times. A total counts its rows as well as their ids, and a timer publishes the last total of each
//! account: it must hold every produced row once, although rows are replayed after a kill.
//! At-least-once into a Kafka topic, output rows may repeat. Exactly-once, into a Kafka topic and
//! into a Delta table, each may be committed once only.
//!
//! It skips when no broker answers at `127.0.0.1:19092`, unless `LAMINAR_REQUIRE_REDPANDA=1` is set.
//! `tests/docker/compose.yml` provides one (start `redpanda` with its own `-p` project name).

#![cfg(feature = "kafka")]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::Path;
#[cfg(feature = "delta-lake")]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray,
};
use arrow::datatypes::{
    DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use laminar_db::process_function::{
    ActivationRows, DueTimers, KeyedRows, NativeProcessFunction, ProcessCall, ProcessChanges,
    ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime, RecordErrorPolicy,
    TimerChange, TimerOperation,
};
use laminar_db::{DbError, DeliveryGuarantee};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

#[cfg(feature = "delta-lake")]
#[path = "common/delta_table.rs"]
mod delta_table;
#[allow(dead_code)]
#[path = "common/exactly_once_topics.rs"]
mod exactly_once_topics;
#[allow(dead_code)]
#[path = "common/kafka.rs"]
mod kafka;
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;

use exactly_once_topics::{create_topics, read_topic, PARTITIONS};
use kafka::{delete_topic, kafka_test_brokers, KAFKA_BROKERS};
use killed_pipeline::{execute, kill_after_progress, open, start_until_killed, ChildPipeline};

const CHILD_DIR: &str = "LAMINAR_PROCESS_KAFKA_DIR";
const CHILD_INPUT: &str = "LAMINAR_PROCESS_KAFKA_INPUT";
const CHILD_SINK: &str = "LAMINAR_PROCESS_KAFKA_SINK";
const CHILD_DELIVERY: &str = "LAMINAR_PROCESS_KAFKA_DELIVERY";
const KILLS: u64 = 4;
const ACCOUNTS: i64 = 8;
const ROWS_PER_WRITE: i64 = 100;
const WRITE_INTERVAL: Duration = Duration::from_millis(20);
const CATCH_UP: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// A total holds its number of rows above this bit and the sum of their ids below it.
const ROW_COUNT: i64 = 1 << 40;
/// Event time of id 0. Each id is one millisecond later.
const FIRST_EVENT_MS: i64 = 1_700_000_000_000;
const DAY_MS: i64 = 86_400_000;
/// Its rows only take the watermark past every other row.
const CLOSING_ACCOUNT: &str = "closing";

fn timestamp() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("total", DataType::Int64, false),
        Field::new("closed", DataType::Boolean, false),
        Field::new("ts", timestamp(), false),
    ]))
}

fn descriptor() -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "account_totals".into(),
        pipeline_state_id: "account_totals_v1".into(),
        implementation_digest: "a".repeat(64),
        input_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("ts", timestamp(), false),
        ])),
        output_schema: output_schema(),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )])),
        timer_names: vec!["close".into()],
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
    }
}

/// Adds each row to its account's total, and closes the total once the watermark reaches the last
/// row.
struct AccountTotals;

impl NativeProcessFunction for AccountTotals {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        Ok(match call {
            ProcessCall::Rows(call) => add_rows(call),
            ProcessCall::Timers(call) => close(call),
        })
    }
}

fn add_rows(call: &KeyedRows) -> ProcessChanges {
    let mut totals = call.state["total"]
        .as_primitive::<Int64Type>()
        .iter()
        .map(Option::unwrap_or_default)
        .collect::<Vec<_>>();
    let ids = call.rows["id"].as_primitive::<Int64Type>().values();
    let new_totals = call.key_indices.iter().zip(ids).map(|(&account, id)| {
        let total = &mut totals[account as usize];
        *total += ROW_COUNT + id;
        *total
    });
    let new_totals: ArrayRef = Arc::new(new_totals.collect::<Int64Array>());
    let times = call.rows["ts"].as_primitive::<TimestampMicrosecondType>();
    let state = RecordBatch::try_new(call.state.schema(), vec![Arc::clone(&new_totals)]);
    ProcessChanges {
        output: publish(Arc::clone(&call.rows["account"]), new_totals, false, times),
        state: Some(ActivationRows::one_each(state.expect("state rows"))),
        timers: (0..)
            .zip(times.values())
            .map(|(row, &at_us)| TimerChange {
                activation: row,
                name: "close".into(),
                operation: TimerOperation::Set { at_us },
            })
            .collect(),
        errors: Vec::new(),
    }
}

fn close(call: &DueTimers) -> ProcessChanges {
    let accounts = Arc::new(call.keys.clone());
    let totals = Arc::clone(&call.state["total"]);
    ProcessChanges {
        output: publish(accounts, totals, true, &call.times),
        ..ProcessChanges::default()
    }
}

fn publish(
    accounts: ArrayRef,
    totals: ArrayRef,
    closed: bool,
    times: &TimestampMicrosecondArray,
) -> Option<ActivationRows> {
    let closed = Arc::new(BooleanArray::from(vec![closed; times.len()]));
    let columns = vec![accounts, totals, closed, Arc::new(times.clone())];
    let rows = RecordBatch::try_new(output_schema(), columns).expect("output rows");
    Some(ActivationRows::one_each(rows))
}

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn process_function_child_pipeline() {
    let (Some(dir), Ok(input), Ok(sink), Ok(delivery)) = (
        std::env::var_os(CHILD_DIR),
        std::env::var(CHILD_INPUT),
        std::env::var(CHILD_SINK),
        std::env::var(CHILD_DELIVERY),
    ) else {
        return;
    };
    let delivery = delivery.parse().expect("delivery guarantee");
    let db = open(Path::new(&dir), delivery).await;
    let source = format!(
        "CREATE SOURCE events (account VARCHAR NOT NULL, id BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM KAFKA ('bootstrap.servers' = '{KAFKA_BROKERS}', 'topic' = '{input}', \
         'group.id' = '{input}', 'startup.mode' = 'earliest') FORMAT JSON"
    );
    execute(&db, &source).await;
    db.register_native_process_function("totals", "events", descriptor(), Arc::new(AccountTotals))
        .await
        .expect("register the process function");
    execute(&db, &sink).await;
    start_until_killed(&db).await;
}

/// The total of an account after one more of its rows, or the one that it closed at.
struct PublishedTotal {
    account: String,
    total: i64,
    closed: bool,
}

enum Output {
    /// A topic, and the commit topic of an exactly-once sink.
    Topic {
        name: String,
        commits: Option<String>,
    },
    #[cfg(feature = "delta-lake")]
    Table(PathBuf),
}

impl Output {
    fn sink(&self) -> String {
        match self {
            Self::Topic { name, commits } => {
                let commits = commits
                    .as_ref()
                    .map(|topic| format!(", 'commit.topic' = '{topic}'"))
                    .unwrap_or_default();
                format!(
                    "CREATE SINK out FROM totals INTO KAFKA \
                     ('bootstrap.servers' = '{KAFKA_BROKERS}', 'topic' = '{name}'{commits}) \
                     FORMAT JSON"
                )
            }
            #[cfg(feature = "delta-lake")]
            Self::Table(path) => format!(
                "CREATE SINK out FROM totals INTO \"delta-lake\" ('table.path' = '{}', \
                 'write.mode' = 'append', 'auto.create' = 'true')",
                killed_pipeline::location(path)
            ),
        }
    }

    /// Everything that is published so far.
    async fn totals(&self) -> Vec<PublishedTotal> {
        match self {
            Self::Topic { name, .. } => read_topic(KAFKA_BROKERS, name, "read_committed")
                .into_iter()
                .map(|(_, value)| {
                    let row: serde_json::Value =
                        serde_json::from_str(&value.expect("an output row")).expect("JSON row");
                    PublishedTotal {
                        account: row["account"].as_str().expect("account").to_owned(),
                        total: row["total"].as_i64().expect("total"),
                        closed: row["closed"].as_bool().expect("closed"),
                    }
                })
                .collect(),
            #[cfg(feature = "delta-lake")]
            Self::Table(path) => {
                let query = "SELECT arrow_cast(account, 'Utf8'), total, closed FROM t";
                delta_table::query_table(path, query)
                    .await
                    .iter()
                    .flat_map(|rows| {
                        let accounts = rows.column(0).as_string::<i32>().iter();
                        let totals = rows.column(1).as_primitive::<Int64Type>().values();
                        let closed = rows.column(2).as_boolean().values();
                        accounts
                            .zip(totals)
                            .zip(closed)
                            .map(|((account, &total), closed)| PublishedTotal {
                                account: account.expect("account").to_owned(),
                                total,
                                closed,
                            })
                    })
                    .collect()
            }
        }
    }

    /// Wait until each account closed at its total over ids `0..written`, then return all that the
    /// pipeline published before `child` was killed.
    async fn totals_once_closed(
        &self,
        written: i64,
        mut child: ChildPipeline,
    ) -> Vec<PublishedTotal> {
        let expected = expected_totals(written);
        let deadline = Instant::now() + CATCH_UP;
        loop {
            child.assert_running();
            let totals = self.totals().await;
            let open = expected
                .iter()
                .filter(|&(account, &total)| {
                    !totals.iter().any(|published| {
                        published.closed
                            && published.total == total
                            && published.account == *account
                    })
                })
                .collect::<Vec<_>>();
            if open.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "accounts never closed at these totals: {open:?}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        child.kill();
        self.totals().await
    }
}

/// Produce ids `0..` in event-time order until `stop`, then close every account; returns how many
/// ids were produced.
fn write_rows(topic: &str, stop: &AtomicBool) -> i64 {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", KAFKA_BROKERS)
        .set("enable.idempotence", "true")
        .create()
        .expect("producer");
    let send = |partition: i64, account: &str, id: i64, event_ms: i64| {
        let row = format!(r#"{{"account":"{account}","id":{id},"ts":{event_ms}}}"#);
        producer
            .send(
                BaseRecord::<(), _>::to(topic)
                    .partition(i32::try_from(partition).expect("partition"))
                    .payload(&row),
            )
            .map_err(|(error, _)| error)
            .expect("enqueue a row");
    };
    let mut written = 0;
    while !stop.load(Ordering::Acquire) {
        for id in written..written + ROWS_PER_WRITE {
            let account = format!("account-{}", id % ACCOUNTS);
            send(
                id % i64::from(PARTITIONS),
                &account,
                id,
                FIRST_EVENT_MS + id,
            );
        }
        written += ROWS_PER_WRITE;
        producer.poll(Duration::ZERO);
        std::thread::sleep(WRITE_INTERVAL);
    }
    for partition in 0..i64::from(PARTITIONS) {
        send(partition, CLOSING_ACCOUNT, 0, FIRST_EVENT_MS + DAY_MS);
    }
    producer.flush(CATCH_UP).expect("flush the input");
    written
}

/// The total of each account over ids `0..written`.
fn expected_totals(written: i64) -> BTreeMap<String, i64> {
    let mut totals = BTreeMap::new();
    for id in 0..written {
        *totals
            .entry(format!("account-{}", id % ACCOUNTS))
            .or_default() += ROW_COUNT + id;
    }
    totals
}

/// The additions of a row to a total: one for each row, and again for each replay of it.
fn additions(totals: &[PublishedTotal]) -> i64 {
    let additions = totals
        .iter()
        .filter(|published| !published.closed && published.account != CLOSING_ACCOUNT);
    i64::try_from(additions.count()).expect("row count")
}

fn assert_published_once(totals: &[PublishedTotal], written: i64) {
    for (account, last) in expected_totals(written) {
        let sorted = |closed: bool| {
            let mut of_account = totals
                .iter()
                .filter(|published| published.account == account && published.closed == closed)
                .map(|published| published.total)
                .collect::<Vec<_>>();
            of_account.sort_unstable();
            of_account
        };
        let additions = sorted(false);
        let row_counts = additions.iter().map(|total| total / ROW_COUNT);
        assert!(
            row_counts.eq(1..=last / ROW_COUNT),
            "{account} did not publish each of its rows once"
        );
        let closed = sorted(true);
        assert!(
            closed.windows(2).all(|pair| pair[0] < pair[1]),
            "{account} closed twice at one total"
        );
        assert_eq!(closed.last(), Some(&last), "{account}");
    }
}

/// Kill the pipeline while it reads rows that are being produced, then return how many were, and
/// all that it published.
async fn totals_across_kills(
    dir: &Path,
    input: &str,
    output: &Output,
    delivery: DeliveryGuarantee,
) -> (i64, Vec<PublishedTotal>) {
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (input, stop) = (input.to_owned(), Arc::clone(&stop));
        tokio::task::spawn_blocking(move || write_rows(&input, &stop))
    };
    let (sink, delivery) = (output.sink(), delivery.to_string());
    let child = kill_after_progress(
        KILLS,
        || {
            ChildPipeline::spawn(
                "process_function_child_pipeline",
                &[
                    (CHILD_DIR, dir.as_os_str()),
                    (CHILD_INPUT, OsStr::new(input)),
                    (CHILD_SINK, OsStr::new(&sink)),
                    (CHILD_DELIVERY, OsStr::new(&delivery)),
                ],
            )
        },
        async || output.totals().await.len() as u64,
        async || (),
    )
    .await;
    stop.store(true, Ordering::Release);
    let written = writer.await.expect("writer");
    let totals = output.totals_once_closed(written, child).await;
    eprintln!(
        "{delivery} process function kill run: {KILLS} kills, {written} rows, {} published",
        additions(&totals)
    );
    (written, totals)
}

/// The names of the topics of one run.
struct Topics {
    input: String,
    output: String,
    commits: String,
}

impl Topics {
    /// `None` when the test may be skipped.
    async fn create() -> Option<Self> {
        if std::env::var_os(CHILD_DIR).is_some() {
            return None;
        }
        let brokers = kafka_test_brokers()?;
        let run = uuid::Uuid::new_v4();
        let [input, output, commits] =
            ["in", "out", "commits"].map(|role| format!("process-kill-{role}-{run}"));
        create_topics(brokers, &[&input, &output], &commits).await;
        Some(Self {
            input,
            output,
            commits,
        })
    }

    async fn delete(self) {
        for topic in [&self.input, &self.output, &self.commits] {
            delete_topic(KAFKA_BROKERS, topic).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_lose_no_row_and_add_none_twice() {
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::Topic {
        name: topics.output.clone(),
        commits: None,
    };
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let (written, totals) = totals_across_kills(dir.path(), &topics.input, &output, delivery).await;
    assert!(
        additions(&totals) > written,
        "no kill fell between two checkpoints"
    );
    topics.delete().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_publish_every_row_exactly_once_to_a_topic() {
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::Topic {
        name: topics.output.clone(),
        commits: Some(topics.commits.clone()),
    };
    let delivery = DeliveryGuarantee::ExactlyOnce;
    let (written, totals) = totals_across_kills(dir.path(), &topics.input, &output, delivery).await;
    assert_published_once(&totals, written);
    topics.delete().await;
}

#[cfg(feature = "delta-lake")]
#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_row_exactly_once_to_a_table() {
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::Table(dir.path().join("output"));
    let storage = dir.path().join("storage");
    let delivery = DeliveryGuarantee::ExactlyOnce;
    let (written, totals) = totals_across_kills(&storage, &topics.input, &output, delivery).await;
    assert_published_once(&totals, written);
    topics.delete().await;
}
