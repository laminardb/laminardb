//! A native process function over a Kafka topic, across process kills.
//!
//! The parent produces rows into an input topic of several partitions while a child process (this
//! test binary, re-executed) sums them per account, and it kills the child without warning several
//! times. A total counts its rows as well as their ids, and a timer publishes the last total of each
//! account: it must hold every produced row once, although rows are replayed after a kill. The
//! function also copies some rows to a named output, and refuses others, which become dead letters.
//! A timer of the wall clock reports the total of each account a moment after it changed, the last
//! ones while no row arrives any more.
//! At-least-once into Kafka topics, output rows may repeat. Exactly-once, into Kafka topics and
//! into Delta tables, each may be committed once only, to each of the four outputs. That also holds
//! for a second function over the topic, a third one over the named output of the first, and a
//! window over the totals.
//!
//! It skips when no broker answers at `127.0.0.1:19092`, unless `LAMINAR_REQUIRE_REDPANDA=1` is set.
//! `tests/docker/compose.yml` provides one (start `redpanda` with its own `-p` project name).

#![cfg(feature = "kafka")]

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::Path;
#[cfg(feature = "delta-lake")]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray,
    UInt32Array,
};
use arrow::compute::take_record_batch;
use arrow::datatypes::{
    DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use laminar_db::process_function::{
    ActivationRows, DueTimers, KeyedRows, LateRowPolicy, NamedOutput, NamedOutputRows,
    NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
    ProcessFunctionLimits, ProcessRuntime, RecordError, RecordErrorPolicy, TimerChange,
    TimerOperation,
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
const CHILD_FUNCTIONS: &str = "LAMINAR_PROCESS_KAFKA_FUNCTIONS";
const CHILD_STATEMENTS: &str = "LAMINAR_PROCESS_KAFKA_STATEMENTS";
const CHILD_DELIVERY: &str = "LAMINAR_PROCESS_KAFKA_DELIVERY";
const KILLS: u64 = 4;
/// How many kills a slow machine may need before one of them forces a replay.
const MOST_KILLS: u64 = 20;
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
/// The streams of the function: its main output, its named outputs and its dead letters.
const TOTALS: &str = "totals";
const SAMPLES: &str = "totals_samples";
const REPORTS: &str = "totals_reports";
const DEAD_LETTERS: &str = "totals_dead_letter";
const STREAMS: [&str; 4] = [TOTALS, SAMPLES, REPORTS, DEAD_LETTERS];
/// The timer of the wall clock.
const REPORT_TIMER: &str = "report";
/// An account that changed is reported when the wall clock next reaches a multiple of this.
const REPORT_INTERVAL_US: i64 = 100_000;

/// The function copies these rows to its named output too.
fn is_sampled(id: i64) -> bool {
    id % 10 == 3
}

/// The function refuses these rows.
fn is_refused(id: i64) -> bool {
    id % 50 == 7
}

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

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("ts", timestamp(), false),
    ]))
}

fn descriptor() -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "account_totals".into(),
        pipeline_state_id: "account_totals_v1".into(),
        implementation_digest: "a".repeat(64),
        input_schema: input_schema(),
        output_schema: output_schema(),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )])),
        added_state_columns: Vec::new(),
        timer_names: vec!["close".into()],
        processing_time_timer_names: vec![REPORT_TIMER.into()],
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::DeadLetter,
        late_row_policy: LateRowPolicy::DeadLetter,
        named_outputs: vec![
            NamedOutput {
                name: "samples".into(),
                schema: input_schema(),
                event_time_column: "ts".into(),
            },
            NamedOutput {
                name: "reports".into(),
                schema: output_schema(),
                event_time_column: "ts".into(),
            },
        ],
    }
}

/// Adds each row to its account's total, closes the total once the watermark reaches the last row, and
/// reports it by the wall clock.
struct AccountTotals;

impl NativeProcessFunction for AccountTotals {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        Ok(match call {
            ProcessCall::Rows(call) => add_rows(call),
            ProcessCall::Timers(call) if call.names.value(0) == REPORT_TIMER => report(call),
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
    let rows_where = |takes: &dyn Fn(i64) -> bool| {
        let rows = (0..).zip(ids).filter(|(_, &id)| takes(id));
        UInt32Array::from_iter_values(rows.map(|(row, _)| row))
    };
    let of_rows = |rows: &UInt32Array| {
        let taken = take_record_batch(&call.rows, rows).expect("taken rows");
        (taken, rows.values().to_vec())
    };
    let (accepted, accepted_rows) = of_rows(&rows_where(&|id| !is_refused(id)));
    let (samples, sampled_rows) = of_rows(&rows_where(&is_sampled));
    let new_totals = accepted_rows.iter().map(|&row| {
        let total = &mut totals[call.key_indices[row as usize] as usize];
        *total += ROW_COUNT + ids[row as usize];
        *total
    });
    let new_totals: ArrayRef = Arc::new(new_totals.collect::<Int64Array>());
    let times = accepted["ts"].as_primitive::<TimestampMicrosecondType>();
    let state = RecordBatch::try_new(call.state.schema(), vec![Arc::clone(&new_totals)]);
    let accounts = Arc::clone(&accepted["account"]);
    let now_us = call.processing_time_us.expect("the wall clock");
    let report_at_us = (now_us / REPORT_INTERVAL_US + 1) * REPORT_INTERVAL_US;
    let set = |row, name: &str, at_us| TimerChange {
        activation: row,
        name: name.into(),
        operation: TimerOperation::Set { at_us },
    };
    ProcessChanges {
        output: Some(ActivationRows::new(
            totals_rows(accounts, new_totals, false, times),
            accepted_rows.clone(),
        )),
        named_outputs: vec![NamedOutputRows {
            name: "samples".into(),
            rows: ActivationRows::new(samples, sampled_rows),
        }],
        state: Some(ActivationRows::new(
            state.expect("state rows"),
            accepted_rows.clone(),
        )),
        timers: accepted_rows
            .iter()
            .zip(times.values())
            .flat_map(|(&row, &at_us)| {
                [
                    set(row, "close", at_us),
                    set(row, REPORT_TIMER, report_at_us),
                ]
            })
            .collect(),
        errors: rows_where(&is_refused)
            .values()
            .iter()
            .map(|&row| RecordError {
                activation: row,
                message: format!("refused id {}", ids[row as usize]),
            })
            .collect(),
    }
}

fn close(call: &DueTimers) -> ProcessChanges {
    let accounts = Arc::new(call.keys.clone());
    let totals = Arc::clone(&call.state["total"]);
    ProcessChanges {
        output: Some(ActivationRows::one_each(totals_rows(
            accounts,
            totals,
            true,
            &call.times,
        ))),
        ..ProcessChanges::default()
    }
}

fn report(call: &DueTimers) -> ProcessChanges {
    let accounts = Arc::new(call.keys.clone());
    let totals = Arc::clone(&call.state["total"]);
    let reports = totals_rows(accounts, totals, false, &call.event_times());
    ProcessChanges {
        named_outputs: vec![NamedOutputRows {
            name: "reports".into(),
            rows: ActivationRows::one_each(reports),
        }],
        ..ProcessChanges::default()
    }
}

fn totals_rows(
    accounts: ArrayRef,
    totals: ArrayRef,
    closed: bool,
    times: &TimestampMicrosecondArray,
) -> RecordBatch {
    let closed = Arc::new(BooleanArray::from(vec![closed; times.len()]));
    let columns = vec![accounts, totals, closed, Arc::new(times.clone())];
    RecordBatch::try_new(output_schema(), columns).expect("output rows")
}

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn process_function_child_pipeline() {
    let (Some(dir), Ok(input), Ok(functions), Ok(statements), Ok(delivery)) = (
        std::env::var_os(CHILD_DIR),
        std::env::var(CHILD_INPUT),
        std::env::var(CHILD_FUNCTIONS),
        std::env::var(CHILD_STATEMENTS),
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
    for function in functions.split(';') {
        let (output, input) = function.split_once('=').expect("an output and an input");
        let handler = Arc::new(AccountTotals);
        db.register_native_process_function(output, input, descriptor(), handler)
            .await
            .expect("register a process function");
    }
    for statement in statements.split(';') {
        execute(&db, statement).await;
    }
    start_until_killed(&db).await;
}

/// The total of an account after one more of its rows, or the one that it closed at.
struct PublishedTotal {
    account: String,
    total: i64,
    closed: bool,
}

/// Where the sinks of the function's streams write.
enum Destination<'a> {
    /// A topic for each stream, which the sinks commit to in transactions if `commits` is set.
    Topics { topics: &'a Topics, commits: bool },
    /// The directory of a table for each stream.
    #[cfg(feature = "delta-lake")]
    Tables(PathBuf),
}

impl Destination<'_> {
    fn sink(&self, stream: &str) -> String {
        match self {
            Self::Topics { topics, commits } => {
                let commits = commits
                    .then(|| format!(", 'commit.topic' = '{}'", topics.commits))
                    .unwrap_or_default();
                format!(
                    "CREATE SINK {stream}_out FROM {stream} INTO KAFKA \
                     ('bootstrap.servers' = '{KAFKA_BROKERS}', 'topic' = '{}'{commits}) \
                     FORMAT JSON",
                    topics.of_stream(stream)
                )
            }
            #[cfg(feature = "delta-lake")]
            Self::Tables(directory) => format!(
                "CREATE SINK {stream}_out FROM {stream} INTO \"delta-lake\" ('table.path' = '{}', \
                 'write.mode' = 'append', 'auto.create' = 'true')",
                killed_pipeline::location(&directory.join(stream))
            ),
        }
    }

    /// Everything that is published to `stream` so far, as JSON rows of `columns`.
    async fn rows(&self, stream: &str, columns: &str) -> Vec<serde_json::Value> {
        match self {
            Self::Topics { topics, .. } => {
                read_topic(KAFKA_BROKERS, &topics.of_stream(stream), "read_committed")
                    .into_iter()
                    .map(|(_, row)| serde_json::from_str(&row.expect("a row")).expect("JSON row"))
                    .collect()
            }
            #[cfg(feature = "delta-lake")]
            Self::Tables(directory) => {
                let query = format!("SELECT {columns} FROM t");
                let rows = delta_table::query_table(&directory.join(stream), &query).await;
                let mut json = arrow::json::ArrayWriter::new(Vec::new());
                json.write_batches(&rows.iter().collect::<Vec<_>>())
                    .and_then(|()| json.finish())
                    .expect("JSON rows");
                let json = json.into_inner();
                if json.is_empty() {
                    return Vec::new();
                }
                serde_json::from_slice(&json).expect("JSON rows")
            }
        }
    }

    /// What the function whose main output is `stream` published to it.
    async fn totals(&self, stream: &str) -> Vec<PublishedTotal> {
        let rows = self.rows(stream, "account, total, closed").await;
        rows.iter()
            .map(|row| PublishedTotal {
                account: row["account"].as_str().expect("account").to_owned(),
                total: row["total"].as_i64().expect("total"),
                closed: row["closed"].as_bool().expect("closed"),
            })
            .collect()
    }

    /// The ids that are published to the named output, in order.
    async fn sampled_ids(&self) -> Vec<i64> {
        let rows = self.rows(SAMPLES, "id").await;
        sorted(rows.iter().map(|row| row["id"].as_i64().expect("id")))
    }

    /// The ids of the dead letters, in order.
    async fn refused_ids(&self) -> Vec<i64> {
        let columns = "id, dead_letter_reason, dead_letter_error";
        let rows = self.rows(DEAD_LETTERS, columns).await;
        sorted(rows.iter().map(|row| {
            let id = row["id"].as_i64().expect("id");
            assert_eq!(row["dead_letter_reason"], "row_error");
            assert_eq!(row["dead_letter_error"], format!("refused id {id}"));
            id
        }))
    }

    async fn first_missing(&self, expected: &Expected) -> Option<String> {
        let totals = self.totals(TOTALS).await;
        if let Some(open) = first_open(&totals, &expected.totals) {
            return Some(open);
        }
        let reports = self.totals(REPORTS).await;
        let mut expected_reports = expected.totals.iter();
        let unreported = expected_reports.find(|(account, total)| {
            let mut totals = reports.iter().filter(|report| report.account == **account);
            !totals.any(|report| report.total == **total)
        });
        if let Some((account, total)) = unreported {
            return Some(format!("the report of {account} at {total}"));
        }
        let lacks = |published: Vec<i64>, ids: &[i64]| {
            let mut ids = ids.iter().copied();
            ids.find(|id| published.binary_search(id).is_err())
        };
        if let Some(id) = lacks(self.sampled_ids().await, &expected.sampled_ids) {
            return Some(format!("sample {id}"));
        }
        lacks(self.refused_ids().await, &expected.refused_ids)
            .map(|id| format!("the dead letter of {id}"))
    }

    async fn published(&self) -> Published {
        Published {
            totals: self.totals(TOTALS).await,
            sampled_ids: self.sampled_ids().await,
            reports: self.totals(REPORTS).await,
            refused_ids: self.refused_ids().await,
        }
    }
}

/// Run `child` until nothing is missing from what it publishes.
async fn kill_once_complete(
    mut child: ChildPipeline,
    first_missing: impl AsyncFn() -> Option<String>,
) {
    let deadline = Instant::now() + CATCH_UP;
    while let Some(missing) = first_missing().await {
        child.assert_running();
        assert!(Instant::now() < deadline, "never published: {missing}");
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    child.kill();
}

/// The first account that did not close at its last total.
fn first_open(totals: &[PublishedTotal], expected: &BTreeMap<String, i64>) -> Option<String> {
    let mut expected = expected.iter();
    let (account, total) = expected.find(|(account, total)| {
        let mut closed = totals.iter().filter(|published| published.closed);
        !closed.any(|published| published.total == **total && published.account == **account)
    })?;
    Some(format!("{account} closed at {total}"))
}

fn sorted(ids: impl Iterator<Item = i64>) -> Vec<i64> {
    let mut ids = ids.collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

/// The contents of the function's outputs.
struct Published {
    totals: Vec<PublishedTotal>,
    sampled_ids: Vec<i64>,
    reports: Vec<PublishedTotal>,
    refused_ids: Vec<i64>,
}

impl Published {
    fn assert_each_once(&self, expected: &Expected) {
        assert_totals_published_once(&self.totals, &expected.totals);
        assert_eq!(self.sampled_ids, expected.sampled_ids);
        // A report follows a change, so no two are the same.
        assert!(!hold_a_replay(&self.reports), "a total was reported twice");
        assert_eq!(self.refused_ids, expected.refused_ids);
    }
}

/// What the function's outputs must hold of the rows that were produced.
struct Expected {
    /// The last total of each account.
    totals: BTreeMap<String, i64>,
    sampled_ids: Vec<i64>,
    refused_ids: Vec<i64>,
}

impl Expected {
    /// Of ids `0..written`.
    fn of_ids(written: i64) -> Self {
        Self {
            totals: last_totals((0..written).filter(|&id| !is_refused(id))),
            sampled_ids: (0..written).filter(|&id| is_sampled(id)).collect(),
            refused_ids: (0..written).filter(|&id| is_refused(id)).collect(),
        }
    }

    fn additions(&self) -> i64 {
        self.totals.values().map(|total| total / ROW_COUNT).sum()
    }
}

fn account_of(id: i64) -> String {
    format!("account-{}", id % ACCOUNTS)
}

/// The last total of each account over the rows `ids`.
fn last_totals(ids: impl Iterator<Item = i64>) -> BTreeMap<String, i64> {
    let mut totals = BTreeMap::new();
    for id in ids {
        *totals.entry(account_of(id)).or_default() += ROW_COUNT + id;
    }
    totals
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
            let account = account_of(id);
            send(
                id % i64::from(PARTITIONS),
                &account,
                id,
                FIRST_EVENT_MS + id,
            );
        }
        written += ROWS_PER_WRITE;
        producer.poll(WRITE_INTERVAL);
    }
    for partition in 0..i64::from(PARTITIONS) {
        send(partition, CLOSING_ACCOUNT, 0, FIRST_EVENT_MS + DAY_MS);
    }
    producer.flush(CATCH_UP).expect("flush the input");
    written
}

/// The additions of a row to a total: one for each row, and again for each replay of it.
fn additions(totals: &[PublishedTotal]) -> i64 {
    let additions = totals
        .iter()
        .filter(|published| !published.closed && published.account != CLOSING_ACCOUNT);
    i64::try_from(additions.count()).expect("row count")
}

fn assert_totals_published_once(totals: &[PublishedTotal], expected: &BTreeMap<String, i64>) {
    for (account, last) in expected {
        let of_account = |closed: bool| {
            let totals = totals
                .iter()
                .filter(|published| published.account == *account && published.closed == closed);
            sorted(totals.map(|published| published.total))
        };
        let additions = of_account(false);
        let row_counts = additions.iter().map(|total| total / ROW_COUNT);
        assert!(
            row_counts.eq(1..=last / ROW_COUNT),
            "{account} did not publish each of its rows once"
        );
        let closed = of_account(true);
        assert!(
            closed.windows(2).all(|pair| pair[0] < pair[1]),
            "{account} closed twice at one total"
        );
        assert_eq!(closed.last(), Some(last), "{account}");
    }
}

/// Whether some row was added to its account twice, at the same count of rows.
fn hold_a_replay(totals: &[PublishedTotal]) -> bool {
    let mut counts = BTreeSet::new();
    let mut added = totals.iter().filter(|total| !total.closed);
    added.any(|added| !counts.insert((&added.account, added.total / ROW_COUNT)))
}

/// The pipeline that the child process runs over the topic `input`.
struct Pipeline<'a> {
    dir: &'a Path,
    input: &'a str,
    /// The output and the input of each function.
    functions: &'a [(&'a str, &'a str)],
    /// The streams and sinks that read them.
    statements: Vec<String>,
    delivery: DeliveryGuarantee,
}

impl Pipeline<'_> {
    /// Kill the pipeline while it reads rows that are being produced; returns how many there were,
    /// and the pipeline running again.
    async fn run_across_kills(&self, destination: &Destination<'_>) -> (i64, ChildPipeline) {
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (input, stop) = (self.input.to_owned(), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || write_rows(&input, &stop))
        };
        let functions = self.functions.iter();
        let functions = functions.map(|(output, input)| format!("{output}={input}"));
        let functions = Vec::from_iter(functions).join(";");
        let statements = self.statements.join(";");
        let delivery = self.delivery.to_string();
        let spawn = || {
            ChildPipeline::spawn(
                "process_function_child_pipeline",
                &[
                    (CHILD_DIR, self.dir.as_os_str()),
                    (CHILD_INPUT, OsStr::new(self.input)),
                    (CHILD_FUNCTIONS, OsStr::new(&functions)),
                    (CHILD_STATEMENTS, OsStr::new(&statements)),
                    (CHILD_DELIVERY, OsStr::new(&delivery)),
                ],
            )
        };
        let published_rows = async || destination.totals(TOTALS).await.len() as u64;
        let must_replay = self.delivery == DeliveryGuarantee::AtLeastOnce;
        let mut kills = KILLS;
        let mut child = kill_after_progress(KILLS, spawn, published_rows, async || ()).await;
        while must_replay && kills < MOST_KILLS && !hold_a_replay(&destination.totals(TOTALS).await)
        {
            drop(child);
            child = kill_after_progress(1, spawn, published_rows, async || ()).await;
            kills += 1;
        }
        stop.store(true, Ordering::Release);
        let written = writer.await.expect("writer");
        eprintln!("{delivery} process function kill run: {kills} kills, {written} rows");
        (written, child)
    }
}

/// Kill the pipeline of one function while it reads rows that are being produced, then return what
/// it had to publish for them, and all that it did.
async fn publish_across_kills(
    dir: &Path,
    input: &str,
    destination: &Destination<'_>,
    delivery: DeliveryGuarantee,
) -> (Expected, Published) {
    let pipeline = Pipeline {
        dir,
        input,
        functions: &[(TOTALS, "events")],
        statements: STREAMS.map(|stream| destination.sink(stream)).to_vec(),
        delivery,
    };
    let (written, child) = pipeline.run_across_kills(destination).await;
    let expected = Expected::of_ids(written);
    kill_once_complete(child, async || destination.first_missing(&expected).await).await;
    let published = destination.published().await;
    eprintln!(
        "published {} additions, {} samples, {} reports and {} dead letters",
        additions(&published.totals),
        published.sampled_ids.len(),
        published.reports.len(),
        published.refused_ids.len()
    );
    (expected, published)
}

/// The names of the topics of one run.
struct Topics {
    input: String,
    /// The start of the name of each output's topic.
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
        let topics = Self {
            input,
            output,
            commits,
        };
        let outputs = STREAMS.map(|stream| topics.of_stream(stream));
        let mut data = vec![topics.input.as_str()];
        data.extend(outputs.iter().map(String::as_str));
        create_topics(brokers, &data, &topics.commits).await;
        Some(topics)
    }

    fn of_stream(&self, stream: &str) -> String {
        format!("{}-{stream}", self.output)
    }

    async fn delete(self) {
        let outputs = STREAMS.map(|stream| self.of_stream(stream));
        for topic in outputs.iter().chain([&self.input, &self.commits]) {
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
    let destination = Destination::Topics {
        topics: &topics,
        commits: false,
    };
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let (expected, published) =
        publish_across_kills(dir.path(), &topics.input, &destination, delivery).await;
    assert!(
        additions(&published.totals) > expected.additions(),
        "no kill fell between two checkpoints"
    );
    topics.delete().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_publish_every_row_exactly_once_to_topics() {
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let destination = Destination::Topics {
        topics: &topics,
        commits: true,
    };
    let delivery = DeliveryGuarantee::ExactlyOnce;
    let (expected, published) =
        publish_across_kills(dir.path(), &topics.input, &destination, delivery).await;
    published.assert_each_once(&expected);
    topics.delete().await;
}

#[cfg(feature = "delta-lake")]
#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_row_exactly_once_to_tables() {
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let destination = Destination::Tables(dir.path().join("output"));
    let storage = dir.path().join("storage");
    let delivery = DeliveryGuarantee::ExactlyOnce;
    let (expected, published) =
        publish_across_kills(&storage, &topics.input, &destination, delivery).await;
    published.assert_each_once(&expected);
    topics.delete().await;
}

/// How many rows each account got in each second, as `(account, end of the second)`.
#[cfg(feature = "delta-lake")]
fn rows_per_second(ids: impl Iterator<Item = i64>) -> BTreeMap<(String, i64), i64> {
    let mut counts = BTreeMap::new();
    for id in ids {
        let account = account_of(id);
        let ends_at = ((FIRST_EVENT_MS + id) / 1_000 + 1) * 1_000;
        *counts.entry((account, ends_at)).or_default() += 1;
    }
    counts
}

/// Two functions read the topic, a third one the named output of the first, and a window the totals
/// of the first.
#[cfg(feature = "delta-lake")]
#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_row_exactly_once_through_a_chain_of_functions() {
    const CHECKED: &str = "checked";
    const AUDITED: &str = "audited";
    const PER_SECOND: &str = "per_second";
    let Some(topics) = Topics::create().await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let destination = Destination::Tables(dir.path().join("output"));
    let mut statements = vec![
        "CREATE STREAM additions AS SELECT account, ts FROM totals WHERE NOT closed".to_owned(),
        format!(
            "CREATE STREAM {PER_SECOND} AS SELECT account, COUNT(*) AS n, \
             CAST(tumble_end(ts, INTERVAL '1' SECOND) AS BIGINT) AS ends_at FROM additions \
             GROUP BY account, tumble(ts, INTERVAL '1' SECOND), \
             tumble_end(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE"
        ),
    ];
    let published = [TOTALS, CHECKED, AUDITED, PER_SECOND];
    statements.extend(published.map(|stream| destination.sink(stream)));
    let pipeline = Pipeline {
        dir: &dir.path().join("storage"),
        input: &topics.input,
        functions: &[(AUDITED, SAMPLES), (TOTALS, "events"), (CHECKED, "events")],
        statements,
        delivery: DeliveryGuarantee::ExactlyOnce,
    };
    let (written, child) = pipeline.run_across_kills(&destination).await;

    let accepted = || (0..written).filter(|&id| !is_refused(id));
    let last = last_totals(accepted());
    let last_sampled = last_totals((0..written).filter(|&id| is_sampled(id)));
    let expected = [(TOTALS, &last), (CHECKED, &last), (AUDITED, &last_sampled)];
    let expected_counts = rows_per_second(accepted());
    let counts = async || {
        let rows = destination.rows(PER_SECOND, "account, n, ends_at").await;
        rows.into_iter()
            .map(|row| {
                let account = row["account"].as_str().expect("account").to_owned();
                let number = |column: &str| row[column].as_i64().expect("a number");
                ((account, number("ends_at") / 1_000), number("n"))
            })
            .collect::<Vec<_>>()
    };
    kill_once_complete(child, async || {
        for (stream, totals) in expected {
            if let Some(open) = first_open(&destination.totals(stream).await, totals) {
                return Some(format!("{stream}: {open}"));
            }
        }
        let missing = expected_counts.len().saturating_sub(counts().await.len());
        (missing > 0).then(|| format!("{missing} rows of {PER_SECOND}"))
    })
    .await;

    for (stream, totals) in expected {
        assert_totals_published_once(&destination.totals(stream).await, totals);
    }
    let counts = counts().await;
    assert_eq!(counts.len(), expected_counts.len());
    assert_eq!(BTreeMap::from_iter(counts), expected_counts);
    topics.delete().await;
}
