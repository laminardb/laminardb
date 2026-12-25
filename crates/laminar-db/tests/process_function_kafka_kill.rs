//! A native process function at-least-once between two Kafka topics, across process kills.
//!
//! The parent produces rows into an input topic of several partitions while a child process (this
//! test binary, re-executed) sums them per account, and it kills the child without warning several
//! times. A total counts its rows as well as their ids, and a timer publishes the last total of each
//! account: it must hold every produced row once, although rows are replayed after a kill.
//!
//! It skips when no broker answers at `127.0.0.1:19092`, unless `LAMINAR_REQUIRE_REDPANDA=1` is set.
//! `tests/docker/compose.yml` provides one (start `redpanda` with its own `-p` project name).

#![cfg(feature = "kafka")]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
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
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Message, Offset, TopicPartitionList};

#[allow(dead_code)]
#[path = "common/kafka.rs"]
mod kafka;
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;

use kafka::{create_topic, delete_topic, kafka_test_brokers, KAFKA_BROKERS};
use killed_pipeline::{execute, kill_after_progress, open, start_until_killed, ChildPipeline};

const CHILD_DIR: &str = "LAMINAR_PROCESS_KAFKA_DIR";
const CHILD_INPUT: &str = "LAMINAR_PROCESS_KAFKA_INPUT";
const CHILD_OUTPUT: &str = "LAMINAR_PROCESS_KAFKA_OUTPUT";
const KILLS: u64 = 4;
const PARTITIONS: i32 = 3;
const ACCOUNTS: i64 = 8;
const ROWS_PER_WRITE: i64 = 100;
const WRITE_INTERVAL: Duration = Duration::from_millis(20);
const CATCH_UP: Duration = Duration::from_secs(60);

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
    let (Some(dir), Ok(input), Ok(output)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_INPUT),
        std::env::var(CHILD_OUTPUT),
    ) else {
        return;
    };
    let db = open(&dir, DeliveryGuarantee::AtLeastOnce).await;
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
    let sink = format!(
        "CREATE SINK out FROM totals INTO KAFKA \
         ('bootstrap.servers' = '{KAFKA_BROKERS}', 'topic' = '{output}') FORMAT JSON"
    );
    execute(&db, &sink).await;
    start_until_killed(&db).await;
}

struct Topics {
    input: String,
    output: String,
}

impl Topics {
    async fn create() -> Self {
        let run = uuid::Uuid::new_v4();
        let topics = Self {
            input: format!("process-kill-in-{run}"),
            output: format!("process-kill-out-{run}"),
        };
        create_topic(KAFKA_BROKERS, &topics.input, PARTITIONS).await;
        create_topic(KAFKA_BROKERS, &topics.output, 1).await;
        topics
    }

    async fn delete(self) {
        delete_topic(KAFKA_BROKERS, &self.input).await;
        delete_topic(KAFKA_BROKERS, &self.output).await;
    }

    fn spawn_child(&self, dir: &Path) -> ChildPipeline {
        ChildPipeline::spawn(
            "process_function_child_pipeline",
            &[
                (CHILD_DIR, dir.as_os_str()),
                (CHILD_INPUT, OsStr::new(&self.input)),
                (CHILD_OUTPUT, OsStr::new(&self.output)),
            ],
        )
    }

    fn output_reader(&self) -> BaseConsumer {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", KAFKA_BROKERS)
            .set("group.id", &self.output)
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .create()
            .expect("output reader");
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(&self.output, 0, Offset::Beginning)
            .expect("output offset");
        reader.assign(&assignment).expect("assign the output");
        reader
    }

    fn published_rows(&self, reader: &BaseConsumer) -> u64 {
        let (first, next) = reader
            .fetch_watermarks(&self.output, 0, Duration::from_secs(10))
            .expect("output offsets");
        u64::try_from(next - first).expect("offsets in order")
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

/// Read the output until each account closed at its expected total; returns how often the children
/// published a row's addition, which is once per row and again for each replay of it.
fn read_until_closed(reader: &BaseConsumer, mut open: BTreeMap<String, i64>) -> i64 {
    let mut additions = 0;
    let deadline = Instant::now() + CATCH_UP;
    while !open.is_empty() {
        assert!(
            Instant::now() < deadline,
            "accounts never closed at these totals: {open:?}"
        );
        let message = match reader.poll(Duration::from_millis(200)) {
            None | Some(Err(KafkaError::PartitionEOF(_))) => continue,
            Some(message) => message.expect("read the output"),
        };
        let row: serde_json::Value =
            serde_json::from_slice(message.payload().expect("an output row")).expect("JSON row");
        let account = row["account"].as_str().expect("account");
        if !row["closed"].as_bool().expect("closed") {
            additions += i64::from(account != CLOSING_ACCOUNT);
        } else if open.get(account).copied() == row["total"].as_i64() {
            open.remove(account);
        }
    }
    additions
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_lose_no_row_and_add_none_twice() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    if kafka_test_brokers().is_none() {
        return;
    }
    let dir = tempfile::tempdir().expect("dir");
    let topics = Topics::create().await;
    let reader = topics.output_reader();
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (input, stop) = (topics.input.clone(), Arc::clone(&stop));
        tokio::task::spawn_blocking(move || write_rows(&input, &stop))
    };
    let mut child = kill_after_progress(
        KILLS,
        || topics.spawn_child(dir.path()),
        async || topics.published_rows(&reader),
        async || (),
    )
    .await;
    stop.store(true, Ordering::Release);
    let written = writer.await.expect("writer");

    let replayed = read_until_closed(&reader, expected_totals(written)) - written;
    child.assert_running();
    child.kill();
    eprintln!("process function kill run: {KILLS} kills, {written} rows, {replayed} replayed");
    assert!(replayed > 0, "no kill fell between two checkpoints");
    topics.delete().await;
}
