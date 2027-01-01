//! A running exactly-once pipeline with a process function migrates its topology, and the function
//! goes on with its state and timers: every row gets the next number of its account, before and
//! after the migration, and each account's timer, set before it, fires once at the end. The sink
//! that the migration keeps commits each output row once, and the ones that it removes and adds
//! split them. The migration also drops a function and adds another one, which starts empty: their
//! sinks split the rows at the checkpoint that the migration continues. This holds across a
//! `kill -9` at any point of the migration, while the parent process keeps writing the files that
//! the source reads.

#![cfg(all(feature = "files", feature = "delta-lake"))]

#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;
#[path = "common/delta_table.rs"]
mod delta_table;
// Its child process and table location serve these tests, not its pipeline runner.
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
// Its kill point at the migrated pipeline's start serves table tests only.
#[allow(dead_code)]
#[path = "common/live_migration_kills.rs"]
mod live_migration_kills;
// Its version reader serves other tests.
#[allow(dead_code)]
#[path = "common/local_catalog.rs"]
mod local_catalog;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use checkpointed_db::{checkpoint, open};
use killed_pipeline::location;
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::process_function::{
    ActivationRows, DueTimers, KeyedRows, LateRowPolicy, NamedOutput, NamedOutputRows,
    NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
    ProcessFunctionLimits, ProcessRuntime, RecordErrorPolicy, TimerChange, TimerOperation,
};
use laminar_db::{DbError, LaminarDB};
use live_migration_kills::{
    kill_live_migration_in, live_child_paths, migrate_until_killed, LiveKillPoint,
};
use local_catalog::await_namespace_released;
use tokio::task::JoinSet;

const CHILD_TEST: &str = "live_migrating_process_function_child";
const ACCOUNTS: i64 = 8;
const ROWS_PER_FILE: i64 = 50;
const WRITE_INTERVAL: Duration = Duration::from_millis(50);
/// Rows the kept sink commits before the migration.
const PARENT_ROWS: usize = 1_000;
/// Rows written after the migrated pipeline has started, or was killed.
const ROWS_AFTER: i64 = 500;
const DEADLINE: Duration = Duration::from_secs(120);
/// Event time of id 0. Each id is one millisecond later.
const FIRST_EVENT_MS: i64 = 1_700_000_000_000;
/// Every account closes a day after the first row.
const CLOSE_AT_MS: i64 = FIRST_EVENT_MS + 86_400_000;
/// Its one row takes the watermark past every close.
const CLOSING_ACCOUNT: &str = "closing";
/// The id of the row that a timer writes.
const CLOSED: i64 = -1;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

fn descriptor() -> ProcessFunctionDescriptor {
    let count = Field::new("n", DataType::Int64, true);
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "numbered".into(),
        pipeline_state_id: "numbered_v1".into(),
        implementation_digest: "a".repeat(64),
        input_schema: Arc::new(schema().project(&[0, 1, 3]).unwrap()),
        output_schema: schema(),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![count])),
        added_state_columns: Vec::new(),
        timer_names: vec!["close".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::DeadLetter,
        named_outputs: vec![NamedOutput {
            name: "closed".into(),
            schema: schema(),
            event_time_column: "ts".into(),
        }],
    }
}

/// Numbers the rows of each account, and at the close writes the last number.
struct Numbered;

impl NativeProcessFunction for Numbered {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        Ok(match call {
            ProcessCall::Rows(call) => number_rows(call),
            ProcessCall::Timers(call) => close_accounts(call),
        })
    }
}

fn number_rows(call: &KeyedRows) -> ProcessChanges {
    let stored = call.state.column(0).as_primitive::<Int64Type>();
    let mut counts = stored
        .iter()
        .map(Option::unwrap_or_default)
        .collect::<Vec<_>>();
    let numbers = call.key_indices.iter().map(|&key| {
        counts[key as usize] += 1;
        counts[key as usize]
    });
    let numbers: ArrayRef = Arc::new(numbers.collect::<Int64Array>());
    let [account, id, ts] = call.rows.columns() else {
        unreachable!("the input has three columns");
    };
    let columns = [account, id, &numbers, ts].map(Arc::clone).to_vec();
    let state = RecordBatch::try_new(call.state.schema(), vec![numbers]).unwrap();
    let output = RecordBatch::try_new(schema(), columns).unwrap();
    ProcessChanges {
        output: Some(ActivationRows::one_each(output)),
        state: Some(ActivationRows::one_each(state)),
        timers: (0..)
            .take(call.rows.num_rows())
            .map(|activation| TimerChange {
                activation,
                name: "close".into(),
                operation: TimerOperation::Set {
                    at_us: CLOSE_AT_MS * 1_000,
                },
            })
            .collect(),
        ..ProcessChanges::default()
    }
}

fn close_accounts(call: &DueTimers) -> ProcessChanges {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(call.keys.clone()),
        Arc::new(Int64Array::from(vec![CLOSED; call.keys.len()])),
        Arc::clone(call.state.column(0)),
        Arc::new(call.times.clone()),
    ];
    ProcessChanges {
        named_outputs: vec![NamedOutputRows {
            name: "closed".into(),
            rows: ActivationRows::one_each(RecordBatch::try_new(schema(), columns).unwrap()),
        }],
        ..ProcessChanges::default()
    }
}

/// The database's storage, and the files that its source reads while a task writes them.
struct Run {
    storage: tempfile::TempDir,
    writer: Writer,
    _input: tempfile::TempDir,
}

impl Run {
    fn start() -> Self {
        let storage = tempfile::tempdir().unwrap();
        let input = tempfile::tempdir().unwrap();
        std::fs::create_dir(landing(input.path())).unwrap();
        // The child finds the input through its storage directory.
        std::fs::write(
            storage.path().join("input-directory"),
            input.path().to_str().unwrap(),
        )
        .unwrap();
        Self {
            storage,
            writer: Writer::start(input.path()),
            _input: input,
        }
    }
}

impl AsRef<Path> for Run {
    fn as_ref(&self) -> &Path {
        self.storage.path()
    }
}

fn landing(input: &Path) -> PathBuf {
    input.join("landing")
}

fn input_of(storage: &Path) -> PathBuf {
    std::fs::read_to_string(storage.join("input-directory"))
        .expect("input directory")
        .into()
}

/// Writes one file of rows in whole.
fn write_file(input: &Path, name: &str, rows: impl Iterator<Item = (String, i64, i64)>) {
    let rows = rows.map(|(account, id, at_ms)| {
        format!("{{\"account\":\"{account}\",\"id\":{id},\"ts\":{at_ms}}}\n")
    });
    let staged = input.join(name);
    std::fs::write(&staged, rows.collect::<String>()).expect("stage a file");
    std::fs::rename(&staged, landing(input).join(name)).expect("move a file in");
}

/// Writes rows into the source's directory until it is finished or dropped.
struct Writer {
    input: PathBuf,
    stop: Arc<AtomicBool>,
    /// One task, which returns the number of rows.
    written: JoinSet<i64>,
}

impl Writer {
    fn start(input: &Path) -> Self {
        let input = input.to_owned();
        let stop = Arc::new(AtomicBool::new(false));
        let mut written = JoinSet::new();
        written.spawn({
            let (input, stop) = (input.clone(), Arc::clone(&stop));
            async move {
                let mut ids = 0;
                let mut last = i64::MAX;
                while ids < last {
                    let rows = (ids..ids + ROWS_PER_FILE)
                        .map(|id| (format!("a{}", id % ACCOUNTS), id, FIRST_EVENT_MS + id));
                    write_file(&input, &format!("{ids:09}.json"), rows);
                    ids += ROWS_PER_FILE;
                    if last == i64::MAX && stop.load(Ordering::Acquire) {
                        last = ids + ROWS_AFTER;
                    }
                    tokio::time::sleep(WRITE_INTERVAL).await;
                }
                ids
            }
        });
        Self {
            input,
            stop,
            written,
        }
    }

    /// Writes [`ROWS_AFTER`] rows more, then the one that closes the accounts, and returns the
    /// number of rows before that one.
    async fn finish(&mut self) -> i64 {
        self.stop.store(true, Ordering::Release);
        let written = self.written.join_next().await.expect("one task");
        let written = written.expect("writer");
        let closing = (CLOSING_ACCOUNT.to_owned(), written, CLOSE_AT_MS + 1);
        write_file(
            &self.input,
            &format!("{written:09}.json"),
            std::iter::once(closing),
        );
        written
    }
}

fn table(storage: &Path, sink: &str) -> PathBuf {
    storage.join("tables").join(sink)
}

fn sink(name: &str, input: &str, storage: &Path) -> String {
    format!(
        "CREATE SINK {name} FROM {input} INTO \"delta-lake\" ('table.path' = '{}', \
         'write.mode' = 'append', 'auto.create' = 'true')",
        location(&table(storage, name))
    )
}

fn parent(storage: &Path) -> Vec<String> {
    vec![
        format!(
            "CREATE SOURCE events (account VARCHAR NOT NULL, id BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
             FROM FILES ('path' = '{}', 'poll_interval' = '20ms', \
             'stabilisation_delay' = '1ms') FORMAT JSON",
            location(&landing(&input_of(storage)))
        ),
        sink("kept", "numbered", storage),
        sink("removed", "numbered", storage),
        sink("closed", "numbered_closed", storage),
        sink("left", "leaving", storage),
    ]
}

/// Replaces a sink of the function that stays, drops `leaving` and creates `joining`.
fn migration(storage: &Path) -> String {
    [
        "DROP SINK removed".to_owned(),
        sink("added", "numbered", storage),
        sink("late", "numbered_dead_letter", storage),
        "DROP STREAM leaving CASCADE".to_owned(),
        "CREATE STREAM joining AS SELECT * FROM laminar_process('events')".to_owned(),
        sink("joined", "joining", storage),
    ]
    .join(";")
}

async fn register(db: &LaminarDB, function: &str) {
    db.register_native_process_function(function, "events", descriptor(), Arc::new(Numbered))
        .await
        .expect(function);
}

/// Starts the database in `storage` with `functions` over the parent's definitions.
async fn start_with(storage: &Path, functions: [&str; 2]) -> Arc<LaminarDB> {
    let db = open(storage, DeliveryGuarantee::ExactlyOnce, &[] as &[&str]).await;
    for function in functions {
        register(&db, function).await;
    }
    for statement in parent(storage) {
        db.execute(&statement).await.expect(&statement);
    }
    db.start().await.expect("start");
    db
}

/// The numbers that a sink committed for each output row, by its account and id.
async fn numbers(storage: &Path, sink: &str) -> BTreeMap<(String, i64), Vec<i64>> {
    let mut numbers = BTreeMap::<_, Vec<_>>::new();
    for batch in
        delta_table::query_table(&table(storage, sink), "SELECT account, id, n FROM t").await
    {
        let accounts = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
        let accounts = accounts.as_any().downcast_ref::<StringArray>().unwrap();
        let ids = batch.column(1).as_primitive::<Int64Type>();
        let counts = batch.column(2).as_primitive::<Int64Type>();
        for row in 0..batch.num_rows() {
            let key = (accounts.value(row).to_owned(), ids.value(row));
            numbers.entry(key).or_default().push(counts.value(row));
        }
    }
    numbers
}

async fn late_rows(storage: &Path) -> usize {
    let late = delta_table::query_table(&table(storage, "late"), "SELECT id FROM t").await;
    late.iter().map(RecordBatch::num_rows).sum()
}

/// Checkpoints the running `db` until `sink` has committed `rows` rows.
async fn checkpoint_until(db: &LaminarDB, storage: &Path, sink: &str, rows: usize) {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let committed = numbers(storage, sink).await.len();
        if committed >= rows {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sink {sink} committed {committed} of {rows} rows"
        );
        checkpoint(db).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Checks that every row was numbered and committed once by the kept sink, and once by either the
/// removed or the added one, and that each account closed once with its last number.
async fn assert_state_went_on(db: &LaminarDB, storage: &Path, written: i64) {
    let accounts = usize::try_from(ACCOUNTS).unwrap();
    checkpoint_until(db, storage, "closed", accounts).await;
    let kept = numbers(storage, "kept").await;
    let removed = numbers(storage, "removed").await;
    let added = numbers(storage, "added").await;
    for id in 0..written {
        let key = (format!("a{}", id % ACCOUNTS), id);
        let number = vec![id / ACCOUNTS + 1];
        assert_eq!(kept.get(&key), Some(&number), "kept row {id}");
        assert!(
            (removed.get(&key) == Some(&number)) != (added.get(&key) == Some(&number)),
            "row {id}: removed sink {:?}, added sink {:?}",
            removed.get(&key),
            added.get(&key)
        );
    }
    assert!(!removed.is_empty() && !added.is_empty());
    let left = numbers(storage, "left").await;
    let joined = numbers(storage, "joined").await;
    let first_joined = joined.keys().map(|(_, id)| *id).min().unwrap();
    assert!(!left.is_empty());
    for id in 0..written {
        let key = (format!("a{}", id % ACCOUNTS), id);
        let (sink, ran_since) = if id < first_joined {
            (&left, 0)
        } else {
            (&joined, first_joined)
        };
        let earlier = (ran_since..=id).filter(|other| other % ACCOUNTS == id % ACCOUNTS);
        let number = vec![i64::try_from(earlier.count()).unwrap()];
        assert_eq!(sink.get(&key), Some(&number), "row {id} at {first_joined}");
    }
    let closing_row = 1;
    assert_eq!(kept.len() as i64, written + closing_row);
    assert_eq!((removed.len() + added.len()) as i64, written + closing_row);
    assert_eq!((left.len() + joined.len()) as i64, written + closing_row);
    let closed = numbers(storage, "closed").await;
    for account in 0..ACCOUNTS {
        let rows = (0..written).filter(|id| id % ACCOUNTS == account).count();
        let last = vec![i64::try_from(rows).unwrap()];
        let key = (format!("a{account}"), CLOSED);
        assert_eq!(closed.get(&key), Some(&last), "account {account}");
    }
    assert_eq!(late_rows(storage).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_pipeline_replaces_a_function_and_the_other_goes_on() {
    let mut run = Run::start();
    let storage = run.storage.path();
    let db = start_with(storage, ["numbered", "leaving"]).await;
    checkpoint_until(&db, storage, "left", PARENT_ROWS).await;
    register(&db, "joining").await;
    db.execute(&migration(storage)).await.expect("migrate");
    let written = run.writer.finish().await;
    assert_state_went_on(&db, storage, written).await;
    db.shutdown().await.expect("shutdown");
}

/// Child role: commit the parent, migrate it while it runs, then checkpoint until killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_migrating_process_function_child() {
    let Some((storage, marker)) = live_child_paths() else {
        return;
    };
    let db = start_with(&storage, ["numbered", "leaving"]).await;
    checkpoint_until(&db, &storage, "left", PARENT_ROWS).await;
    register(&db, "joining").await;
    migrate_until_killed(&db, &storage, &marker, &migration(&storage)).await;
}

async fn assert_a_kill_loses_no_state(kill_point: LiveKillPoint) {
    let mut run = kill_live_migration_in(CHILD_TEST, kill_point, Run::start).await;
    let storage = run.storage.path();
    await_namespace_released(storage).await;
    let db = if kill_point.is_after_recording() {
        start_with(storage, ["numbered", "joining"]).await
    } else {
        let db = start_with(storage, ["numbered", "leaving"]).await;
        register(&db, "joining").await;
        db.execute(&migration(storage)).await.expect("migrate");
        db
    };
    let written = run.writer.finish().await;
    assert_state_went_on(&db, storage, written).await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_before_the_migration_is_recorded_loses_no_state() {
    assert_a_kill_loses_no_state(LiveKillPoint::Started).await;
    assert_a_kill_loses_no_state(LiveKillPoint::CheckpointTaken).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kill_after_the_migration_is_recorded_loses_no_state() {
    assert_a_kill_loses_no_state(LiveKillPoint::Recorded).await;
    assert_a_kill_loses_no_state(LiveKillPoint::TargetAttemptOpen).await;
    assert_a_kill_loses_no_state(LiveKillPoint::TargetCommitted).await;
}
