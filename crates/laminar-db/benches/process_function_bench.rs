use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::Int64Type;
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use criterion::{criterion_group, criterion_main, Criterion};
use laminar_db::process_function::{
    ActivationRows, KeyedRows, LateRowPolicy, NamedOutput, NativeProcessFunction, ProcessCall,
    ProcessChanges, ProcessFunctionDescriptor, ProcessFunctionLimits, RecordErrorPolicy,
};
#[cfg(feature = "benchmark-internals")]
use laminar_db::process_function::{TimerChange, TimerOperation};
use laminar_db::subscription::{PortalFrame, SubscribeStart};
use laminar_db::{DbError, LaminarDB};

struct RunningTotal {
    output_schema: Arc<Schema>,
}

impl RunningTotal {
    fn new() -> Self {
        Self {
            output_schema: output_schema(),
        }
    }
}

impl NativeProcessFunction for RunningTotal {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        let ProcessCall::Rows(call) = call else {
            return Err(DbError::InvalidOperation("unexpected timer".into()));
        };
        let amounts = call.rows.column(1).as_primitive::<Int64Type>().values();
        let mut totals_by_key = call
            .state
            .column(0)
            .as_primitive::<Int64Type>()
            .iter()
            .map(Option::unwrap_or_default)
            .collect::<Vec<_>>();
        let totals = call
            .key_indices
            .iter()
            .zip(amounts)
            .map(|(&key, amount)| {
                let total = &mut totals_by_key[key as usize];
                *total = total
                    .checked_add(*amount)
                    .ok_or_else(|| DbError::InvalidOperation("running total overflow".into()))?;
                Ok(*total)
            })
            .collect::<Result<Vec<_>, DbError>>()?;
        let totals: ArrayRef = Arc::new(Int64Array::from(totals));
        let invalid = |error: ArrowError| DbError::InvalidOperation(error.to_string());
        let output = RecordBatch::try_new(
            Arc::clone(&self.output_schema),
            vec![
                Arc::clone(call.rows.column(0)),
                Arc::clone(&totals),
                Arc::clone(call.rows.column(2)),
            ],
        )
        .map_err(invalid)?;
        let state = RecordBatch::try_new(call.state.schema(), vec![totals]).map_err(invalid)?;
        Ok(ProcessChanges {
            output: Some(ActivationRows::one_each(output)),
            state: Some(ActivationRows::one_each(state)),
            ..ProcessChanges::default()
        })
    }
}

/// Every key has one timer, which fires each second of its clock and publishes a row.
#[cfg(feature = "benchmark-internals")]
struct Ticks;

#[cfg(feature = "benchmark-internals")]
impl Ticks {
    const TIMER: &str = "tick";
    const INTERVAL_US: i64 = 1_000_000;

    fn after(times: &TimestampMicrosecondArray) -> Vec<TimerChange> {
        (0..)
            .zip(times.values())
            .map(|(activation, at_us)| TimerChange {
                activation,
                name: Self::TIMER.into(),
                operation: TimerOperation::Set {
                    at_us: at_us + Self::INTERVAL_US,
                },
            })
            .collect()
    }
}

#[cfg(feature = "benchmark-internals")]
impl NativeProcessFunction for Ticks {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        match call {
            ProcessCall::Rows(call) => Ok(ProcessChanges {
                timers: Self::after(call.rows.column(2).as_primitive()),
                ..ProcessChanges::default()
            }),
            ProcessCall::Timers(call) => {
                let output = RecordBatch::try_new(
                    output_schema(),
                    vec![
                        Arc::new(call.keys.clone()),
                        Arc::new(Int64Array::from(vec![0; call.state.num_rows()])),
                        Arc::new(call.event_times()),
                    ],
                )
                .map_err(|error| DbError::InvalidOperation(error.to_string()))?;
                Ok(ProcessChanges {
                    output: Some(ActivationRows::one_each(output)),
                    timers: Self::after(&call.times),
                    ..ProcessChanges::default()
                })
            }
        }
    }
}

fn output_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("total", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

fn state_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "total",
        DataType::Int64,
        true,
    )]))
}

fn input_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("account", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

fn running_total_descriptor(input_schema: Arc<Schema>) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        runtime: laminar_db::process_function::ProcessRuntime::NativeRust,
        function_id: "running_total".into(),
        pipeline_state_id: "native_latency_v1".into(),
        implementation_digest: "a".repeat(64),
        input_schema,
        output_schema: output_schema(),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: state_schema(),
        added_state_columns: Vec::new(),
        timer_names: Vec::new(),
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
        named_outputs: Vec::new(),
    }
}

/// Rows with `distinct_keys` keys, an amount of one and one event time.
fn input_rows(schema: &Arc<Schema>, row_count: usize, distinct_keys: usize) -> RecordBatch {
    let keys = (0..row_count)
        .map(|row| format!("account-{}", row % distinct_keys))
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(Int64Array::from(vec![1; row_count])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_000_000; row_count])),
        ],
    )
    .unwrap()
}

/// Push one batch into `events` and wait for every row of `activity`.
fn measure_round_trips(
    criterion: &mut Criterion,
    name: &str,
    runtime: &tokio::runtime::Runtime,
    db: &LaminarDB,
    row_count: usize,
    distinct_keys: usize,
) {
    let source = db.source_untyped("events").unwrap();
    let mut portal = runtime
        .block_on(db.open_subscription("activity", None, SubscribeStart::Tail))
        .unwrap();
    let batch = input_rows(source.schema(), row_count, distinct_keys);
    criterion.bench_function(name, |bench| {
        bench.iter(|| {
            runtime.block_on(async {
                source.push_arrow(batch.clone()).unwrap();
                let mut received = 0;
                while received < row_count {
                    match portal.next_frame().await {
                        Some(PortalFrame::Batch { batch, .. }) => {
                            received += batch.num_rows();
                        }
                        Some(PortalFrame::Barrier { .. }) => {}
                        other => panic!("process benchmark output unavailable: {other:?}"),
                    }
                }
                assert_eq!(received, row_count);
                black_box(received)
            })
        });
    });
}

fn native_end_to_end(
    criterion: &mut Criterion,
    name: &str,
    row_count: usize,
    distinct_keys: usize,
    named_outputs: Vec<NamedOutput>,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let db = runtime.block_on(async {
        let db = LaminarDB::open().unwrap();
        db.execute(
            "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
        )
        .await
        .unwrap();
        let source = db.source_untyped("events").unwrap();
        db.register_native_process_function(
            "activity",
            "events",
            ProcessFunctionDescriptor {
                named_outputs,
                ..running_total_descriptor(source.schema().clone())
            },
            Arc::new(RunningTotal::new()),
        )
        .await
        .unwrap();
        db.start().await.unwrap();
        db
    });
    measure_round_trips(criterion, name, &runtime, &db, row_count, distinct_keys);
    runtime.block_on(db.shutdown()).unwrap();
}

fn native_one_row_end_to_end(criterion: &mut Criterion) {
    native_end_to_end(
        criterion,
        "native_process_one_row_end_to_end",
        1,
        1,
        Vec::new(),
    );
}

/// The handler writes nothing to the named outputs, so they show what an idle one costs a cycle.
fn native_idle_named_outputs(criterion: &mut Criterion) {
    for (name, count) in [
        ("native_process_one_row_1_idle_output", 1),
        ("native_process_one_row_16_idle_outputs", 16),
    ] {
        let named_outputs = (0..count).map(|index| NamedOutput {
            name: format!("idle_{index}"),
            schema: output_schema(),
            event_time_column: "ts".into(),
        });
        native_end_to_end(criterion, name, 1, 1, named_outputs.collect());
    }
}

fn native_batch_end_to_end(criterion: &mut Criterion) {
    for (name, distinct_keys) in [
        ("native_process_64_distinct_keys", 64),
        ("native_process_64_same_key", 1),
    ] {
        native_end_to_end(criterion, name, 64, distinct_keys, Vec::new());
    }
}

/// Runs only when `LAMINAR_PROCESS_PYTHON` names an interpreter that has the worker's dependencies.
#[cfg(feature = "process-remote")]
fn python_end_to_end(criterion: &mut Criterion) {
    use laminar_db::process_function::remote::{LocalPythonWorker, LocalPythonWorkerConfig};

    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let repository = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example = repository.join("examples/process_python");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    for (name, row_count, distinct_keys) in [
        ("python_process_one_row_end_to_end", 1, 1),
        ("python_process_64_distinct_keys", 64, 64),
        ("python_process_64_same_key", 64, 1),
        ("python_process_4096_rows_256_keys", 4096, 256),
    ] {
        let (db, worker) = runtime.block_on(async {
            let worker = LocalPythonWorker::start(LocalPythonWorkerConfig {
                python: python.clone().into(),
                manifest: example.join("handler.manifest.json"),
                handler_file: example.join("handler.py"),
                python_paths: vec![repository.join("python/laminardb_process")],
                max_in_flight: 2,
                timeout: std::time::Duration::from_secs(5),
            })
            .await
            .unwrap();
            let db = LaminarDB::open().unwrap();
            db.execute(
                "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
                 ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
            )
            .await
            .unwrap();
            db.register_remote_process_function(
                "activity",
                "events",
                worker.client().descriptor().clone(),
                worker.client(),
            )
            .await
            .unwrap();
            db.start().await.unwrap();
            (db, worker)
        });
        measure_round_trips(criterion, name, &runtime, &db, row_count, distinct_keys);
        runtime.block_on(async {
            db.shutdown().await.unwrap();
            worker.shutdown().await.unwrap();
        });
    }
}

/// Capture and restore 100,000 keys, the default `max_keys`.
#[cfg(feature = "benchmark-internals")]
fn native_operator_checkpoint(criterion: &mut Criterion) {
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let handler = Arc::new(RunningTotal::new());
    let keys = ProcessFunctionLimits::default().max_keys;
    let rows = input_rows(&input_schema(), keys, keys);
    let mut fixture = runtime.block_on(async {
        let mut fixture = NativeProcessBenchmark::new(
            running_total_descriptor(input_schema()),
            handler.clone(),
            NativeProcessBenchmarkMode::Local,
        )
        .await
        .unwrap();
        for start in (0..keys).step_by(4_000) {
            fixture.step(&rows.slice(start, 4_000)).await.unwrap();
        }
        fixture
    });
    criterion.bench_function("native_operator_capture_100k_keys", |bench| {
        bench.iter(|| black_box(fixture.checkpoint().unwrap()));
    });
    let checkpoint = fixture.checkpoint().unwrap();
    eprintln!("100k keys: {} vnode bytes", checkpoint.vnode_bytes());
    criterion.bench_function("native_operator_restore_100k_keys", |bench| {
        bench.iter(|| {
            black_box(
                NativeProcessBenchmark::restore(
                    running_total_descriptor(input_schema()),
                    handler.clone(),
                    &checkpoint,
                )
                .unwrap(),
            )
        });
    });
}

#[cfg(feature = "benchmark-internals")]
fn native_operator_routing(criterion: &mut Criterion) {
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let input_schema = input_schema();
    for (path, mode) in [
        ("local", NativeProcessBenchmarkMode::Local),
        ("single_owner", NativeProcessBenchmarkMode::SingleOwner),
        ("two_owners", NativeProcessBenchmarkMode::TwoOwners),
    ] {
        for (shape, rows, keys) in [
            ("one_row", 1, 1),
            ("64_distinct", 64, 64),
            ("64_same_key", 64, 1),
        ] {
            let mut fixture = runtime
                .block_on(NativeProcessBenchmark::new(
                    running_total_descriptor(Arc::clone(&input_schema)),
                    Arc::new(RunningTotal::new()),
                    mode,
                ))
                .unwrap();
            let batch = input_rows(&input_schema, rows, keys);
            criterion.bench_function(&format!("native_operator_{path}_{shape}"), |bench| {
                bench
                    .iter(|| black_box(runtime.block_on(fixture.step(black_box(&batch))).unwrap()));
            });
        }
    }
}

/// Keys that came from a node that was ahead, until this node has caught up.
#[cfg(feature = "benchmark-internals")]
fn native_operator_keys_ahead(criterion: &mut Criterion) {
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for (name, rows, keys) in [
        ("native_operator_one_row_of_a_key_ahead", 1, 1),
        ("native_operator_64_rows_of_keys_ahead", 64, 64),
    ] {
        let fixture = NativeProcessBenchmark::new(
            running_total_descriptor(input_schema()),
            Arc::new(RunningTotal::new()),
            NativeProcessBenchmarkMode::Local,
        );
        let mut fixture = runtime.block_on(fixture).unwrap();
        // The rows are of the first second.
        runtime.block_on(fixture.advance(1_000)).unwrap();
        fixture.leave_keys_ahead_of(500);
        let batch = input_rows(&input_schema(), rows, keys);
        criterion.bench_function(name, |bench| {
            bench.iter(|| {
                let output = runtime.block_on(fixture.step(black_box(&batch))).unwrap();
                assert_eq!(output[0].num_rows(), rows);
                black_box(output)
            });
        });
    }
}

/// Each iteration fires and sets again one timer of every key.
#[cfg(feature = "benchmark-internals")]
fn native_operator_timers(criterion: &mut Criterion) {
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for (name, keys, is_by_clock) in [
        ("native_operator_one_timer", 1, false),
        ("native_operator_64_timers", 64, false),
        // The timers are set to 1970, so they are always due.
        ("native_operator_one_processing_timer", 1, true),
        ("native_operator_64_processing_timers", 64, true),
    ] {
        let mut descriptor = running_total_descriptor(input_schema());
        if is_by_clock {
            descriptor.processing_time_timer_names = vec![Ticks::TIMER.into()];
            descriptor.limits.max_timer_callbacks_per_step = keys;
        } else {
            descriptor.timer_names = vec![Ticks::TIMER.into()];
        }
        let mut fixture = runtime
            .block_on(NativeProcessBenchmark::new(
                descriptor,
                Arc::new(Ticks),
                NativeProcessBenchmarkMode::Local,
            ))
            .unwrap();
        let rows = input_rows(&input_schema(), keys, keys);
        runtime.block_on(fixture.step(&rows)).unwrap();
        // The rows are of the first second. No timer by the clock fires before the first watermark.
        let mut watermark_ms = 1_000;
        runtime.block_on(fixture.advance(watermark_ms)).unwrap();
        criterion.bench_function(name, |bench| {
            bench.iter(|| {
                watermark_ms += Ticks::INTERVAL_US / 1_000;
                let output = runtime.block_on(fixture.advance(watermark_ms)).unwrap();
                assert_eq!(
                    output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    keys
                );
                black_box(output)
            });
        });
    }
}

/// Each iteration fires the due timer of every key before the key's row.
#[cfg(feature = "benchmark-internals")]
fn native_operator_timers_before_rows(criterion: &mut Criterion) {
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut descriptor = running_total_descriptor(input_schema());
    descriptor.processing_time_timer_names = vec![Ticks::TIMER.into()];
    descriptor.limits.max_timer_callbacks_per_step = 1;
    let fixture = NativeProcessBenchmark::new(
        descriptor,
        Arc::new(Ticks),
        NativeProcessBenchmarkMode::Local,
    );
    let mut fixture = runtime.block_on(fixture).unwrap();
    let rows = input_rows(&input_schema(), 64, 64);
    runtime.block_on(fixture.step(&rows)).unwrap();
    runtime.block_on(fixture.advance(0)).unwrap();
    criterion.bench_function("native_operator_64_rows_after_due_timers", |bench| {
        bench.iter(|| {
            let output = runtime.block_on(fixture.step(black_box(&rows))).unwrap();
            // One timer more fires after the rows.
            assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 65);
            black_box(output)
        });
    });
}

/// One row for each of `keys`, all at one event time.
#[cfg(feature = "benchmark-internals")]
fn rows_of_keys(keys: std::ops::Range<usize>, at_ms: i64) -> RecordBatch {
    let row_count = keys.len();
    let accounts = keys.map(|key| format!("account-{key}"));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(accounts)),
        Arc::new(Int64Array::from(vec![1; row_count])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            at_ms * 1_000;
            row_count
        ])),
    ];
    RecordBatch::try_new(input_schema(), columns).unwrap()
}

#[cfg(feature = "benchmark-internals")]
fn native_operator_expiry(criterion: &mut Criterion) {
    use criterion::BatchSize::PerIteration;
    use laminar_db::process_function::benchmark::{
        NativeProcessBenchmark, NativeProcessBenchmarkMode,
    };
    const TTL_MS: i64 = 10;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let start = || {
        let descriptor = ProcessFunctionDescriptor {
            state_ttl: Some(std::time::Duration::from_millis(TTL_MS.unsigned_abs())),
            ..running_total_descriptor(input_schema())
        };
        let handler = Arc::new(RunningTotal::new());
        let mode = NativeProcessBenchmarkMode::Local;
        runtime
            .block_on(NativeProcessBenchmark::new(descriptor, handler, mode))
            .unwrap()
    };

    let mut fixture = start();
    let mut steps = 0..;
    criterion.bench_function("native_operator_64_keys_expire_as_64_arrive", |bench| {
        bench.iter_batched(
            || {
                let step = steps.next().unwrap();
                let at_ms = i64::try_from(step).unwrap();
                (at_ms, rows_of_keys(step * 64..(step + 1) * 64, at_ms))
            },
            |(at_ms, rows)| {
                runtime.block_on(async {
                    let output = fixture.step(&rows).await.unwrap();
                    fixture.advance(at_ms).await.unwrap();
                    black_box(output)
                })
            },
            PerIteration,
        );
    });

    // Removes keys until the function is half full. Each later step takes a share of the rest.
    let keys = ProcessFunctionLimits::default().max_keys;
    let rows = input_rows(&input_schema(), keys, keys);
    criterion.bench_function("native_operator_100k_keys_expire", |bench| {
        bench.iter_batched(
            || {
                let mut fixture = start();
                for first in (0..keys).step_by(4_000) {
                    let rows = rows.slice(first, 4_000);
                    runtime.block_on(fixture.step(&rows)).unwrap();
                }
                fixture
            },
            |mut fixture| {
                // The rows are of the first second.
                black_box(runtime.block_on(fixture.advance(1_000 + TTL_MS)).unwrap());
                fixture
            },
            PerIteration,
        );
    });
}

fn native_handler_only(criterion: &mut Criterion) {
    let schema = input_schema();
    let handler = RunningTotal::new();
    for (name, row_count) in [
        ("native_handler_one_row", 1),
        ("native_handler_64_rows", 64),
    ] {
        let state = RecordBatch::try_new(
            state_schema(),
            vec![Arc::new(Int64Array::from(vec![0; row_count]))],
        )
        .unwrap();
        let call = ProcessCall::Rows(KeyedRows {
            rows: input_rows(&schema, row_count, row_count),
            key_indices: (0..).take(row_count).collect(),
            state,
            processing_time_us: None,
        });
        criterion.bench_function(name, |bench| {
            bench.iter(|| black_box(handler.invoke(black_box(&call)).unwrap()))
        });
    }
}

#[cfg(not(feature = "process-remote"))]
fn python_end_to_end(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_routing(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_keys_ahead(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_timers(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_timers_before_rows(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_expiry(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_checkpoint(_: &mut Criterion) {}

criterion_group!(
    benches,
    native_one_row_end_to_end,
    native_batch_end_to_end,
    native_handler_only,
    native_operator_routing,
    native_operator_keys_ahead,
    native_operator_timers,
    native_operator_timers_before_rows,
    native_operator_expiry,
    native_operator_checkpoint,
    python_end_to_end,
    native_idle_named_outputs,
);
criterion_main!(benches);
