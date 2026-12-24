use std::hint::black_box;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use criterion::{criterion_group, criterion_main, Criterion};
use laminar_db::process_function::{
    NativeProcessFunction, ProcessActivation, ProcessActivationResult, ProcessCallback,
    ProcessFunctionDescriptor, ProcessFunctionLimits, RecordErrorPolicy, ValueMutation, ValueState,
};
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
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        activations
            .iter()
            .map(|activation| {
                let ProcessCallback::Input(batch) = &activation.callback else {
                    return Err(DbError::InvalidOperation(
                        "unexpected timer callback".into(),
                    ));
                };
                let amount = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DbError::InvalidOperation("invalid amount array".into()))?
                    .value(0);
                let previous = match activation.state {
                    ValueState::Absent | ValueState::Null => 0,
                    ValueState::Value(value) => value,
                };
                let total = previous
                    .checked_add(amount)
                    .ok_or_else(|| DbError::InvalidOperation("running total overflow".into()))?;
                let output = RecordBatch::try_new(
                    Arc::clone(&self.output_schema),
                    vec![
                        Arc::new(StringArray::from(vec![activation.key_text.as_str()])),
                        Arc::new(Int64Array::from(vec![total])),
                        Arc::new(TimestampMicrosecondArray::from(vec![
                            activation.event_time_us,
                        ])),
                    ],
                )
                .map_err(|error| DbError::InvalidOperation(error.to_string()))?;
                Ok(ProcessActivationResult {
                    activation_id: activation.id,
                    output: vec![output],
                    value: ValueMutation::Set(total),
                    timers: Vec::new(),
                    error: None,
                })
            })
            .collect()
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
        value_state_name: "total".into(),
        timer_names: Vec::new(),
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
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
            running_total_descriptor(source.schema().clone()),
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
    native_end_to_end(criterion, "native_process_one_row_end_to_end", 1, 1);
}

fn native_batch_end_to_end(criterion: &mut Criterion) {
    native_end_to_end(criterion, "native_process_64_distinct_keys", 64, 64);
    native_end_to_end(criterion, "native_process_64_same_key", 64, 1);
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
    ] {
        let (db, worker) = runtime.block_on(async {
            let worker = LocalPythonWorker::start(LocalPythonWorkerConfig {
                python: python.clone().into(),
                manifest: example.join("manifest.json"),
                handler_file: example.join("handler.py"),
                function: "handle".into(),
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

fn native_handler_only(criterion: &mut Criterion) {
    let schema = input_schema();
    let handler = RunningTotal::new();
    for (name, row_count) in [
        ("native_handler_one_row", 1),
        ("native_handler_64_rows", 64),
    ] {
        let batch = input_rows(&schema, row_count, row_count);
        let activations = (0..row_count)
            .map(|row| ProcessActivation {
                id: row as u64,
                key: Arc::from(vec![row as u8]),
                key_text: format!("account-{row}"),
                event_time_us: 1_000_000,
                callback: ProcessCallback::Input(batch.slice(row, 1)),
                state: ValueState::Value(0),
            })
            .collect::<Vec<_>>();
        criterion.bench_function(name, |bench| {
            bench.iter(|| black_box(handler.invoke(black_box(&activations)).unwrap()))
        });
    }
}

#[cfg(not(feature = "process-remote"))]
fn python_end_to_end(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_routing(_: &mut Criterion) {}

#[cfg(not(feature = "benchmark-internals"))]
fn native_operator_checkpoint(_: &mut Criterion) {}

criterion_group!(
    benches,
    native_one_row_end_to_end,
    native_batch_end_to_end,
    native_handler_only,
    native_operator_routing,
    native_operator_checkpoint,
    python_end_to_end
);
criterion_main!(benches);
