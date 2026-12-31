use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    new_null_array, ArrayRef, AsArray, BinaryArray, BooleanArray, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use prost::Message;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::Code;

use super::codec::{decode_batch, encode_batch, encode_call, encode_changes};
use super::wire::{self, process_worker_client::ProcessWorkerClient};
use super::{manifest_sha256, max_message_bytes, RemoteProcessClient, RustReferenceWorker};
use crate::error::DbError;
use crate::process_function::each_activation::{Activation, EachActivation, Proposal};
use crate::process_function::{
    ActivationRows, DueTimers, KeyedRows, LateRowPolicy, NamedOutput, NativeProcessFunction,
    ProcessCall, ProcessChanges, ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime,
    RecordErrorPolicy, TimerChange, TimerOperation,
};

mod python;

const TIME_US: i64 = 1_000_000;
const TIMEOUT: Duration = Duration::from_secs(5);

fn time_field(name: &str, is_nullable: bool) -> Field {
    let time = DataType::Timestamp(TimeUnit::Microsecond, None);
    Field::new(name, time, is_nullable)
}

/// The schema of rows with a key, a number and a time.
fn numbered(number: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new(number, DataType::Int64, false),
        time_field("ts", false),
    ]))
}

fn descriptor() -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::RemoteRust,
        function_id: "remote_reference".into(),
        pipeline_state_id: "remote_test_pipeline".into(),
        implementation_digest: "b".repeat(64),
        input_schema: numbered("amount"),
        output_schema: numbered("total"),
        key_columns: vec!["key".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )])),
        added_state_columns: Vec::new(),
        timer_names: vec!["flush".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Skip,
        late_row_policy: LateRowPolicy::Drop,
        named_outputs: vec![NamedOutput {
            name: "unchanged".into(),
            schema: numbered("total"),
            event_time_column: "ts".into(),
        }],
    }
}

fn totals(totals: &[Option<i64>]) -> RecordBatch {
    let totals = Arc::new(Int64Array::from(totals.to_vec())) as ArrayRef;
    RecordBatch::try_new(descriptor().state_schema, vec![totals]).unwrap()
}

/// Rows of `(key, amount)`, with the total of each key.
fn rows_call(rows: &[(&str, i64)], keys: &[(&str, Option<i64>)]) -> ProcessCall {
    let key_of = |row: &(&str, i64)| keys.iter().position(|key| key.0 == row.0).unwrap();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(rows.iter().map(|row| Some(row.0)).collect::<StringArray>()),
        Arc::new(rows.iter().map(|row| row.1).collect::<Int64Array>()),
        Arc::new(TimestampMicrosecondArray::from_value(TIME_US, rows.len())),
    ];
    ProcessCall::Rows(KeyedRows {
        rows: RecordBatch::try_new(numbered("amount"), columns).unwrap(),
        key_indices: rows
            .iter()
            .map(|row| u32::try_from(key_of(row)).unwrap())
            .collect(),
        state: totals(&keys.iter().map(|key| key.1).collect::<Vec<_>>()),
        processing_time_us: None,
    })
}

fn one_row_call(key: &str) -> ProcessCall {
    rows_call(&[(key, 1)], &[(key, None)])
}

/// The handler that `conformance_handlers.accumulate` implements in Python.
struct Accumulate;

impl EachActivation for Accumulate {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let Some(amount) = activation.amount else {
            return Ok(Proposal {
                state: Some(None),
                timers: vec![("flush", TimerOperation::Cancel)],
                ..Proposal::default()
            });
        };
        if amount < 0 {
            return Ok(Proposal {
                error: Some("negative amount"),
                ..Proposal::default()
            });
        }
        let total = activation.state.unwrap_or(0) + amount;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![activation.key.as_str()])),
            Arc::new(Int64Array::from(vec![total])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                activation.event_time_us,
            ])),
        ];
        let row = RecordBatch::try_new(numbered("total"), columns).unwrap();
        let at_us = activation.event_time_us + 100;
        let (output, named_output) = if amount == 0 {
            (Vec::new(), vec![("unchanged", row)])
        } else {
            (vec![row; 2], Vec::new())
        };
        Ok(Proposal {
            output,
            named_output,
            state: Some(Some(total)),
            timers: vec![("flush", TimerOperation::Set { at_us })],
            ..Proposal::default()
        })
    }
}

/// The activation and the number of each row.
fn numbers(rows: Option<&ActivationRows>, column: usize) -> Vec<(usize, Option<i64>)> {
    let Some(rows) = rows else {
        return Vec::new();
    };
    let numbers = rows.rows.column(column).as_primitive::<Int64Type>();
    (0..rows.rows.num_rows())
        .map(|row| rows.activation_of(row))
        .zip(numbers)
        .collect()
}

/// What every worker that runs [`Accumulate`] has to answer.
async fn assert_accumulates(client: &RemoteProcessClient) {
    let rows = [("alpha", 3), ("beta", 0), ("beta", -1), ("alpha", 4)];
    let call = rows_call(&rows, &[("alpha", None), ("beta", Some(10))]);
    let changes = client.invoke(&call).await.unwrap();
    let output = [(0, 3), (0, 3), (3, 7), (3, 7)].map(|(row, total)| (row, Some(total)));
    assert_eq!(numbers(changes.output.as_ref(), 1), output);
    let [unchanged] = &changes.named_outputs[..] else {
        panic!("one named output: {:?}", changes.named_outputs);
    };
    assert_eq!(unchanged.name, "unchanged");
    assert_eq!(numbers(Some(&unchanged.rows), 1), [(1, Some(10))]);
    let state = [(0, 3), (1, 10), (3, 7)].map(|(row, total)| (row, Some(total)));
    assert_eq!(numbers(changes.state.as_ref(), 0), state);
    let set = |activation| TimerChange {
        activation,
        name: "flush".into(),
        operation: TimerOperation::Set {
            at_us: TIME_US + 100,
        },
    };
    assert_eq!(changes.timers, [set(0), set(1), set(3)]);
    let errors = changes.errors.iter();
    let errors = errors.map(|error| (error.activation, error.message.as_str()));
    assert_eq!(errors.collect::<Vec<_>>(), [(2, "negative amount")]);

    let call = two_timers_call(None, None);
    let changes = client.invoke(&call).await.unwrap();
    assert!(numbers(changes.output.as_ref(), 1).is_empty());
    assert_eq!(numbers(changes.state.as_ref(), 0), [(0, None), (1, None)]);
    let cancel = |activation| TimerChange {
        activation,
        name: "flush".into(),
        operation: TimerOperation::Cancel,
    };
    assert_eq!(changes.timers, [cancel(0), cancel(1)]);
}

fn two_timers_call(processing_time_us: Option<i64>, watermark_us: Option<i64>) -> ProcessCall {
    ProcessCall::Timers(DueTimers {
        keys: StringArray::from(vec!["alpha", "beta"]),
        names: StringArray::from(vec!["flush", "flush"]),
        times: TimestampMicrosecondArray::from_value(TIME_US + 100, 2),
        state: totals(&[Some(7), None]),
        processing_time_us,
        watermark_us,
    })
}

/// The handler that `conformance_handlers.tell_times` implements in Python.
struct TellTimes;

impl NativeProcessFunction for TellTimes {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        let (keys, now_us, event_times): (ArrayRef, _, ArrayRef) = match call {
            ProcessCall::Rows(call) => (
                Arc::clone(&call.rows["key"]),
                call.processing_time_us,
                Arc::clone(&call.rows["ts"]),
            ),
            ProcessCall::Timers(call) => (
                Arc::new(call.keys.clone()),
                call.processing_time_us,
                Arc::new(call.event_times()),
            ),
        };
        let now = Int64Array::from(vec![now_us; keys.len()]);
        let rows = RecordBatch::try_new(numbered("total"), vec![keys, Arc::new(now), event_times]);
        Ok(ProcessChanges {
            output: Some(ActivationRows::one_each(rows.unwrap())),
            ..ProcessChanges::default()
        })
    }
}

/// Every worker that runs [`TellTimes`] gets the wall clock, and the watermark of a timer that fires
/// by it.
async fn assert_tells_times(client: &RemoteProcessClient) {
    const NOW_US: i64 = 1_800_000_000_000_001;
    let ProcessCall::Rows(mut rows) = one_row_call("alpha") else {
        unreachable!("the fixture makes rows");
    };
    rows.processing_time_us = Some(NOW_US);
    for (call, event_times) in [
        (ProcessCall::Rows(rows), vec![TIME_US]),
        (two_timers_call(Some(NOW_US), None), vec![TIME_US + 100; 2]),
        // An epoch watermark is one too.
        (two_timers_call(Some(NOW_US), Some(0)), vec![0; 2]),
    ] {
        let output = client.invoke(&call).await.unwrap().output.unwrap().rows;
        let now = output["total"].as_primitive::<Int64Type>().values();
        assert_eq!(*now, vec![NOW_US; event_times.len()]);
        let at = output["ts"].as_primitive::<TimestampMicrosecondType>();
        assert_eq!(*at.values(), event_times);
    }
}

/// Every worker refuses another manifest and calls that do not hold what the manifest says.
async fn assert_refuses_invalid_calls(endpoint: &str, descriptor: &ProcessFunctionDescriptor) {
    let mut other = descriptor.clone();
    other.implementation_digest = "c".repeat(64);
    let client = RemoteProcessClient::connect(endpoint, other.clone(), 1, TIMEOUT).await;
    let error = client.err().unwrap();
    assert!(error.to_string().contains("different manifests"), "{error}");

    let mut worker = ProcessWorkerClient::connect(endpoint.to_string())
        .await
        .unwrap();
    let digest = manifest_sha256(descriptor).unwrap();
    let valid = encode_call(&one_row_call("alpha"), digest).unwrap();
    let mut truncated = valid.clone();
    truncated.state_ipc.truncate(valid.state_ipc.len() / 2);
    let another_schema = wire::Call {
        state_ipc: encode_batch(&RecordBatch::new_empty(numbered("total"))).unwrap(),
        ..valid.clone()
    };
    let empty = wire::Call {
        activations: None,
        ..valid.clone()
    };
    let another_manifest = wire::Call {
        manifest_sha256: manifest_sha256(&other).unwrap().to_vec(),
        ..valid.clone()
    };
    for (name, call, refusal) in [
        ("truncated", truncated, Code::InvalidArgument),
        ("another schema", another_schema, Code::InvalidArgument),
        ("no activations", empty, Code::InvalidArgument),
        (
            "another manifest",
            another_manifest,
            Code::FailedPrecondition,
        ),
    ] {
        let mut request = tonic::Request::new(call);
        request.set_timeout(TIMEOUT);
        let reply = worker.invoke(request).await;
        let is_refused = reply.is_err_and(|status| status.code() == refusal);
        assert!(is_refused, "{name}");
    }
    assert!(worker.invoke(valid).await.is_ok());
}

/// A reference worker in this process.
struct RustWorker {
    endpoint: String,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<Result<(), DbError>>,
}

impl RustWorker {
    async fn start(handler: Arc<dyn NativeProcessFunction>, max_in_flight: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::serve(listener, handler, max_in_flight)
    }

    fn serve(
        listener: TcpListener,
        handler: Arc<dyn NativeProcessFunction>,
        max_in_flight: usize,
    ) -> Self {
        Self::serve_manifest(descriptor(), listener, handler, max_in_flight)
    }

    fn serve_manifest(
        descriptor: ProcessFunctionDescriptor,
        listener: TcpListener,
        handler: Arc<dyn NativeProcessFunction>,
        max_in_flight: usize,
    ) -> Self {
        let worker = RustReferenceWorker::new(descriptor, handler, max_in_flight).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(worker.serve_loopback(listener, shutdown.clone()));
        Self {
            endpoint,
            shutdown,
            server,
        }
    }

    async fn connect(&self) -> RemoteProcessClient {
        RemoteProcessClient::connect(&self.endpoint, descriptor(), 1, TIMEOUT)
            .await
            .unwrap()
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.server.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_reference_worker_exchanges_state_outputs_and_timers() {
    let worker = RustWorker::start(Arc::new(Accumulate), 2).await;
    assert_accumulates(&worker.connect().await).await;
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_reference_worker_gets_the_times_of_a_call() {
    let worker = RustWorker::start(Arc::new(TellTimes), 2).await;
    assert_tells_times(&worker.connect().await).await;
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rust_reference_worker_refuses_invalid_calls() {
    let worker = RustWorker::start(Arc::new(Accumulate), 2).await;
    assert_refuses_invalid_calls(&worker.endpoint, &descriptor()).await;
    worker.stop().await;
}

/// Every type that a manifest can name, with a row of values and a row of nulls.
fn every_type() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        time_field("ts", false),
        Field::new("bool", DataType::Boolean, true),
        Field::new("i8", DataType::Int8, true),
        Field::new("i16", DataType::Int16, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("decimal", DataType::Decimal128(20, 4), true),
        time_field("other_ts", true),
    ]));
    let decimals = Decimal128Array::from(vec![Some(123_456), None])
        .with_precision_and_scale(20, 4)
        .unwrap();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["alpha", "beta"])),
        Arc::new(TimestampMicrosecondArray::from_value(TIME_US, 2)),
        Arc::new(BooleanArray::from(vec![Some(true), None])),
        Arc::new(Int8Array::from(vec![Some(-8), None])),
        Arc::new(Int16Array::from(vec![Some(-16), None])),
        Arc::new(Int32Array::from(vec![Some(-32), None])),
        Arc::new(Int64Array::from(vec![Some(-64), None])),
        Arc::new(Float32Array::from(vec![Some(f32::NAN), None])),
        Arc::new(Float64Array::from(vec![Some(f64::INFINITY), None])),
        Arc::new(StringArray::from(vec![Some("é"), None])),
        Arc::new(BinaryArray::from(vec![Some(&b"\0\xff"[..]), None])),
        Arc::new(decimals),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None])),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

#[test]
fn arrow_ipc_round_trips_every_type_and_rejects_truncation() {
    let batch = every_type();
    let ipc = encode_batch(&batch).unwrap();
    assert_eq!(decode_batch(&ipc).unwrap(), batch);
    for length in 0..ipc.len() {
        assert!(decode_batch(&ipc[..length]).is_err(), "{length} bytes");
    }
}

#[test]
fn a_message_holds_everything_that_the_limits_allow() {
    let mut descriptor = descriptor();
    descriptor.limits = ProcessFunctionLimits {
        max_input_bytes: 1_000,
        max_output_bytes: 2_000,
        max_state_bytes: 30_000,
        max_batch_rows: 4,
        max_output_rows: 8,
        ..ProcessFunctionLimits::default()
    };
    let with_named_output = max_message_bytes(&descriptor);
    descriptor.named_outputs.clear();
    // Nine bytes for the null of an integer in each of the four rows, and five for the activation of
    // each of the eight output rows.
    assert_eq!(max_message_bytes(&descriptor), 1_084_672 + 36 + 40);
    assert_eq!(with_named_output, 1_084_672 + 36 + 40 + 512 * 1_024);
    descriptor.limits.max_state_bytes = usize::MAX;
    assert_eq!(max_message_bytes(&descriptor), i32::MAX as usize);
}

#[test]
fn a_message_holds_the_null_state_of_new_keys() {
    let price = |index| Field::new(format!("price_{index}"), DataType::Decimal128(38, 9), true);
    let mut descriptor = descriptor();
    descriptor.state_schema = Arc::new(Schema::new((0..256).map(price).collect::<Vec<_>>()));
    descriptor.limits = ProcessFunctionLimits {
        max_input_bytes: 64 * 1_024,
        max_output_bytes: 64 * 1_024,
        max_state_bytes: 64 * 1_024,
        max_batch_rows: 1_024,
        ..ProcessFunctionLimits::default()
    };
    let ProcessCall::Rows(mut call) = rows_call(&[("alpha", 1); 1_024], &[("alpha", None)]) else {
        unreachable!("the fixture makes rows");
    };
    let columns = descriptor.state_schema.fields().iter();
    let nulls = columns.map(|column| new_null_array(column.data_type(), 1_024));
    call.state =
        RecordBatch::try_new(Arc::clone(&descriptor.state_schema), nulls.collect()).unwrap();
    call.key_indices = (0..1_024).collect();
    let message = encode_call(&ProcessCall::Rows(call), [0; 32]).unwrap();
    assert!(message.encoded_len() <= max_message_bytes(&descriptor));
}

#[test]
fn a_message_holds_the_activation_of_every_output_row() {
    let mut descriptor = descriptor();
    descriptor.limits = ProcessFunctionLimits {
        max_input_bytes: 1_024,
        max_output_bytes: 16_000_256,
        max_state_bytes: 1_024,
        max_batch_rows: 1,
        max_output_rows: 2_000_000,
        ..ProcessFunctionLimits::default()
    };
    let times = TimestampMicrosecondArray::from(vec![TIME_US; 2_000_000]);
    let schema = Arc::new(Schema::new(vec![time_field("ts", false)]));
    let changes = ProcessChanges {
        output: Some(ActivationRows {
            rows: RecordBatch::try_new(schema, vec![Arc::new(times)]).unwrap(),
            activations: Some(vec![0; 2_000_000]),
        }),
        ..ProcessChanges::default()
    };
    let message = encode_changes(changes).unwrap();
    assert!(message.encoded_len() <= max_message_bytes(&descriptor));
}

#[tokio::test]
async fn a_client_connects_only_on_its_own_machine() {
    for endpoint in [
        "http://192.0.2.1:5000",
        "http://localhost:5000",
        "http://127.0.0.1:5000/path",
        "https://127.0.0.1:5000",
        "unix:worker.sock",
        "unix://run/worker.sock",
        "/run/worker.sock",
    ] {
        let client = RemoteProcessClient::connect(endpoint, descriptor(), 1, TIMEOUT).await;
        let error = client.err().unwrap();
        assert!(
            matches!(error, DbError::Unsupported(_)),
            "{endpoint}: {error}"
        );
    }
}

struct BlockingOnceHandler {
    started: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    calls: AtomicUsize,
}

impl NativeProcessFunction for BlockingOnceHandler {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            if let Some(started) = self.started.lock().unwrap().take() {
                let _ = started.send(());
            }
            self.release.lock().unwrap().recv().unwrap();
        }
        Accumulate.invoke(call)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_waits_for_the_handler_of_a_cancelled_call() {
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let handler = Arc::new(BlockingOnceHandler {
        started: std::sync::Mutex::new(Some(started_tx)),
        release: std::sync::Mutex::new(release_rx),
        calls: AtomicUsize::new(0),
    });
    let worker = RustWorker::start(handler.clone(), 1).await;
    let client = Arc::new(worker.connect().await);
    let first = tokio::spawn({
        let client = Arc::clone(&client);
        async move { client.invoke(&one_row_call("alpha")).await }
    });
    started_rx.await.unwrap();
    first.abort();
    let _ = first.await;

    let next = one_row_call("beta");
    let mut second = std::pin::pin!(client.invoke(&next));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut second)
            .await
            .is_err(),
        "the next call must wait"
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    release_tx.send(()).unwrap();
    assert_eq!(second.await.unwrap().timers.len(), 1);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_a_lost_worker_did_not_answer_is_sent_to_the_next_one() {
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let handler = Arc::new(BlockingOnceHandler {
        started: std::sync::Mutex::new(Some(started_tx)),
        release: std::sync::Mutex::new(release_rx),
        calls: AtomicUsize::new(0),
    });
    // Shutting its runtime down breaks the worker's connections, as the end of its process does.
    let process = tokio::runtime::Runtime::new().unwrap();
    let start = RustWorker::start(handler.clone(), 1);
    let lost = process.spawn(start).await.unwrap();
    let client = lost.connect().await;
    let address = lost.endpoint.strip_prefix("http://").unwrap();

    let call = one_row_call("alpha");
    let (answer, next) = tokio::join!(client.invoke(&call), async {
        started_rx.await.unwrap();
        process.shutdown_background();
        let listener = loop {
            match TcpListener::bind(address).await {
                Ok(listener) => break listener,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        RustWorker::serve(listener, handler.clone(), 1)
    });
    assert_eq!(answer.unwrap().timers.len(), 1);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    release_tx.send(()).unwrap();
    next.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_got_a_call_just_before_its_deadline_is_not_unresponsive() {
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let handler = Arc::new(BlockingOnceHandler {
        started: std::sync::Mutex::new(None),
        release: std::sync::Mutex::new(release_rx),
        calls: AtomicUsize::new(0),
    });
    let worker = RustWorker::start(handler, 1).await;
    let timeout = Duration::from_secs(2);
    let (client, connection) = RemoteProcessClient::disconnected(descriptor(), 1, timeout).unwrap();
    let restarted = client.connect_worker(&worker.endpoint).await.unwrap();
    let unresponsive = restarted.unresponsive.clone();
    let call = one_row_call("alpha");

    let (late, _) = tokio::join!(client.invoke(&call), async {
        tokio::time::sleep(timeout * 3 / 4).await;
        connection.send_replace(Some(restarted))
    });
    assert!(late.is_err());
    assert!(!unresponsive.is_cancelled());

    assert!(client.invoke(&call).await.is_err());
    assert!(unresponsive.is_cancelled());
    release_tx.send(()).unwrap();
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outage_lasts_until_a_worker_with_the_same_manifest_can_be_reached() {
    const LIMIT: Duration = Duration::from_millis(600);
    let worker = RustWorker::start(Arc::new(Accumulate), 1).await;
    let address = worker.endpoint.strip_prefix("http://").unwrap().to_owned();
    let timeout = Duration::from_millis(200);
    let client = RemoteProcessClient::connect(&worker.endpoint, descriptor(), 1, timeout);
    let client = client.await.unwrap();
    let is_reported = |wait| {
        let outage = tokio::time::timeout(wait, client.wait_for_outage(LIMIT));
        async { outage.await.is_ok() }
    };

    worker.stop().await;
    let stuck = TcpListener::bind(&address).await.unwrap();
    assert!(!is_reported(2 * LIMIT).await, "a stuck worker is there");

    drop(stuck);
    let (is_outage, worker) = tokio::join!(is_reported(2 * LIMIT), async {
        tokio::time::sleep(LIMIT / 2).await;
        let listener = TcpListener::bind(&address).await.unwrap();
        RustWorker::serve(listener, Arc::new(Accumulate), 1)
    });
    assert!(!is_outage, "the worker came back in time");

    worker.stop().await;
    assert!(is_reported(TIMEOUT).await, "nothing listens");

    let mut other = descriptor();
    other.implementation_digest = "c".repeat(64);
    let listener = TcpListener::bind(&address).await.unwrap();
    let other = RustWorker::serve_manifest(other, listener, Arc::new(Accumulate), 1);
    assert!(
        is_reported(TIMEOUT).await,
        "the worker has another manifest"
    );
    other.stop().await;
}

proptest::proptest! {
    #[test]
    fn malformed_ipc_is_rejected_without_panic(bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..256)) {
        let _ = decode_batch(&bytes);
    }
}
