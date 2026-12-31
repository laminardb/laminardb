use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{RecordBatch, UInt32Array};
use arrow::compute::take_record_batch;
use sha2::{Digest, Sha256};
use tokio::io::AsyncBufReadExt;
use tokio::process::Command;

use super::{
    assert_accumulates, assert_refuses_invalid_calls, assert_tells_times, descriptor, every_type,
    one_row_call, TIMEOUT,
};
use crate::error::DbError;
use crate::process_function::remote::{read_manifest, RemoteProcessClient};
use crate::process_function::{
    KeyedRows, LateRowPolicy, ProcessCall, ProcessFunctionDescriptor, ProcessRuntime,
    RecordErrorPolicy, DEAD_LETTER_OUTPUT,
};

struct PythonWorker {
    _directory: tempfile::TempDir,
    child: tokio::process::Child,
    endpoint: String,
}

impl PythonWorker {
    async fn start(
        python: &str,
        descriptor: &ProcessFunctionDescriptor,
        max_in_flight: usize,
        marker: Option<&Path>,
    ) -> Self {
        Self::start_at("127.0.0.1:0", python, descriptor, max_in_flight, marker).await
    }

    async fn start_at(
        bind: &str,
        python: &str,
        descriptor: &ProcessFunctionDescriptor,
        max_in_flight: usize,
        marker: Option<&Path>,
    ) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let manifest = directory.path().join("manifest.json");
        std::fs::write(&manifest, descriptor.to_manifest_json().unwrap()).unwrap();
        let mut command = python_command(python, "laminardb_process.worker");
        command
            .arg("--manifest")
            .arg(&manifest)
            .arg("--handler-file")
            .arg(package().join("tests/conformance_handlers.py"))
            .args(["--bind", bind, "--max-in-flight"])
            .arg(max_in_flight.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        if let Some(marker) = marker {
            command.env("LAMINAR_PROCESS_TEST_BLOCK_MARKER", marker);
        }
        let mut child = command.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let line = tokio::time::timeout(
            Duration::from_secs(15),
            tokio::io::BufReader::new(stdout).lines().next_line(),
        )
        .await
        .unwrap()
        .unwrap()
        .expect("Python worker exited before readiness");
        let port = line.strip_prefix("READY ").unwrap().parse::<u16>().unwrap();
        Self {
            _directory: directory,
            child,
            endpoint: format!("http://127.0.0.1:{port}"),
        }
    }

    async fn connect(&self, descriptor: &ProcessFunctionDescriptor) -> RemoteProcessClient {
        RemoteProcessClient::connect(&self.endpoint, descriptor.clone(), 1, TIMEOUT)
            .await
            .unwrap()
    }

    /// Kill the worker, which leaves its socket behind.
    async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

fn package() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../python/laminardb_process")
        .canonicalize()
        .unwrap()
}

/// Run a module of the package in this repository.
fn python_command(python: &str, module: &str) -> Command {
    let mut paths = vec![package()];
    if let Some(dependencies) = std::env::var_os("LAMINAR_PROCESS_PYTHON_DEPS") {
        paths.push(PathBuf::from(dependencies));
    }
    if let Some(existing) = std::env::var_os("PYTHONPATH") {
        paths.extend(std::env::split_paths(&existing));
    }
    let mut command = Command::new(python);
    command
        .args(["-m", module])
        .env("PYTHONPATH", std::env::join_paths(paths).unwrap());
    command
}

fn python_descriptor(handler_function: &str) -> ProcessFunctionDescriptor {
    let mut descriptor = descriptor();
    descriptor.runtime = ProcessRuntime::RemotePython {
        handler_function: handler_function.into(),
    };
    descriptor.implementation_digest = format!(
        "{:x}",
        Sha256::digest(include_bytes!(
            "../../../../../../python/laminardb_process/tests/conformance_handlers.py"
        ))
    );
    descriptor
}

#[test]
fn manifests_built_in_python_are_canonical_and_bind_their_handler() {
    let examples = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    for (example, class) in [
        ("process_python", "RunningTotal"),
        ("process_account", "AccountActivity"),
    ] {
        let descriptor =
            read_manifest(&examples.join(example).join("handler.manifest.json")).unwrap();
        assert_eq!(
            descriptor.runtime,
            ProcessRuntime::RemotePython {
                handler_function: class.into()
            }
        );
        let handler = std::fs::read(examples.join(example).join("handler.py")).unwrap();
        assert_eq!(
            descriptor.implementation_digest,
            format!("{:x}", Sha256::digest(handler))
        );
    }
}

/// The class in `conformance_handlers.py` declares what the package takes for its dead letters as a
/// named output.
#[tokio::test]
async fn a_manifest_built_in_python_has_the_outputs_that_the_engine_publishes() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let directory = tempfile::tempdir().unwrap();
    let manifest = directory.path().join("handler.manifest.json");
    let mut build = python_command(&python, "laminardb_process");
    build
        .arg("build")
        .arg(package().join("tests/conformance_handlers.py"))
        .arg("--output")
        .arg(&manifest);
    assert!(build.status().await.unwrap().success());
    let descriptor = read_manifest(&manifest).unwrap();
    assert_eq!(descriptor.added_state_columns, ["largest"]);
    assert_eq!(descriptor.record_error_policy, RecordErrorPolicy::Skip);
    assert_eq!(descriptor.late_row_policy, LateRowPolicy::DeadLetter);
    assert_eq!(descriptor.timer_names, ["close"]);
    assert_eq!(descriptor.processing_time_timer_names, ["retry"]);
    assert_eq!(descriptor.state_ttl, Some(Duration::from_secs(300)));
    assert_eq!(descriptor.named_outputs[0].name, "letters");
    let outputs = descriptor.side_outputs("activity").collect::<Vec<_>>();
    let [letters, dead_letters] = &outputs[..] else {
        panic!("a named output and the dead letters");
    };
    assert_eq!(dead_letters.name, format!("activity_{DEAD_LETTER_OUTPUT}"));
    assert_eq!(letters.schema, dead_letters.schema);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_worker_exchanges_state_outputs_and_timers() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("accumulate");
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    assert_accumulates(&worker.connect(&descriptor).await).await;
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_worker_gets_the_times_of_a_call() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("tell_times");
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    assert_tells_times(&worker.connect(&descriptor).await).await;
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_worker_refuses_invalid_calls() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("accumulate");
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    assert_refuses_invalid_calls(&worker.endpoint, &descriptor).await;
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_worker_returns_every_type_and_null_unchanged() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let rows = every_type();
    let nullable = (2..rows.num_columns()).collect::<Vec<_>>();
    let state = rows.project(&nullable).unwrap();
    let mut descriptor = python_descriptor("echo");
    descriptor.input_schema = rows.schema();
    descriptor.output_schema = rows.schema();
    descriptor.state_schema = state.schema();
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    let key_indices = vec![1, 0];
    let state_of_rows = take_record_batch(&state, &UInt32Array::from(key_indices.clone())).unwrap();
    let call = ProcessCall::Rows(KeyedRows {
        rows: rows.clone(),
        key_indices,
        state,
        processing_time_us: None,
    });
    let changes = worker.connect(&descriptor).await.invoke(&call).await;
    let changes = changes.unwrap();
    assert_eq!(changes.output.unwrap().rows, rows);
    assert_eq!(changes.state.unwrap().rows, state_of_rows);
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_python_exception_fails_only_its_call() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let mut descriptor = python_descriptor("accumulate");
    let field = descriptor.state_schema.field(0).clone();
    descriptor.state_schema = Arc::new(arrow_schema::Schema::new(vec![field.with_name("other")]));
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    let client = worker.connect(&descriptor).await;
    let ProcessCall::Rows(mut call) = one_row_call("alpha") else {
        unreachable!("the fixture makes rows");
    };
    let state = call.state.columns().to_vec();
    call.state = RecordBatch::try_new(Arc::clone(&descriptor.state_schema), state).unwrap();
    let call = ProcessCall::Rows(call);
    for _ in 0..2 {
        let error = client.invoke(&call).await.unwrap_err().to_string();
        assert!(
            error.contains("process handler failed: KeyError"),
            "{error}"
        );
    }
    worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_python_result_that_arrow_refuses_is_malformed() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("null_total");
    let worker = PythonWorker::start(&python, &descriptor, 2, None).await;
    let client = worker.connect(&descriptor).await;
    let error = client.invoke(&one_row_call("alpha")).await.unwrap_err();
    assert!(matches!(error, DbError::InvalidOperation(_)), "{error}");
    assert!(error.to_string().contains("non-nullable"), "{error}");
    worker.stop().await;
}

/// Wait until the `blocking` handler has noted its first call.
async fn first_call(marker: &Path) {
    while std::fs::read_to_string(marker)
        .unwrap_or_default()
        .is_empty()
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_calls_wait_for_the_handler_of_a_cancelled_call() {
    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("blocking");
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("calls.txt");
    let worker = PythonWorker::start(&python, &descriptor, 1, Some(&marker)).await;
    let call = |key: &'static str| {
        let client = worker.connect(&descriptor);
        async move { client.await.invoke(&one_row_call(key)).await }
    };

    tokio::select! {
        _ = call("alpha") => panic!("the handler takes a second"),
        () = first_call(&marker) => {}
    }
    // The first handler still runs, and no reader waits for the second call when it ends.
    let second = tokio::time::timeout(Duration::from_millis(200), call("beta")).await;
    assert!(second.is_err());
    call("gamma").await.unwrap();
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "alpha\ngamma\n");
    worker.stop().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_behind_a_socket_can_start_late_and_be_replaced_during_a_call() {
    use std::os::unix::fs::PermissionsExt;

    let Ok(python) = std::env::var("LAMINAR_PROCESS_PYTHON") else {
        return;
    };
    let descriptor = python_descriptor("blocking");
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("calls.txt");
    let socket = directory.path().join("worker.sock");
    let endpoint = format!("unix:{}", socket.display());
    let start = || PythonWorker::start_at(&endpoint, &python, &descriptor, 1, Some(&marker));

    let connect = RemoteProcessClient::connect(&endpoint, descriptor.clone(), 1, 3 * TIMEOUT);
    let (client, first) = tokio::join!(connect, async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        start().await
    });
    let client = client.unwrap();
    let mode = std::fs::metadata(&socket).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o660);

    let call = tokio::spawn(async move { client.invoke(&one_row_call("alpha")).await });
    first_call(&marker).await;
    first.stop().await;
    let second = start().await;
    call.await.unwrap().unwrap();
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "alpha\nalpha\n");
    second.stop().await;
}
