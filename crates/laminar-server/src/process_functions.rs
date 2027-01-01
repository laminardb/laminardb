//! Offline Python process-function bindings and worker lifecycle for server deployments.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
#[cfg(feature = "cluster")]
use laminar_db::process_function::manifests_sha256;
use laminar_db::process_function::remote::{
    read_manifest, LocalPythonWorker, LocalPythonWorkerConfig, RemoteProcessClient,
};
use laminar_db::{DbError, LaminarDB};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

#[cfg(feature = "cluster")]
use crate::config::ServerConfig;
use crate::config::{ProcessFunctionConfig, ProcessWorkerConfig, ServerMode};
use crate::server::ServerError;

/// How long a cluster node waits for a worker that it does not run. Every node recovers again and
/// again meanwhile, but a new worker may start slowly: the Helm chart gives it two minutes.
const EXTERNAL_WORKER_OUTAGE_LIMIT: Duration = Duration::from_secs(180);

const WITHDRAWAL_RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) enum ProcessWorker {
    /// This server runs it.
    Local(LocalPythonWorker),
    /// Something else runs it.
    External(ExternalWorker),
}

pub(crate) struct ExternalWorker {
    client: Arc<RemoteProcessClient>,
    given_up: CancellationToken,
    _outage_watch: AbortOnDropHandle<()>,
}

impl ExternalWorker {
    /// Watches the worker in a task, because each wait for an outage starts its time again.
    fn watch(client: RemoteProcessClient, outage_limit: Duration) -> Self {
        let client = Arc::new(client);
        let given_up = CancellationToken::new();
        let outage_watch = tokio::spawn({
            let client = Arc::clone(&client);
            let given_up = given_up.clone();
            async move {
                client.wait_for_outage(outage_limit).await;
                given_up.cancel();
            }
        });
        Self {
            client,
            given_up,
            _outage_watch: AbortOnDropHandle::new(outage_watch),
        }
    }
}

impl ProcessWorker {
    fn client(&self) -> Arc<RemoteProcessClient> {
        match self {
            Self::Local(worker) => worker.client(),
            Self::External(worker) => Arc::clone(&worker.client),
        }
    }

    fn wait_until_given_up(&self) -> BoxFuture<'static, ()> {
        match self {
            Self::Local(worker) => worker.wait_for_exit().boxed(),
            Self::External(worker) => worker.given_up.clone().cancelled_owned().boxed(),
        }
    }

    async fn shutdown(self) -> Result<(), DbError> {
        match self {
            Self::Local(worker) => worker.shutdown().await,
            Self::External(_) => Ok(()),
        }
    }
}

/// The process functions that a server offers its database, and the workers whose loss ends it.
pub(crate) struct ProcessWorkers {
    db: Arc<LaminarDB>,
    config_path: PathBuf,
    mode: ServerMode,
    /// By the main output of the function.
    workers: parking_lot::Mutex<BTreeMap<String, ProcessWorker>>,
    changed: Notify,
}

impl ProcessWorkers {
    pub(crate) fn new(db: Arc<LaminarDB>, config_path: PathBuf, mode: ServerMode) -> Self {
        Self {
            db,
            config_path,
            mode,
            workers: parking_lot::Mutex::default(),
            changed: Notify::new(),
        }
    }

    /// Start the workers of `functions`, then register the functions. If one fails, the others are
    /// withdrawn.
    pub(crate) async fn offer(
        &self,
        functions: &[ProcessFunctionConfig],
    ) -> Result<(), ServerError> {
        if functions.is_empty() {
            return Ok(());
        }
        let config_dir = config_directory(&self.config_path)?;
        for (offered, function) in functions.iter().enumerate() {
            if let Err(primary) = self.offer_one(function, &config_dir).await {
                let mut errors = vec![primary.to_string()];
                for function in &functions[..offered] {
                    let withdrawn = self.withdraw(&function.output).await;
                    errors.extend(withdrawn.err().map(|error| error.to_string()));
                }
                return Err(ServerError::Build(errors.join("; ")));
            }
        }
        Ok(())
    }

    async fn offer_one(
        &self,
        function: &ProcessFunctionConfig,
        config_dir: &Path,
    ) -> Result<(), DbError> {
        let output = &function.output;
        let failed = |error| DbError::Config(format!("process output '{output}': {error}"));
        let worker = start_worker(function, config_dir)
            .await
            .map_err(|error| failed(error.to_string()))?;
        let client = worker.client();
        let descriptor = client.descriptor().clone();
        let registration = self
            .db
            .register_remote_process_function(output, &function.source, descriptor, client)
            .await;
        if let Err(primary) = registration {
            return Err(failed(match worker.shutdown().await {
                Ok(()) => primary.to_string(),
                Err(cleanup) => format!("{primary}; worker cleanup: {cleanup}"),
            }));
        }
        // Nobody could take over the keys of a single-node server, so it waits for an external
        // worker.
        if self.mode == ServerMode::Cluster || matches!(worker, ProcessWorker::Local(_)) {
            self.workers.lock().insert(output.clone(), worker);
            self.changed.notify_waiters();
        }
        Ok(())
    }

    /// Forget a function that does not run, and stop its worker. A `DROP STREAM` on one node has
    /// already forgotten the function, but not its worker.
    pub(crate) async fn withdraw(&self, output: &str) -> Result<(), DbError> {
        let offered = self.db.process_functions();
        if offered
            .iter()
            .any(|function| function.output_name == output)
        {
            self.db.unregister_process_function(output).await?;
        }
        let worker = self.workers.lock().remove(output);
        self.changed.notify_waiters();
        match worker {
            Some(worker) => worker.shutdown().await,
            None => Ok(()),
        }
    }

    /// Wait until any worker is given up, and return the output of its function.
    #[cfg(feature = "cluster")]
    pub(crate) async fn wait_until_any_given_up(&self) -> String {
        match self.given_up_workers().next().await {
            Some(output) => output,
            None => std::future::pending().await,
        }
    }

    /// Wait until the worker of a function that runs is given up, and return the output of the
    /// function. A function that does not run is withdrawn with its worker, so that no statement
    /// can create it.
    pub(crate) async fn wait_until_given_up(&self) -> String {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            let mut given_up = self.given_up_workers();
            tokio::select! {
                () = changed => continue,
                Some(_) = given_up.next() => {}
            }
            // In this order: a reload never replaces the worker of a function that runs, and it can
            // have replaced any other one by now.
            let functions = self.db.process_functions();
            let outputs = self.outputs_with_given_up_worker();
            let mut running = functions.into_iter().filter(|function| function.is_running);
            if let Some(function) = running.find(|function| outputs.contains(&function.output_name))
            {
                return function.output_name;
            }
            for output in outputs {
                match self.withdraw(&output).await {
                    Ok(()) => warn!(%output, "withdrew a process function that does not run, \
                        because its worker does not stay up"),
                    Err(error) => {
                        warn!(%output, %error, "could not withdraw a process function that does \
                            not run, although its worker does not stay up");
                        // An open topology change refuses every function and may start any of them,
                        // so look at those that run before the next attempt.
                        tokio::time::sleep(WITHDRAWAL_RETRY_INTERVAL).await;
                        break;
                    }
                }
            }
        }
    }

    fn outputs_with_given_up_worker(&self) -> Vec<String> {
        let workers = self.workers.lock();
        let given_up = workers
            .iter()
            .filter(|(_, worker)| worker.wait_until_given_up().now_or_never().is_some());
        given_up.map(|(output, _)| output.clone()).collect()
    }

    fn given_up_workers(&self) -> FuturesUnordered<impl Future<Output = String>> {
        let workers = self.workers.lock();
        let given_up = workers.iter().map(|(output, worker)| {
            let output = output.clone();
            worker.wait_until_given_up().map(|()| output)
        });
        given_up.collect()
    }

    /// Stop all workers, once the pipeline has stopped.
    pub(crate) async fn shutdown(&self) -> Result<(), String> {
        let workers = std::mem::take(&mut *self.workers.lock());
        let mut errors = Vec::new();
        for worker in workers.into_values() {
            errors.extend(worker.shutdown().await.err().map(|error| error.to_string()));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

/// Digests of the configured manifests, which bind the handlers, by the main output of the function.
/// The nodes of a cluster that offer a function must have the same one.
#[cfg(feature = "cluster")]
pub(crate) fn manifest_digests(
    config: &ServerConfig,
    config_path: &Path,
) -> Result<BTreeMap<String, String>, ServerError> {
    if config.process_functions.is_empty() {
        return Ok(BTreeMap::new());
    }
    let config_dir = config_directory(config_path)?;
    let digest = |function: &ProcessFunctionConfig| {
        let descriptor = read_manifest(&resolve(&config_dir, &function.manifest))?;
        manifests_sha256([(function.output.as_str(), &descriptor)])
    };
    let functions = config.process_functions.iter();
    functions
        .map(|function| match digest(function) {
            Ok(digest) => Ok((function.output.clone(), digest)),
            Err(error) => Err(ServerError::Build(format!(
                "process output '{}': {error}",
                function.output
            ))),
        })
        .collect()
}

fn config_directory(config_path: &Path) -> Result<PathBuf, ServerError> {
    let config_path = config_path
        .canonicalize()
        .map_err(|error| ServerError::Build(format!("resolve process config file: {error}")))?;
    config_path
        .parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| ServerError::Build("process config file has no parent".into()))
}

async fn start_worker(
    entry: &ProcessFunctionConfig,
    config_dir: &Path,
) -> Result<ProcessWorker, DbError> {
    let manifest = resolve(config_dir, &entry.manifest);
    match entry
        .worker()
        .map_err(|error| DbError::Config(error.into()))?
    {
        ProcessWorkerConfig::External { endpoint } => {
            let descriptor = read_manifest(&manifest)?;
            let client = RemoteProcessClient::connect(
                endpoint,
                descriptor,
                entry.max_in_flight,
                entry.timeout,
            );
            Ok(ProcessWorker::External(ExternalWorker::watch(
                client.await?,
                EXTERNAL_WORKER_OUTAGE_LIMIT,
            )))
        }
        ProcessWorkerConfig::Local {
            handler_file,
            python,
            python_paths,
        } => {
            let is_program_name = python.components().count() == 1;
            let worker = LocalPythonWorker::start(LocalPythonWorkerConfig {
                python: if is_program_name {
                    python.to_path_buf()
                } else {
                    resolve(config_dir, python)
                },
                manifest,
                handler_file: resolve(config_dir, handler_file),
                python_paths: python_paths
                    .iter()
                    .map(|path| resolve(config_dir, path))
                    .collect(),
                max_in_flight: entry.max_in_flight,
                timeout: entry.timeout,
            });
            Ok(ProcessWorker::Local(worker.await?))
        }
    }
}

fn resolve(config_dir: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        config_dir.join(path)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array};
    use laminar_core::streaming::checkpoint::StreamCheckpointConfig;
    use laminar_db::process_function::remote::RustReferenceWorker;
    use laminar_db::process_function::{
        NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
        ProcessRuntime,
    };
    use laminar_db::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal};
    use laminar_db::DeliveryGuarantee;
    use tokio_util::sync::DropGuard;

    use super::*;
    use crate::config::ServerConfig;
    use crate::server::execute_config_ddl;

    async fn next_total(portal: &mut SubscriptionPortal) -> Option<i64> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match portal.next_frame().await {
                    Some(PortalFrame::Batch { batch, .. }) => {
                        let values = batch.column(1).as_any().downcast_ref::<Int64Array>()?;
                        if !values.is_empty() {
                            return Some(values.value(0));
                        }
                    }
                    Some(PortalFrame::Barrier { .. }) => {}
                    Some(PortalFrame::Error { .. }) | Some(PortalFrame::Lagged(_)) | None => {
                        return None;
                    }
                }
            }
        })
        .await
        .unwrap()
    }

    #[cfg(feature = "files")]
    fn file_totals(directory: &Path) -> Vec<i64> {
        let mut totals = Vec::new();
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path
                .extension()
                .is_none_or(|extension| extension != "jsonl")
            {
                continue;
            }
            for line in std::fs::read_to_string(path).unwrap().lines() {
                let value: serde_json::Value = serde_json::from_str(line).unwrap();
                totals.push(value["total"].as_i64().unwrap());
            }
        }
        totals.sort_unstable();
        totals
    }

    struct NoInput;

    impl NativeProcessFunction for NoInput {
        fn invoke(&self, _: &ProcessCall) -> Result<ProcessChanges, DbError> {
            Err(DbError::Pipeline("the test sends no input".into()))
        }
    }

    /// The functions of `db`, with one that reads `events` and whose external worker ends with the
    /// returned token.
    async fn offered(db: &Arc<LaminarDB>, outage_limit: Duration) -> (ProcessWorkers, DropGuard) {
        let mut descriptor = ProcessFunctionDescriptor::from_manifest_json(include_bytes!(
            "../../../examples/process_python/handler.manifest.json"
        ))
        .unwrap();
        descriptor.runtime = ProcessRuntime::RemoteRust;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let worker = RustReferenceWorker::new(descriptor.clone(), Arc::new(NoInput), 1).unwrap();
        tokio::spawn(worker.serve_loopback(listener, stop.clone()));
        let client =
            RemoteProcessClient::connect(&endpoint, descriptor.clone(), 1, Duration::from_secs(1));
        let worker = ExternalWorker::watch(client.await.unwrap(), outage_limit);
        db.register_remote_process_function(
            "activity",
            "events",
            descriptor,
            Arc::clone(&worker.client),
        )
        .await
        .unwrap();
        let workers = ProcessWorkers::new(Arc::clone(db), PathBuf::new(), ServerMode::Cluster);
        let worker = ProcessWorker::External(worker);
        workers.workers.lock().insert("activity".into(), worker);
        (workers, stop.drop_guard())
    }

    async fn assert_withdrawn(workers: &ProcessWorkers) {
        let withdrawn = async {
            while !workers.workers.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let withdrawn = tokio::time::timeout(Duration::from_secs(10), withdrawn);
        tokio::select! {
            output = workers.wait_until_given_up() => panic!("'{output}' does not run"),
            withdrawn = withdrawn => withdrawn.unwrap(),
        }
    }

    #[tokio::test]
    async fn a_new_wait_does_not_restart_the_outage_of_an_external_worker() {
        const OUTAGE_LIMIT: Duration = Duration::from_millis(100);
        let db = LaminarDB::open().unwrap();
        let (workers, worker) = offered(&db, OUTAGE_LIMIT).await;
        let events = crate::config::load_config(
            &Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../examples/process_python/server.toml"),
        );
        let events = events.unwrap().process_functions[0].source_sql.clone();
        db.execute(&events.unwrap()).await.unwrap();

        let given_up = tokio::time::timeout(2 * OUTAGE_LIMIT, workers.wait_until_given_up());
        assert!(given_up.await.is_err(), "the worker is there");

        drop(worker);
        let given_up = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(output) = workers.wait_until_given_up().now_or_never() {
                    return output;
                }
                tokio::time::sleep(OUTAGE_LIMIT / 10).await;
            }
        });
        assert_eq!(given_up.await.as_deref(), Ok("activity"));
    }

    #[tokio::test]
    async fn a_function_that_does_not_run_is_withdrawn_with_its_lost_worker() {
        let db = LaminarDB::open().unwrap();
        let (workers, worker) = offered(&db, Duration::ZERO).await;
        drop(worker);
        assert_withdrawn(&workers).await;
        assert!(db.process_functions().is_empty());
    }

    #[tokio::test]
    async fn a_dropped_function_leaves_no_worker_that_is_given_up() {
        let db = LaminarDB::open().unwrap();
        let (workers, worker) = offered(&db, Duration::ZERO).await;
        db.execute(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts)",
        )
        .await
        .unwrap();
        db.execute("DROP STREAM activity").await.unwrap();
        assert!(db.process_functions().is_empty());
        drop(worker);
        assert_withdrawn(&workers).await;
    }

    /// The function waits for its withdrawal as long as it is refused, as it is while a topology
    /// change is open.
    #[cfg(feature = "cluster")]
    #[tokio::test]
    async fn a_refused_withdrawal_ends_nothing_and_is_tried_again() {
        use object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStoreExt as _};

        let objects = Arc::new(InMemory::new());
        let (db, _authority) = crate::server::tests::catalog_test_db(objects.clone()).await;
        let head = ObjectPath::from("control/leader-lease-head/v1.json");
        let readable = objects.get(&head).await.unwrap().bytes().await.unwrap();
        objects.put(&head, "unreadable".into()).await.unwrap();
        let (workers, worker) = offered(&db, Duration::ZERO).await;
        drop(worker);
        let refused = WITHDRAWAL_RETRY_INTERVAL * 3 / 2;
        let ended = tokio::time::timeout(refused, workers.wait_until_given_up()).await;
        assert!(ended.is_err(), "{ended:?}");
        assert_eq!(db.process_functions().len(), 1);

        objects.put(&head, readable.into()).await.unwrap();
        assert_withdrawn(&workers).await;
        assert!(db.process_functions().is_empty());
    }

    #[tokio::test]
    async fn a_worker_that_a_reload_replaced_ends_nothing() {
        let db = LaminarDB::open().unwrap();
        let (workers, replaced) = offered(&db, Duration::ZERO).await;
        let mut given_up = std::pin::pin!(workers.wait_until_given_up());
        assert!(given_up.as_mut().now_or_never().is_none());

        let replacement = workers.workers.lock()["activity"].client();
        let replacement = ExternalWorker {
            client: replacement,
            given_up: CancellationToken::new(),
            _outage_watch: AbortOnDropHandle::new(tokio::spawn(std::future::pending())),
        };
        let replacement = ProcessWorker::External(replacement);
        let old = workers
            .workers
            .lock()
            .insert("activity".into(), replacement);
        drop(replaced);
        old.unwrap().wait_until_given_up().await;
        let ended = tokio::time::timeout(Duration::from_millis(100), given_up).await;
        assert!(ended.is_err(), "{ended:?}");
        assert_eq!(db.process_functions().len(), 1);
    }

    #[tokio::test]
    async fn configured_python_function_accepts_sql_input() {
        let Some(python) = std::env::var_os("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let config_path = repository.join("examples/process_python/server.toml");
        let mut config = crate::config::load_config(&config_path).unwrap();
        config.process_functions[0].python = Some(python.into());
        if let Some(dependencies) = std::env::var_os("LAMINAR_PROCESS_PYTHON_DEPS") {
            let path = PathBuf::from(dependencies);
            config.process_functions[0]
                .python_paths
                .push(if path.is_absolute() {
                    path
                } else {
                    repository.join(path)
                });
        }
        assert_configured_sql_restart(&config, &config_path).await;
    }

    async fn assert_configured_sql_restart(config: &ServerConfig, config_path: &Path) {
        let storage = tempfile::tempdir().unwrap();
        for (amount, event_time, expected) in [(60, 100_000, 60), (50, 100_050, 110)] {
            let db = LaminarDB::builder()
                .storage_dir(storage.path())
                .checkpoint(StreamCheckpointConfig::default())
                .delivery_guarantee(DeliveryGuarantee::BestEffort)
                .build()
                .await
                .unwrap();
            let workers =
                ProcessWorkers::new(Arc::clone(&db), config_path.to_owned(), config.server.mode);
            workers.offer(&config.process_functions).await.unwrap();
            assert_eq!(db.process_functions().len(), 1);
            execute_config_ddl(&db, config, false).await.unwrap();
            db.start().await.unwrap();
            let mut portal = db
                .open_subscription("activity", None, SubscribeStart::Tail)
                .await
                .unwrap();
            db.execute(&format!(
                "INSERT INTO events VALUES ('a', {amount}, {event_time})"
            ))
            .await
            .unwrap();
            assert_eq!(next_total(&mut portal).await, Some(expected));
            db.checkpoint().await.unwrap();
            db.shutdown().await.unwrap();
            workers.shutdown().await.unwrap();
        }
    }

    #[cfg(feature = "files")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn configured_python_function_restarts_with_file_source_and_sink() {
        let Some(python) = std::env::var_os("LAMINAR_PROCESS_PYTHON") else {
            return;
        };
        let repository = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let config_path = repository.join("examples/process_python/server.toml");
        let mut config = crate::config::load_config(&config_path).unwrap();
        config.process_functions[0].python = Some(python.into());
        if let Some(dependencies) = std::env::var_os("LAMINAR_PROCESS_PYTHON_DEPS") {
            let path = PathBuf::from(dependencies);
            config.process_functions[0]
                .python_paths
                .push(if path.is_absolute() {
                    path
                } else {
                    repository.join(path)
                });
        }
        let directory = tempfile::tempdir().unwrap();
        let input_dir = directory.path().join("input");
        let output_dir = directory.path().join("output");
        let checkpoint_dir = directory.path().join("checkpoint");
        std::fs::create_dir(&input_dir).unwrap();
        std::fs::create_dir(&output_dir).unwrap();
        let input_path = input_dir.display().to_string().replace('\\', "/");
        config.process_functions[0].source_sql = Some(format!(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
             FROM FILES ('path' = '{input_path}', 'glob_pattern' = '*.json', \
             'stabilisation_delay' = '100ms') FORMAT JSON"
        ));
        let mut sink_properties = toml::Table::new();
        sink_properties.insert(
            "path".into(),
            toml::Value::String(output_dir.display().to_string().replace('\\', "/")),
        );
        config.sinks.push(crate::config::SinkConfig {
            name: "activity_files".into(),
            pipeline: "activity".into(),
            connector: "files".into(),
            format: Some("json".into()),
            properties: sink_properties,
        });
        crate::config::validate_process_functions(&config).unwrap();

        for (name, amount, timestamp, expected, expected_files) in [
            ("first.json", 60, 100_000, 60, &[60][..]),
            ("second.json", 50, 100_050, 110, &[60, 110][..]),
        ] {
            let db = LaminarDB::builder()
                .storage_dir(&checkpoint_dir)
                .checkpoint(StreamCheckpointConfig {
                    interval_ms: None,
                    ..Default::default()
                })
                .delivery_guarantee(DeliveryGuarantee::BestEffort)
                .build()
                .await
                .unwrap();
            let workers =
                ProcessWorkers::new(Arc::clone(&db), config_path.clone(), config.server.mode);
            workers.offer(&config.process_functions).await.unwrap();
            execute_config_ddl(&db, &config, false).await.unwrap();
            let mut portal = db
                .open_subscription("activity", None, SubscribeStart::Tail)
                .await
                .unwrap();
            db.start().await.unwrap();
            let staged = directory.path().join("staged.json");
            let mut row = serde_json::to_vec(&serde_json::json!({
                "key": "a", "amount": amount, "ts": timestamp
            }))
            .unwrap();
            row.push(b'\n');
            std::fs::write(&staged, row).unwrap();
            std::fs::rename(staged, input_dir.join(name)).unwrap();
            assert_eq!(next_total(&mut portal).await, Some(expected));
            assert!(db.checkpoint().await.unwrap().success);
            tokio::time::timeout(Duration::from_secs(10), async {
                while file_totals(&output_dir).as_slice() != expected_files {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("configured process sink did not publish the expected files");
            db.shutdown().await.unwrap();
            workers.shutdown().await.unwrap();
        }
    }
}
