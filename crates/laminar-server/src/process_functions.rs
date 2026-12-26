//! Offline Python process-function bindings and worker lifecycle for server deployments.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::stream::FuturesUnordered;
use futures::StreamExt as _;
use laminar_db::process_function::remote::{
    read_manifest, LocalPythonWorker, LocalPythonWorkerConfig, RemoteProcessClient,
};
use laminar_db::{DbError, LaminarDB};
use laminar_sql::parser::StreamingStatement;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::config::{ProcessFunctionConfig, ProcessWorkerConfig, ServerConfig, ServerMode};
use crate::server::ServerError;

/// How long a cluster node waits for a worker that it does not run. Every node recovers again and
/// again meanwhile, but a new worker may start slowly: the Helm chart gives it two minutes.
const EXTERNAL_WORKER_OUTAGE_LIMIT: Duration = Duration::from_secs(180);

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

    /// Wait until the worker is given up, and return the id of its function.
    async fn wait_until_given_up(&self) -> String {
        match self {
            Self::Local(worker) => worker.wait_for_exit().await,
            Self::External(worker) => worker.given_up.cancelled().await,
        }
        self.client().descriptor().function_id.clone()
    }
}

/// Register the configured functions, and return the workers whose loss ends this server.
pub(crate) async fn install(
    db: &LaminarDB,
    config: &ServerConfig,
    config_path: &Path,
) -> Result<Vec<ProcessWorker>, ServerError> {
    if config.process_functions.is_empty() {
        return Ok(Vec::new());
    }
    let config_dir = config_directory(config_path)?;
    let mut workers = Vec::with_capacity(config.process_functions.len());
    for entry in &config.process_functions {
        match install_one(db, entry, &config_dir, config.server.mode).await {
            Ok(worker) => workers.extend(worker),
            Err(primary) => {
                return match shutdown(workers).await {
                    Ok(()) => Err(primary),
                    Err(cleanup) => Err(ServerError::Build(format!(
                        "{primary}; process worker cleanup: {cleanup}"
                    ))),
                };
            }
        }
    }
    Ok(workers)
}

/// Digest of the configured manifests, which bind the handlers. Every node of a cluster must have
/// the same one.
#[cfg(feature = "cluster")]
pub(crate) fn manifests_sha256(
    config: &ServerConfig,
    config_path: &Path,
) -> Result<Option<String>, ServerError> {
    if config.process_functions.is_empty() {
        return Ok(None);
    }
    let config_dir = config_directory(config_path)?;
    let mut descriptors = Vec::with_capacity(config.process_functions.len());
    for entry in &config.process_functions {
        let descriptor =
            read_manifest(&resolve(&config_dir, &entry.manifest)).map_err(|error| {
                ServerError::Build(format!("process output '{}': {error}", entry.output))
            })?;
        descriptors.push((entry.output.as_str(), descriptor));
    }
    laminar_db::process_function::manifests_sha256(
        descriptors
            .iter()
            .map(|(output, descriptor)| (*output, descriptor)),
    )
    .map(Some)
    .map_err(|error| ServerError::Build(error.to_string()))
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

async fn install_one(
    db: &LaminarDB,
    entry: &ProcessFunctionConfig,
    config_dir: &Path,
    mode: ServerMode,
) -> Result<Option<ProcessWorker>, ServerError> {
    let source_sql = validate_source_sql(entry)?;
    if mode == ServerMode::Single {
        db.execute(source_sql)
            .await
            .map_err(|source| ServerError::Ddl {
                section: "process source".into(),
                name: entry.source.clone(),
                source: Box::new(source),
            })?;
    }

    let failed = |error| ServerError::Build(format!("process output '{}': {error}", entry.output));
    let worker = start_worker(entry, config_dir)
        .await
        .map_err(|error| failed(error.to_string()))?;
    let client = worker.client();
    let descriptor = client.descriptor().clone();
    let registration = db
        .register_remote_process_function(&entry.output, &entry.source, descriptor, client)
        .await;
    if let Err(primary) = registration {
        return match shutdown([worker]).await {
            Ok(()) => Err(failed(primary.to_string())),
            Err(cleanup) => Err(failed(format!("{primary}; worker cleanup: {cleanup}"))),
        };
    }
    // Nobody could take over the keys of a single-node server, so it waits for an external worker.
    let ends_server = mode == ServerMode::Cluster || matches!(worker, ProcessWorker::Local(_));
    Ok(ends_server.then_some(worker))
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

fn validate_source_sql(entry: &ProcessFunctionConfig) -> Result<&str, ServerError> {
    let sql = entry.source_sql.trim().trim_end_matches(';').trim();
    let statements = laminar_sql::parse_streaming_sql(sql).map_err(|error| {
        ServerError::Build(format!(
            "process output '{}': source_sql must contain one CREATE SOURCE statement: {error}",
            entry.output
        ))
    })?;
    let [StreamingStatement::CreateSource(source)] = statements.as_slice() else {
        return Err(ServerError::Build(format!(
            "process output '{}': source_sql must contain one CREATE SOURCE statement",
            entry.output
        )));
    };
    if source.name.to_string() != entry.source {
        return Err(ServerError::Build(format!(
            "process output '{}': source_sql must create source '{}'",
            entry.output, entry.source
        )));
    }
    Ok(sql)
}

fn resolve(config_dir: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        config_dir.join(path)
    }
}

/// Wait until one of the workers is given up, and return the id of its function.
pub(crate) async fn wait_until_given_up(workers: &[ProcessWorker]) -> String {
    let mut given_up = workers
        .iter()
        .map(ProcessWorker::wait_until_given_up)
        .collect::<FuturesUnordered<_>>();
    match given_up.next().await {
        Some(function) => function,
        None => std::future::pending().await,
    }
}

pub(crate) async fn shutdown(
    workers: impl IntoIterator<Item = ProcessWorker>,
) -> Result<(), String> {
    let mut errors = Vec::new();
    for worker in workers {
        let ProcessWorker::Local(worker) = worker else {
            continue;
        };
        if let Err(error) = worker.shutdown().await {
            errors.push(error.to_string());
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array};
    use futures::FutureExt as _;
    use laminar_core::streaming::checkpoint::StreamCheckpointConfig;
    use laminar_db::process_function::remote::RustReferenceWorker;
    use laminar_db::process_function::{
        NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
        ProcessRuntime,
    };
    use laminar_db::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal};
    use laminar_db::DeliveryGuarantee;

    use super::*;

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

    #[tokio::test]
    async fn a_new_wait_does_not_restart_the_outage_of_an_external_worker() {
        const OUTAGE_LIMIT: Duration = Duration::from_millis(100);
        let mut descriptor = ProcessFunctionDescriptor::from_manifest_json(include_bytes!(
            "../../../examples/process_python/handler.manifest.json"
        ))
        .unwrap();
        descriptor.runtime = ProcessRuntime::RemoteRust;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let served = tokio::spawn(
            RustReferenceWorker::new(descriptor.clone(), Arc::new(NoInput), 1)
                .unwrap()
                .serve_loopback(listener, stop.clone()),
        );
        let client = RemoteProcessClient::connect(&endpoint, descriptor, 1, Duration::from_secs(1));
        let worker = ExternalWorker::watch(client.await.unwrap(), OUTAGE_LIMIT);
        let workers = [ProcessWorker::External(worker)];

        let given_up = tokio::time::timeout(2 * OUTAGE_LIMIT, wait_until_given_up(&workers));
        assert!(given_up.await.is_err(), "the worker is there");

        stop.cancel();
        served.await.unwrap().unwrap();
        let given_up = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(function) = wait_until_given_up(&workers).now_or_never() {
                    return function;
                }
                tokio::time::sleep(OUTAGE_LIMIT / 10).await;
            }
        });
        assert_eq!(given_up.await.as_deref(), Ok("running_total"));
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
            let workers = install(&db, config, config_path).await.unwrap();
            assert_eq!(db.process_functions().len(), 1);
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
            shutdown(workers).await.unwrap();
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
        config.process_functions[0].source_sql = format!(
            "CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
             FROM FILES ('path' = '{input_path}', 'glob_pattern' = '*.json', \
             'stabilisation_delay' = '100ms') FORMAT JSON"
        );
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
            let workers = install(&db, &config, &config_path).await.unwrap();
            crate::server::execute_config_ddl(&db, &config, false)
                .await
                .unwrap();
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
            shutdown(workers).await.unwrap();
        }
    }

    #[tokio::test]
    async fn process_source_sql_must_create_the_bound_source() {
        let mut config: ServerConfig =
            toml::from_str(include_str!("../../../examples/process_python/server.toml")).unwrap();
        config.process_functions[0].source = "other".into();
        let db = LaminarDB::builder()
            .delivery_guarantee(DeliveryGuarantee::BestEffort)
            .build()
            .await
            .unwrap();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/process_python/server.toml");
        let error = install(&db, &config, &path).await.err().unwrap();
        assert!(error.to_string().contains("must create source 'other'"));
        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn process_source_sql_rejects_multiple_statements_before_ddl() {
        let mut config: ServerConfig =
            toml::from_str(include_str!("../../../examples/process_python/server.toml")).unwrap();
        config.process_functions[0]
            .source_sql
            .push_str("; CREATE SOURCE extra (id BIGINT)");
        let db = LaminarDB::open().unwrap();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/process_python/server.toml");
        let error = install(&db, &config, &path).await.err().unwrap();
        assert!(error.to_string().contains("one CREATE SOURCE statement"));
        assert!(db.sources().is_empty());
        db.shutdown().await.unwrap();
    }
}
