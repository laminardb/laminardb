//! A Python worker that this process starts, watches and restarts.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::RemoteProcessClient;
use crate::error::DbError;

mod launch;
mod supervisor;

pub use launch::read_manifest;
use launch::VerifiedLaunch;
use supervisor::Supervisor;

/// Explicit local Python worker launch. The manifest's implementation digest covers the handler
/// file; its dependencies are the deployment's to pin.
#[derive(Clone)]
pub struct LocalPythonWorkerConfig {
    /// Python executable or a trusted executable name resolved by the host environment.
    pub python: PathBuf,
    /// Canonical descriptor manifest consumed by the worker.
    pub manifest: PathBuf,
    /// Python file that the manifest was built from.
    pub handler_file: PathBuf,
    /// Explicit import roots for the SDK and handler dependencies, at most 15. The child does not
    /// inherit the host's `PYTHONPATH` or Python user site.
    pub python_paths: Vec<PathBuf>,
    /// Maximum simultaneous worker calls. The process and client use the same limit.
    /// The launcher sets `OMP_NUM_THREADS=1` and `OPENBLAS_NUM_THREADS=1` before imports.
    pub max_in_flight: usize,
    /// Worker readiness and per-call deadline, between 1 millisecond and 30 seconds. A call that a
    /// lost worker did not answer is sent again within it, so leave time for a restart.
    pub timeout: Duration,
}

/// A worker process and the supervisor that owns it.
///
/// The supervisor starts a new process when the worker exits, cannot be reached, or leaves a call
/// unanswered until its deadline, and the client sends the open calls to it. After more than five
/// restarts in a minute it gives up: calls fail from then on, and [`Self::wait_for_exit`] returns.
pub struct LocalPythonWorker {
    client: Arc<RemoteProcessClient>,
    /// Dropping it stops the supervisor, which then reaps the process.
    cancel: DropGuard,
    exited: CancellationToken,
    supervisor: tokio::task::JoinHandle<Result<(), DbError>>,
}

impl LocalPythonWorker {
    /// Verify the handler and manifest, start Python without a shell, and connect over loopback.
    /// Cancelling this stops the process that it started.
    ///
    /// # Errors
    /// Rejects invalid paths, mismatched artifacts, malformed readiness, or startup failure. A first
    /// start is not tried again.
    pub async fn start(config: LocalPythonWorkerConfig) -> Result<Self, DbError> {
        let launch = tokio::task::spawn_blocking(move || VerifiedLaunch::verify(config))
            .await
            .map_err(|error| {
                DbError::Pipeline(format!("verify Python process launch: {error}"))
            })??;
        let (client, connection) = RemoteProcessClient::disconnected(
            launch.descriptor.clone(),
            launch.max_in_flight,
            launch.timeout,
        )?;
        let client = Arc::new(client);
        let cancel = CancellationToken::new();
        let exited = CancellationToken::new();
        let supervisor = Supervisor {
            launch,
            client: Arc::clone(&client),
            connection,
            cancel: cancel.clone(),
        };
        let (started_tx, started_rx) = oneshot::channel();
        let exit = exited.clone().drop_guard();
        let supervisor = tokio::spawn(async move {
            let _exit = exit;
            supervisor.run(started_tx).await
        });
        let worker = Self {
            client,
            cancel: cancel.drop_guard(),
            exited,
            supervisor,
        };
        started_rx.await.map_err(|error| {
            DbError::Pipeline(format!("Python worker startup channel: {error}"))
        })??;
        Ok(worker)
    }

    /// Client to register with the local database instance. It stays connected across restarts.
    #[must_use]
    pub fn client(&self) -> Arc<RemoteProcessClient> {
        Arc::clone(&self.client)
    }

    /// Whether the supervisor keeps the worker running. A worker that restarts counts as alive.
    #[must_use]
    pub fn is_alive(&self) -> bool {
        !self.exited.is_cancelled()
    }

    #[cfg(test)]
    pub(crate) fn process_id(&self) -> u32 {
        let connection = self.client.connection.borrow();
        connection.as_ref().unwrap().process_id.unwrap()
    }

    #[cfg(test)]
    pub(crate) fn loopback_endpoint(&self) -> String {
        let connection = self.client.connection.borrow();
        connection.as_ref().unwrap().endpoint.clone()
    }

    /// Wait until the supervisor has given up on the worker, and no process is left.
    /// A caller that still owns the worker should treat this as a terminal event.
    pub fn wait_for_exit(&self) -> impl Future<Output = ()> + Send + 'static {
        self.exited.clone().cancelled_owned()
    }

    /// Stop the worker and wait for process exit after the database pipeline has stopped.
    ///
    /// # Errors
    /// Reports a process wait failure, or why the supervisor had given up.
    pub async fn shutdown(self) -> Result<(), DbError> {
        drop(self.cancel);
        self.supervisor.await.map_err(|error| {
            DbError::Pipeline(format!("Python process supervisor task: {error}"))
        })?
    }
}
