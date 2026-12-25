//! Starts a worker process, watches it, and replaces it when it is lost.

use std::process::ExitStatus;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStdin};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::launch::VerifiedLaunch;
use crate::config::RestartPolicy;
use crate::error::DbError;
use crate::pipeline_lifecycle::{backoff_for_attempt, claim_restart_slot};
use crate::process_function::remote::client::WorkerConnection;
use crate::process_function::remote::RemoteProcessClient;

/// Fast enough for the calls that wait for the new process within their deadline.
const RESTART_POLICY: RestartPolicy = RestartPolicy {
    max_restarts: 5,
    window: Duration::from_secs(60),
    initial_backoff: Duration::from_millis(50),
    max_backoff: Duration::from_secs(1),
};

pub(super) struct Supervisor {
    pub(super) launch: VerifiedLaunch,
    pub(super) client: Arc<RemoteProcessClient>,
    pub(super) connection: watch::Sender<Option<WorkerConnection>>,
    pub(super) cancel: CancellationToken,
}

struct WorkerProcess {
    child: Child,
    /// The worker exits when this closes, so not even a killed host leaves one behind.
    _lifeline: Option<ChildStdin>,
    unresponsive: CancellationToken,
}

impl Supervisor {
    /// Keep a worker running until it is cancelled or was lost too often.
    pub(super) async fn run(
        self,
        started: oneshot::Sender<Result<(), DbError>>,
    ) -> Result<(), DbError> {
        let mut process = match self.start_process().await {
            Ok(process) => process,
            Err(error) => {
                let _ = started.send(Err(error));
                return Ok(());
            }
        };
        let _ = started.send(Ok(()));
        let mut restarts = Vec::new();
        loop {
            let loss = tokio::select! {
                biased;
                () = self.cancel.cancelled() => None,
                status = process.child.wait() => Some(describe_exit(status)),
                () = process.unresponsive.cancelled() => {
                    Some("left a call unanswered until its deadline".into())
                }
                // It may stop taking calls long before it exits, when a handler does not return.
                () = self.client.wait_for_outage(self.launch.timeout / 2) => {
                    Some("could not be reached".into())
                }
            };
            self.connection.send_replace(None);
            stop_child(&mut process.child).await?;
            let Some(loss) = loss else {
                return Ok(());
            };
            process = match self.restart(loss, &mut restarts).await? {
                Some(process) => process,
                None => return Ok(()),
            };
        }
    }

    /// Start a new process, or return `None` when cancelled meanwhile.
    async fn restart(
        &self,
        mut loss: String,
        restarts: &mut Vec<Instant>,
    ) -> Result<Option<WorkerProcess>, DbError> {
        let RestartPolicy {
            max_restarts,
            window,
            initial_backoff,
            max_backoff,
        } = RESTART_POLICY;
        loop {
            let Some(attempt) = claim_restart_slot(restarts, Instant::now(), max_restarts, window)
            else {
                return Err(DbError::Pipeline(format!(
                    "Python process worker {loss}, after {max_restarts} restarts within {window:?}"
                )));
            };
            let function = &self.launch.descriptor.function_id;
            tracing::warn!(%function, loss, attempt, "restarting the Python process worker");
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Ok(None),
                () = tokio::time::sleep(backoff_for_attempt(initial_backoff, max_backoff, attempt)) => {}
            }
            self.client.count_restart();
            match self.start_process().await {
                Ok(process) => return Ok(Some(process)),
                Err(_) if self.cancel.is_cancelled() => return Ok(None),
                Err(error) => loss = format!("did not start again: {error}"),
            }
        }
    }

    /// Start a process and connect the client to it. After an error no process is left.
    async fn start_process(&self) -> Result<WorkerProcess, DbError> {
        let mut child =
            self.launch.command()?.spawn().map_err(|error| {
                DbError::Pipeline(format!("start Python process worker: {error}"))
            })?;
        // Taken here because `Child::wait` would close it.
        let lifeline = child.stdin.take();
        let connected = tokio::select! {
            biased;
            () = self.cancel.cancelled() => {
                Err(DbError::Pipeline("Python worker startup cancelled".into()))
            }
            connected = self.connect(&mut child) => connected,
        };
        match connected {
            Ok(connection) => {
                let unresponsive = connection.unresponsive.clone();
                self.connection.send_replace(Some(connection));
                Ok(WorkerProcess {
                    child,
                    _lifeline: lifeline,
                    unresponsive,
                })
            }
            Err(primary) => Err(match stop_child(&mut child).await {
                Ok(()) => primary,
                Err(cleanup) => DbError::Pipeline(format!("{primary}; worker cleanup: {cleanup}")),
            }),
        }
    }

    async fn connect(&self, child: &mut Child) -> Result<WorkerConnection, DbError> {
        let port = tokio::time::timeout(self.launch.timeout, read_ready(child))
            .await
            .map_err(|_| DbError::Pipeline("Python process worker readiness timed out".into()))??;
        let endpoint = format!("http://127.0.0.1:{port}");
        let connection = self.client.connect_worker(&endpoint).await?;
        #[cfg(test)]
        let connection = WorkerConnection {
            process_id: child.id(),
            ..connection
        };
        Ok(connection)
    }
}

fn describe_exit(status: std::io::Result<ExitStatus>) -> String {
    match status {
        Ok(status) => format!("exited unexpectedly with {status}"),
        Err(error) => format!("could not be waited for: {error}"),
    }
}

async fn read_ready(child: &mut Child) -> Result<u16, DbError> {
    let stdout = child
        .stdout
        .as_mut()
        .ok_or_else(|| DbError::Pipeline("Python worker stdout is unavailable".into()))?;
    let mut line = Vec::with_capacity(16);
    for _ in 0..32 {
        let mut byte = [0u8];
        stdout.read_exact(&mut byte).await.map_err(|error| {
            DbError::Pipeline(format!("Python worker closed before readiness: {error}"))
        })?;
        if byte[0] == b'\n' {
            let value = std::str::from_utf8(&line)
                .ok()
                .map(|line| line.trim_end_matches('\r'))
                .and_then(|line| line.strip_prefix("READY "))
                .and_then(|port| port.parse::<u16>().ok())
                .filter(|port| *port != 0)
                .ok_or_else(|| DbError::Pipeline("invalid Python worker readiness".into()))?;
            child.stdout.take();
            return Ok(value);
        }
        line.push(byte[0]);
    }
    Err(DbError::Pipeline(
        "Python worker readiness line exceeded 32 bytes".into(),
    ))
}

async fn stop_child(child: &mut Child) -> Result<(), DbError> {
    let _ = child.start_kill();
    tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .map_err(|_| DbError::Pipeline("reap Python process worker timed out".into()))?
        .map_err(|error| DbError::Pipeline(format!("reap Python process worker: {error}")))?;
    Ok(())
}
