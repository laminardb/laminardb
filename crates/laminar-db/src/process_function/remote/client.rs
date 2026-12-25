use std::collections::HashMap;
use std::error::Error as _;
use std::path::Path;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use prometheus::IntCounter;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use super::codec::{decode_changes, encode_call};
use super::metrics::CallMetrics;
use super::wire::{self, process_worker_client::ProcessWorkerClient};
use super::{manifest_sha256, max_message_bytes, MAX_IN_FLIGHT};
use crate::error::DbError;
use crate::pipeline_lifecycle::backoff_for_attempt;
use crate::process_function::{
    ProcessCall, ProcessChanges, ProcessFunctionDescriptor, ProcessRuntime,
};

const FIRST_RESEND_DELAY: Duration = Duration::from_millis(10);
const MAX_RESEND_DELAY: Duration = Duration::from_millis(500);
const MIN_PROBE_INTERVAL: Duration = Duration::from_millis(10);
const MAX_PROBE_INTERVAL: Duration = Duration::from_secs(5);

/// A connection to one worker process.
#[derive(Clone)]
pub(super) struct WorkerConnection {
    pub(super) worker: ProcessWorkerClient<Channel>,
    /// Cancelled once the worker left a call unanswered until its deadline.
    pub(super) unresponsive: CancellationToken,
    #[cfg(test)]
    pub(super) endpoint: String,
    #[cfg(test)]
    pub(super) process_id: Option<u32>,
}

/// Client of one worker.
///
/// A worker keeps no state, so a call that a lost worker did not answer is sent again once the
/// worker is back.
pub struct RemoteProcessClient {
    /// `None` while a supervised worker restarts.
    pub(super) connection: watch::Receiver<Option<WorkerConnection>>,
    descriptor: ProcessFunctionDescriptor,
    manifest_sha256: [u8; 32],
    max_in_flight: usize,
    timeout: Duration,
    /// Restarts of the worker, for each function output that uses it.
    restarts: Mutex<HashMap<String, IntCounter>>,
}

/// How far a call has come.
enum CallProgress {
    /// No worker has it, for this reason.
    Unsent(String),
    Sent {
        at: Instant,
        unresponsive: CancellationToken,
    },
}

impl RemoteProcessClient {
    /// The descriptor that this client was connected with. The worker refuses calls for another one.
    #[must_use]
    pub fn descriptor(&self) -> &ProcessFunctionDescriptor {
        &self.descriptor
    }

    /// The most calls that the worker runs at once. Further calls wait.
    #[must_use]
    pub const fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    /// Connect to a worker that something else starts and restarts, and check that it runs the
    /// descriptor's manifest. Waits up to `timeout` for a worker that is not there yet.
    ///
    /// `endpoint` is `unix:` and the absolute path of a socket, or `http://` with a loopback address
    /// and a port. Any local user can connect to a port, but only those whom its file permissions
    /// admit to a socket. Windows has no Unix sockets.
    ///
    /// # Errors
    /// Rejects any other endpoint, invalid bounds, and a worker that does not answer or runs another
    /// manifest.
    pub async fn connect(
        endpoint: &str,
        descriptor: ProcessFunctionDescriptor,
        max_in_flight: usize,
        timeout: Duration,
    ) -> Result<Self, DbError> {
        validate_endpoint(endpoint)?;
        let (client, connection) = Self::disconnected(descriptor, max_in_flight, timeout)?;
        let worker = client.connect_worker(endpoint).await?;
        connection.send_replace(Some(worker));
        Ok(client)
    }

    /// A client whose worker the owner of the returned sender connects and replaces. Calls wait while
    /// there is no connection, and fail once its owner is gone too.
    pub(super) fn disconnected(
        descriptor: ProcessFunctionDescriptor,
        max_in_flight: usize,
        timeout: Duration,
    ) -> Result<(Self, watch::Sender<Option<WorkerConnection>>), DbError> {
        if max_in_flight == 0
            || max_in_flight > MAX_IN_FLIGHT
            || timeout < Duration::from_millis(1)
            || timeout > Duration::from_secs(30)
            || descriptor.runtime == ProcessRuntime::NativeRust
        {
            return Err(DbError::InvalidOperation(
                "remote process client requires a remote runtime, deadline, and 1..=32 calls in flight"
                    .into(),
            ));
        }
        let (sender, connection) = watch::channel(None);
        let client = Self {
            connection,
            manifest_sha256: manifest_sha256(&descriptor)?,
            descriptor,
            max_in_flight,
            timeout,
            restarts: Mutex::default(),
        };
        Ok((client, sender))
    }

    /// Reach the worker at `endpoint` and check its manifest.
    pub(super) async fn connect_worker(&self, endpoint: &str) -> Result<WorkerConnection, DbError> {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|error| DbError::Config(format!("process worker endpoint: {error}")))?
            // Within the deadline of a call, so that a worker that takes no connection counts as lost,
            // not as slow. Windows can refuse a connection only after a short deadline has passed.
            .connect_timeout(self.timeout / 2)
            .connect_lazy();
        let max_message_bytes = max_message_bytes(&self.descriptor);
        let worker = ProcessWorkerClient::new(channel)
            .max_decoding_message_size(max_message_bytes)
            .max_encoding_message_size(max_message_bytes);
        let mut last_failure = "no answer".to_owned();
        let check = async {
            let mut attempt = 0;
            loop {
                match worker.clone().check(self.check_request()).await {
                    Ok(_) => return Ok(()),
                    Err(status) if is_lost(&status) => last_failure = describe(&status),
                    Err(status) => return Err(describe(&status)),
                }
                tokio::time::sleep(resend_delay(attempt)).await;
                attempt += 1;
            }
        };
        let checked = tokio::time::timeout(self.timeout, check).await;
        checked.unwrap_or(Err(last_failure)).map_err(|failure| {
            DbError::Pipeline(format!("connect process worker at {endpoint}: {failure}"))
        })?;
        Ok(WorkerConnection {
            worker,
            unresponsive: CancellationToken::new(),
            #[cfg(test)]
            endpoint: endpoint.to_owned(),
            #[cfg(test)]
            process_id: None,
        })
    }

    fn check_request(&self) -> wire::CheckRequest {
        wire::CheckRequest {
            manifest_sha256: self.manifest_sha256.to_vec(),
        }
    }

    /// Wait until no worker with this client's manifest could be reached for `limit`. The time starts
    /// with this call.
    ///
    /// A worker that takes the connection but does not answer is not away: it may be busy, or stuck in
    /// a handler that would block the next worker too.
    pub async fn wait_for_outage(&self, limit: Duration) {
        let interval = (limit / 4).clamp(MIN_PROBE_INTERVAL, MAX_PROBE_INTERVAL);
        let mut reached_at = Instant::now();
        loop {
            tokio::time::sleep(interval).await;
            if !self.is_worker_away().await {
                reached_at = Instant::now();
            } else if reached_at.elapsed() >= limit {
                return;
            }
        }
    }

    async fn is_worker_away(&self) -> bool {
        let Some(mut connected) = self.connection.borrow().clone() else {
            return true;
        };
        let check = connected.worker.check(self.check_request());
        matches!(tokio::time::timeout(self.timeout, check).await, Ok(Err(_)))
    }

    /// Count the worker's restarts from now on in the series of the function output `operator`.
    pub(crate) fn count_restarts_for(&self, operator: &str, restarts: IntCounter) {
        self.restarts.lock().insert(operator.into(), restarts);
    }

    pub(super) fn count_restart(&self) {
        for restarts in self.restarts.lock().values() {
            restarts.inc();
        }
    }

    /// Run one call. The timeout covers the whole call: the wait for a free slot of the worker, and
    /// the time to restart a lost worker and send the call to it again.
    ///
    /// The caller still has to validate the changes, and to apply them under the ownership that it
    /// made the call with.
    ///
    /// # Errors
    /// [`DbError::Pipeline`] for a worker that is slow, fails, or is lost and does not come back in
    /// time. It may answer the same call later. Any other error is a message that is malformed or above
    /// its size limit.
    pub async fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        self.invoke_measured(call, None).await
    }

    /// [`Self::invoke`], measured in the series of the function output that makes the call.
    pub(crate) async fn invoke_measured(
        &self,
        call: &ProcessCall,
        metrics: Option<&CallMetrics>,
    ) -> Result<ProcessChanges, DbError> {
        let _measured = metrics.map(CallMetrics::start_call);
        let mut progress = CallProgress::Unsent("it restarts".into());
        let send = self.send(call, metrics, &mut progress);
        match tokio::time::timeout(self.timeout, send).await {
            Ok(reply) => decode_reply(reply?),
            Err(_) => Err(DbError::Pipeline(match progress {
                CallProgress::Unsent(reason) => {
                    format!("process worker was lost and did not come back in time: {reason}")
                }
                CallProgress::Sent { at, unresponsive } => {
                    // A new worker may have got the call of a lost one just before the deadline.
                    if at.elapsed() >= self.timeout / 2 {
                        unresponsive.cancel();
                    }
                    "process worker call timed out".into()
                }
            })),
        }
    }

    /// Send the call until a worker answers it.
    async fn send(
        &self,
        call: &ProcessCall,
        metrics: Option<&CallMetrics>,
        progress: &mut CallProgress,
    ) -> Result<wire::Reply, DbError> {
        let mut connection = self.connection.clone();
        let mut attempt = 0;
        loop {
            let connected = connection.wait_for(Option::is_some).await;
            let Some(mut connected) = connected.ok().and_then(|current| current.clone()) else {
                return Err(DbError::Pipeline("process worker is stopped".into()));
            };
            let request = encode_call(call, self.manifest_sha256)?;
            *progress = CallProgress::Sent {
                at: Instant::now(),
                unresponsive: connected.unresponsive,
            };
            let status = match connected.worker.invoke(request).await {
                Ok(reply) => return Ok(reply.into_inner()),
                Err(status) => status,
            };
            let failure = describe(&status);
            if status.code() == Code::OutOfRange {
                // The message is above its size limit.
                return Err(DbError::InvalidOperation(failure));
            }
            if !is_lost(&status) {
                return Err(DbError::Pipeline(failure));
            }
            if attempt == 0 {
                if let Some(metrics) = metrics {
                    metrics.resent.inc();
                }
                tracing::warn!(
                    function = %self.descriptor.function_id,
                    failure,
                    "process worker was lost; sending its call again"
                );
            }
            *progress = CallProgress::Unsent(failure);
            tokio::time::sleep(resend_delay(attempt)).await;
            attempt += 1;
        }
    }
}

fn resend_delay(attempt: usize) -> Duration {
    backoff_for_attempt(FIRST_RESEND_DELAY, MAX_RESEND_DELAY, attempt)
}

/// Whether the call ended without an answer from the worker, because the connection broke or the
/// worker stops. Only an error of the transport has a source.
fn is_lost(status: &Status) -> bool {
    status.source().is_some() || matches!(status.code(), Code::Unavailable | Code::Cancelled)
}

fn describe(status: &Status) -> String {
    format!("process worker call: {status}")
}

fn decode_reply(reply: wire::Reply) -> Result<ProcessChanges, DbError> {
    match reply.outcome {
        Some(wire::reply::Outcome::Changes(changes)) => decode_changes(changes),
        Some(wire::reply::Outcome::Failure(failure)) => Err(DbError::Pipeline(format!(
            "process handler failed: {failure}"
        ))),
        None => Err(DbError::InvalidOperation(
            "process worker returned an empty reply".into(),
        )),
    }
}

fn validate_endpoint(endpoint: &str) -> Result<(), DbError> {
    if let Some(socket) = endpoint.strip_prefix("unix:") {
        if !cfg!(unix) {
            return Err(DbError::Unsupported(
                "a process worker behind a Unix socket needs a Unix system".into(),
            ));
        }
        // The transport takes what follows `unix://` for the path.
        if Path::new(socket).is_absolute() && !socket.starts_with("//") {
            return Ok(());
        }
    }
    let is_loopback = endpoint
        .strip_prefix("http://")
        .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
        .is_some_and(|address| address.ip().is_loopback());
    if is_loopback {
        return Ok(());
    }
    Err(DbError::Unsupported(format!(
        "process worker endpoint '{endpoint}' is neither unix: with an absolute path nor http:// \
         with a loopback address and port"
    )))
}
