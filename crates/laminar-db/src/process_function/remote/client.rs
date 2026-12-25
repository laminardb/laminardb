use std::sync::Arc;
use std::time::Duration;

use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request};

use super::codec::{decode_changes, encode_call};
use super::wire::{self, process_worker_client::ProcessWorkerClient};
use super::{manifest_sha256, max_message_bytes, MAX_IN_FLIGHT};
use crate::error::DbError;
use crate::process_function::{
    ProcessCall, ProcessChanges, ProcessFunctionDescriptor, ProcessRuntime,
};

/// Bounded gRPC/Arrow client. Clones share one connection.
/// Only explicit IP loopback endpoints are accepted by this development transport.
#[derive(Clone)]
pub struct RemoteProcessClient {
    worker: ProcessWorkerClient<Channel>,
    descriptor: Arc<ProcessFunctionDescriptor>,
    manifest_sha256: [u8; 32],
    max_in_flight: usize,
    timeout: Duration,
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

    /// Connect to a reference worker over an explicit loopback address.
    ///
    /// # Errors
    /// Rejects nonloopback/plaintext deployment, invalid bounds, or connection failure.
    pub async fn connect_loopback(
        endpoint: &str,
        descriptor: ProcessFunctionDescriptor,
        max_in_flight: usize,
        timeout: Duration,
    ) -> Result<Self, DbError> {
        let address = endpoint
            .strip_prefix("http://")
            .and_then(|value| value.parse::<std::net::SocketAddr>().ok())
            .filter(|address| address.ip().is_loopback())
            .ok_or_else(|| {
                DbError::Unsupported("process worker plaintext endpoint must be loopback".into())
            })?;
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
        let manifest_sha256 = manifest_sha256(&descriptor)?;
        let max_message_bytes = max_message_bytes(&descriptor);
        let uri = format!("http://{address}");
        let channel = Endpoint::from_shared(uri)
            .map_err(|error| DbError::Config(format!("process worker endpoint: {error}")))?
            .connect_timeout(timeout)
            .connect()
            .await
            .map_err(|error| DbError::Pipeline(format!("connect process worker: {error}")))?;
        Ok(Self {
            worker: ProcessWorkerClient::new(channel)
                .max_decoding_message_size(max_message_bytes)
                .max_encoding_message_size(max_message_bytes),
            descriptor: Arc::new(descriptor),
            manifest_sha256,
            max_in_flight,
            timeout,
        })
    }

    /// Run one call. The timeout includes the wait for a free slot of the worker.
    ///
    /// The caller still has to validate the changes, and to apply them under the ownership that it
    /// made the call with.
    ///
    /// # Errors
    /// [`DbError::Pipeline`] for a lost, slow or failing worker, which may answer the same call later.
    /// Any other error is a message that is malformed or above its size limit.
    pub async fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        let call = encode_call(call, self.manifest_sha256)?;
        let mut request = Request::new(call);
        request.set_timeout(self.timeout);
        let mut worker = self.worker.clone();
        let reply = tokio::time::timeout(self.timeout, worker.invoke(request))
            .await
            .map_err(|_| DbError::Pipeline("process worker call timed out".into()))?
            .map_err(|status| {
                let failure = format!("process worker call: {status}");
                match status.code() {
                    // The message is above its size limit.
                    Code::OutOfRange => DbError::InvalidOperation(failure),
                    _ => DbError::Pipeline(failure),
                }
            })?;
        match reply.into_inner().outcome {
            Some(wire::reply::Outcome::Changes(changes)) => decode_changes(changes),
            Some(wire::reply::Outcome::Failure(failure)) => Err(DbError::Pipeline(format!(
                "process handler failed: {failure}"
            ))),
            None => Err(DbError::InvalidOperation(
                "process worker returned an empty reply".into(),
            )),
        }
    }
}
