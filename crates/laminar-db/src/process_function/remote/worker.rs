use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::codec::{decode_call, encode_changes};
use super::wire::{self, process_worker_server::ProcessWorkerServer};
use super::{manifest_sha256, max_message_bytes, MAX_IN_FLIGHT};
use crate::error::DbError;
use crate::process_function::{NativeProcessFunction, ProcessFunctionDescriptor, ProcessRuntime};

/// Rust reference implementation of the worker protocol. It keeps no state of its own.
#[derive(Clone)]
pub struct RustReferenceWorker {
    descriptor: Arc<ProcessFunctionDescriptor>,
    manifest_sha256: [u8; 32],
    handler: Arc<dyn NativeProcessFunction>,
    credits: Arc<Semaphore>,
}

impl RustReferenceWorker {
    /// Build a worker for a remote Rust descriptor and a bounded number of concurrent calls.
    ///
    /// # Errors
    /// Rejects incompatible descriptors and zero concurrency.
    pub fn new(
        descriptor: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
        max_in_flight: usize,
    ) -> Result<Self, DbError> {
        if descriptor.runtime != ProcessRuntime::RemoteRust
            || max_in_flight == 0
            || max_in_flight > MAX_IN_FLIGHT
        {
            return Err(DbError::InvalidOperation(
                "reference worker requires remote Rust and 1..=32 concurrent calls".into(),
            ));
        }
        Ok(Self {
            manifest_sha256: manifest_sha256(&descriptor)?,
            descriptor: Arc::new(descriptor),
            handler,
            credits: Arc::new(Semaphore::new(max_in_flight)),
        })
    }

    #[allow(clippy::result_large_err)] // The error of the generated service.
    fn require_manifest(&self, manifest_sha256: &[u8]) -> Result<(), Status> {
        if manifest_sha256 == self.manifest_sha256 {
            return Ok(());
        }
        Err(Status::failed_precondition(
            "the host and the worker have different manifests",
        ))
    }

    /// Serve an already bound loopback listener until shutdown. TLS and authentication are
    /// required before a nonlocal endpoint is admitted.
    ///
    /// # Errors
    /// Returns a transport error or rejects a listener bound to a nonloopback address.
    pub async fn serve_loopback(
        self,
        listener: TcpListener,
        shutdown: CancellationToken,
    ) -> Result<(), DbError> {
        let address = listener
            .local_addr()
            .map_err(|error| DbError::Pipeline(format!("worker listener address: {error}")))?;
        if !address.ip().is_loopback() {
            return Err(DbError::Unsupported(
                "process reference worker only accepts a loopback listener".into(),
            ));
        }
        let max_message_bytes = max_message_bytes(&self.descriptor);
        tonic::transport::Server::builder()
            .add_service(
                ProcessWorkerServer::new(self)
                    .max_decoding_message_size(max_message_bytes)
                    .max_encoding_message_size(max_message_bytes),
            )
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown.cancelled())
            .await
            .map_err(|error| DbError::Pipeline(format!("process worker server: {error}")))
    }
}

#[tonic::async_trait]
impl wire::process_worker_server::ProcessWorker for RustReferenceWorker {
    async fn check(
        &self,
        request: Request<wire::CheckRequest>,
    ) -> Result<Response<wire::CheckReply>, Status> {
        self.require_manifest(&request.get_ref().manifest_sha256)?;
        Ok(Response::new(wire::CheckReply {}))
    }

    async fn invoke(&self, request: Request<wire::Call>) -> Result<Response<wire::Reply>, Status> {
        let call = request.into_inner();
        self.require_manifest(&call.manifest_sha256)?;
        let call = decode_call(call, &self.descriptor)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let permit = Arc::clone(&self.credits)
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("process worker is closed"))?;
        let handler = Arc::clone(&self.handler);
        // A cancelled call can leave its handler running. The task owns the permit, so
        // cancellation cannot oversubscribe the worker.
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            handler.invoke(&call)
        })
        .await
        .map_err(|error| Status::internal(format!("process handler task failed: {error}")))?;
        let outcome = result.and_then(encode_changes).map_or_else(
            |error| wire::reply::Outcome::Failure(error.to_string()),
            wire::reply::Outcome::Changes,
        );
        Ok(Response::new(wire::Reply {
            outcome: Some(outcome),
        }))
    }
}
