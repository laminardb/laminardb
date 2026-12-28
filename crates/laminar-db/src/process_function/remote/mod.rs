//! Bounded Arrow IPC over a versioned gRPC service.
//!
//! Each cluster node has a worker of its own on the same machine: a process that it starts itself, or
//! one behind a Unix socket. A worker on another machine is not supported.

use sha2::{Digest, Sha256};

use super::schema::null_row_bytes;
use super::ProcessFunctionDescriptor;
use crate::error::DbError;

mod client;
mod codec;
mod local_python;
mod metrics;
mod worker;

#[cfg(test)]
mod tests;

pub use client::RemoteProcessClient;
pub use local_python::{read_manifest, LocalPythonWorker, LocalPythonWorkerConfig};
pub(crate) use metrics::CallMetrics;
pub use worker::RustReferenceWorker;

#[allow(clippy::doc_markdown, clippy::default_trait_access)] // Generated tonic stubs.
pub(crate) mod wire {
    tonic::include_proto!("laminar.process.v2");
}

const MAX_IN_FLIGHT: usize = 32;

/// Bound of one gRPC message: all that the limits allow a call to carry, with one row of state for
/// each key.
fn max_message_bytes(descriptor: &ProcessFunctionDescriptor) -> usize {
    /// Arrow metadata and padding of one batch with up to 256 columns.
    const BATCH_OVERHEAD: usize = 512 * 1024;
    /// Positions and timer changes.
    const ROW_OVERHEAD: usize = 1024;
    /// The varint that names the activation of an output row.
    const ACTIVATION_BYTES: usize = 5;
    let limits = &descriptor.limits;
    let batches = 2 + descriptor.named_outputs.len();
    let row_overhead = ROW_OVERHEAD + null_row_bytes(&descriptor.state_schema);
    limits
        .max_input_bytes
        .max(limits.max_output_bytes)
        .saturating_add(limits.max_state_bytes)
        .saturating_add(limits.max_batch_rows.saturating_mul(row_overhead))
        .saturating_add(limits.max_output_rows.saturating_mul(ACTIVATION_BYTES))
        .saturating_add(BATCH_OVERHEAD * batches)
        .min(i32::MAX as usize)
}

fn manifest_sha256(descriptor: &ProcessFunctionDescriptor) -> Result<[u8; 32], DbError> {
    Ok(Sha256::digest(descriptor.to_manifest_json()?).into())
}
