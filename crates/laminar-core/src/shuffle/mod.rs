//! Cross-instance shuffle over Tonic gRPC client-streaming: one
//! client-streaming call per peer pair carrying [`ShuffleMessage`] frames.
//! Backpressure is the HTTP/2 flow-control window plus the bounded crossfire
//! inbound queue on the consuming side. The real transport is compiled under
//! `cluster`; the default build keeps a networking-free shim.

pub mod message;
pub mod routing;
mod topology;
pub mod transport;

pub use topology::ShuffleTopologyFence;

pub use message::ShuffleMessage;
pub use routing::{
    logical_batch_bytes, route_by_owner, route_checkpointed_batch, row_vnodes, CheckpointRoutePlan,
    LocalRoute, OwnerRoutePlan, RemoteRoute, ShuffleRoutingError, ROUTE_MAX_BATCH_BYTES,
    ROUTE_MAX_BATCH_ROWS, ROUTE_TARGET_BATCH_BYTES,
};
pub use transport::{
    is_scope_cancelled, ReceivedBatch, ReceivedFrontierCut, ReceivedShuffle, ShuffleBatchAdmission,
    ShufflePeerId, ShuffleReceiver, ShuffleSender,
};
#[cfg(feature = "cluster")]
pub use transport::{
    is_shuffle_send_stalled, shuffle_send_may_have_been_admitted, ShufflePeerFlow, SHUFFLE_ADDR_KEY,
};

/// Data bytes a node's shuffle endpoints hold in each direction, summed over its peers.
#[cfg(feature = "cluster")]
pub const SHUFFLE_NODE_BUDGET_BYTES: usize = 128 * 1024 * 1024;
