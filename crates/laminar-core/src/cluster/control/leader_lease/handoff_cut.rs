//! The committed state an assignment successor starts from.

use serde::{Deserialize, Serialize};

use super::LeaseError;
use crate::checkpoint::CommittedCheckpointRef;

/// Committed state that a successor assignment starts from.
///
/// Serialized as the checkpoint reference, or `null` for genesis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HandoffCut {
    /// The cluster's latest committed checkpoint.
    Checkpoint(CommittedCheckpointRef),
    /// The cluster never committed a checkpoint, so every owner starts without state.
    Genesis,
}

impl HandoffCut {
    /// The committed checkpoint, or `None` for genesis.
    #[must_use]
    pub const fn checkpoint(&self) -> Option<&CommittedCheckpointRef> {
        match self {
            Self::Checkpoint(checkpoint) => Some(checkpoint),
            Self::Genesis => None,
        }
    }

    pub(super) fn validate(&self) -> Result<(), LeaseError> {
        self.checkpoint()
            .map_or(Ok(()), CommittedCheckpointRef::validate)
            .map_err(LeaseError::Invalid)
    }
}

impl From<CommittedCheckpointRef> for HandoffCut {
    fn from(checkpoint: CommittedCheckpointRef) -> Self {
        Self::Checkpoint(checkpoint)
    }
}
