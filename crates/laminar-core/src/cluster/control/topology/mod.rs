//! Control-path identities for versioned cluster catalogs.
//!
//! The catalog seal records topology one. Runtime migrations must still establish a checkpoint
//! cut, validate state mappings and commit coordinated release.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{CatalogManifestError, CatalogManifestRef, LeaseError};
use crate::error_codes;

mod activation;
mod admission;
mod checkpoint_continuity;
mod commit;
mod compatibility;
mod migration_root;
mod preparation;
mod recovery;
mod restore;
mod source_initialization;
mod target_preparation;
pub use activation::{
    TopologyActivation, TopologyInstallationReceipt, TopologyRelease,
    TOPOLOGY_INSTALLATION_PROTOCOL_VERSION,
};
pub(crate) use admission::MAX_TOPOLOGY_PLAN_BYTES;
pub use admission::{
    TopologyAbortReason, TopologyAdmissionPhase, TopologyAdmissionPlan, TopologyAdmissionStatus,
    TopologyCheckpointCut, TopologyCutCommit, TopologyJournalUsage, TopologyPlanRef,
    TopologyWithdrawal, MAX_TOPOLOGY_OPERATIONS,
};
pub use commit::{TopologyCommit, TOPOLOGY_COMMIT_PROTOCOL_VERSION};
pub(super) use compatibility::is_digest;
pub use compatibility::{
    ClusterTopologyObjectPlan, ClusterTopologyObjectTransition, ClusterTopologyValidation,
    TopologyActivationRequirement, TopologyCompatibilityRef, TopologyInitialization,
    TopologyValidationScope,
};
pub(crate) use migration_root::MAX_TOPOLOGY_ROOT_BYTES;
pub use migration_root::{
    TopologyMigrationRoot, TopologyMigrationRootBinding, TopologyMigrationRootRef,
    TopologyPreservedObject, TopologySubscriptionRoot, MAX_TOPOLOGY_ROOT_MANIFEST_BYTES,
};
pub use preparation::{
    TopologyParticipantCertificate, TopologyPreparation, TOPOLOGY_PREPARATION_PROTOCOL_VERSION,
    TOPOLOGY_SUBMISSION_PROTOCOL_VERSION,
};
pub use recovery::{
    TopologyRecoveryBinding, TopologyRecoveryCut, TopologyRecoveryInput,
    TOPOLOGY_RECOVERY_PROTOCOL_VERSION,
};
pub use restore::TopologyRestoreInput;
pub use source_initialization::{TopologySourceInitialization, MAX_TOPOLOGY_SOURCE_CHANNELS};
pub use target_preparation::{
    TopologyTargetPreparationReceipt, TOPOLOGY_TARGET_PREPARATION_PROTOCOL_VERSION,
};

/// Version of the topology baseline protocol understood by this binary.
pub const TOPOLOGY_PROTOCOL_VERSION: u16 = 1;

/// Logical topology version, independent of catalog/checkpoint serialization versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TopologyVersion(NonZeroU64);

impl TopologyVersion {
    /// The sealed bootstrap inventory is topology one.
    pub const BASELINE: Self = Self(NonZeroU64::MIN);

    /// Construct a nonzero logical version.
    ///
    /// # Errors
    /// Zero never identifies a topology.
    pub fn new(value: u64) -> Result<Self, TopologyError> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or_else(|| TopologyError::Invalid("topology version must be nonzero".into()))
    }

    /// Numeric logical version.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Allocate the exact successor without wrapping.
    ///
    /// # Errors
    /// Fails when the topology version domain is exhausted.
    pub fn successor(self) -> Result<Self, TopologyError> {
        self.get()
            .checked_add(1)
            .ok_or_else(|| TopologyError::Invalid("topology version exhausted".into()))
            .and_then(Self::new)
    }
}

/// Durable request identity for a topology operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "Uuid")]
pub struct TopologyOperationId(Uuid);

impl TryFrom<Uuid> for TopologyOperationId {
    type Error = TopologyError;

    fn try_from(value: Uuid) -> Result<Self, Self::Error> {
        if value.is_nil() {
            return Err(TopologyError::Invalid(
                "topology operation identity must be nonzero".into(),
            ));
        }
        Ok(Self(value))
    }
}

impl TopologyOperationId {
    /// UUID supplied by the request owner and reused on every retry.
    #[must_use]
    pub const fn get(self) -> Uuid {
        self.0
    }
}

/// Immutable identity of the sealed bootstrap inventory.
///
/// This record always represents the original topology one. Later Commit decisions carry the
/// current catalog separately, retaining this exact baseline and all historical identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopologyBaseline {
    /// Protocol the reading binary must understand.
    pub protocol_version: u16,
    /// Baseline version, always one.
    pub topology_version: TopologyVersion,
    /// Sealed manifest reference; bytes, hash and object generations are never rewritten.
    pub manifest: CatalogManifestRef,
    /// Checkpoint/control deployment identity.
    pub deployment_id: String,
    /// Identity of the request that wrote this baseline.
    pub operation_id: TopologyOperationId,
    /// The exact shared authority append that admitted this baseline.
    pub authority_sequence: u64,
}

impl TopologyBaseline {
    pub(super) fn validate(&self) -> Result<(), TopologyError> {
        if self.protocol_version != TOPOLOGY_PROTOCOL_VERSION {
            return Err(TopologyError::Protocol(format!(
                "unsupported topology protocol {}",
                self.protocol_version
            )));
        }
        if self.topology_version != TopologyVersion::BASELINE || self.authority_sequence == 0 {
            return Err(TopologyError::Invalid(
                "the topology baseline must bind topology one to a nonzero authority sequence"
                    .into(),
            ));
        }
        let deployment = Uuid::parse_str(&self.deployment_id)
            .map_err(|_| TopologyError::Invalid("invalid topology deployment identity".into()))?;
        if deployment.is_nil() || deployment.to_string() != self.deployment_id {
            return Err(TopologyError::Invalid(
                "topology deployment identity must be a canonical nonzero UUID".into(),
            ));
        }
        self.manifest.validate()?;
        Ok(())
    }
}

/// Durable catalog state; missing version metadata is never an implicit current version.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TopologyCatalogState {
    /// No catalog inventory has been sealed.
    Uninitialized,
    /// Sealed inventory and its topology baseline. Runtime activation is separate evidence.
    Versioned {
        /// Durable baseline identity.
        baseline: TopologyBaseline,
        /// Latest irreversible catalog decision, absent while topology one remains committed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        committed: Option<TopologyCommit>,
    },
}

impl TopologyCatalogState {
    /// Current committed logical version; local installation and Release are separate evidence.
    #[must_use]
    pub fn committed_version(&self) -> Option<TopologyVersion> {
        match self {
            Self::Versioned {
                baseline,
                committed,
            } => Some(
                committed
                    .as_ref()
                    .map_or(baseline.topology_version, |commit| commit.topology_version),
            ),
            Self::Uninitialized => None,
        }
    }
}

/// Typed, stable control-path failures. No error authorizes a topology or state fallback.
#[derive(Debug, thiserror::Error)]
pub enum TopologyError {
    /// Shared authority I/O or validation failed.
    #[error("[{code}] topology authority: {0}", code = error_codes::TOPOLOGY_AUTHORITY_FAILED)]
    Authority(#[from] LeaseError),
    /// Catalog content failed validation.
    #[error("[{code}] topology catalog: {0}", code = error_codes::TOPOLOGY_INVALID)]
    Catalog(CatalogManifestError),
    /// Malformed proposal, durable state or exhausted identity domain.
    #[error("[{code}] invalid topology evidence: {0}", code = error_codes::TOPOLOGY_INVALID)]
    Invalid(String),
    /// Expected parent/reference/deployment does not match durable authority.
    #[error("[{code}] topology parent conflict: {0}", code = error_codes::TOPOLOGY_PARENT_CONFLICT)]
    Conflict(String),
    /// Supplied leader proof is stale.
    #[error("[{code}] topology operation was fenced by current leader authority", code = error_codes::TOPOLOGY_FENCED)]
    Fenced,
    /// A required protocol/storage capability is not available.
    #[error("[{code}] topology protocol unavailable: {0}", code = error_codes::TOPOLOGY_PROTOCOL_UNSUPPORTED)]
    Protocol(String),
    /// The bounded CAS/deadline budget was exhausted; authoritative status must be reread.
    #[error("[{code}] topology authority is contended or its outcome is uncertain; reread status and retry the same operation identity", code = error_codes::TOPOLOGY_AUTHORITY_CONTENDED)]
    Contended,
    /// A status read exceeded its control-path deadline.
    #[error("[{code}] topology status read exceeded its 15 second deadline; retry this read", code = error_codes::TOPOLOGY_AUTHORITY_CONTENDED)]
    ReadTimedOut,
    /// A candidate requires an unsupported semantic transformation or execution contract.
    #[error("[{code}] unsupported topology change: {0}", code = error_codes::TOPOLOGY_CHANGE_UNSUPPORTED)]
    Unsupported(String),
    /// Another bounded local candidate compilation owns this process's planning slot.
    #[error("[{code}] topology validation is busy on this process; retry validation", code = error_codes::TOPOLOGY_AUTHORITY_CONTENDED)]
    PlanningBusy,
    /// Local validation exceeded its bounded control-path budget without admitting an operation.
    #[error("[{code}] topology validation exceeded its 30 second deadline; no operation was admitted", code = error_codes::TOPOLOGY_AUTHORITY_CONTENDED)]
    PlanningTimedOut,
}

impl From<CatalogManifestError> for TopologyError {
    fn from(error: CatalogManifestError) -> Self {
        match error {
            CatalogManifestError::Authority(error) => Self::Authority(error),
            error => Self::Catalog(error),
        }
    }
}

impl TopologyError {
    /// Stable registry code for this typed failure.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Authority(_) => error_codes::TOPOLOGY_AUTHORITY_FAILED,
            Self::Catalog(_) | Self::Invalid(_) => error_codes::TOPOLOGY_INVALID,
            Self::Conflict(_) => error_codes::TOPOLOGY_PARENT_CONFLICT,
            Self::Fenced => error_codes::TOPOLOGY_FENCED,
            Self::Protocol(_) => error_codes::TOPOLOGY_PROTOCOL_UNSUPPORTED,
            Self::Unsupported(_) => error_codes::TOPOLOGY_CHANGE_UNSUPPORTED,
            Self::Contended | Self::ReadTimedOut | Self::PlanningBusy | Self::PlanningTimedOut => {
                error_codes::TOPOLOGY_AUTHORITY_CONTENDED
            }
        }
    }

    /// The bounded step a deadline error ran out of time in. These errors share the contended
    /// code, but unlike [`Self::Contended`] their outcome is certain, so a peer that relays one
    /// names it for [`Self::from_exceeded_deadline`].
    #[must_use]
    pub const fn exceeded_deadline(&self) -> Option<&'static str> {
        match self {
            Self::PlanningTimedOut => Some(VALIDATION_DEADLINE),
            Self::ReadTimedOut => Some(STATUS_READ_DEADLINE),
            Self::Authority(_)
            | Self::Catalog(_)
            | Self::Invalid(_)
            | Self::Conflict(_)
            | Self::Fenced
            | Self::Protocol(_)
            | Self::Contended
            | Self::Unsupported(_)
            | Self::PlanningBusy => None,
        }
    }

    /// The deadline error a peer named with [`Self::exceeded_deadline`].
    #[must_use]
    pub fn from_exceeded_deadline(deadline: &str) -> Option<Self> {
        match deadline {
            VALIDATION_DEADLINE => Some(Self::PlanningTimedOut),
            STATUS_READ_DEADLINE => Some(Self::ReadTimedOut),
            _ => None,
        }
    }
}

const VALIDATION_DEADLINE: &str = "validation";
const STATUS_READ_DEADLINE: &str = "status_read";

#[cfg(test)]
mod tests;
