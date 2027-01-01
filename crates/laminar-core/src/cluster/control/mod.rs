//! Cluster control plane: leader election, assignment snapshots, and
//! barrier coordination.

pub mod barrier;
pub mod catalog_manifest;
pub mod controller;
pub mod leader;
pub mod leader_lease;
mod lease_deadline;
mod namespace_proof;
pub mod process_lease;
pub mod snapshot;
pub mod topology;

pub use crate::checkpoint::{
    CheckpointAssignmentAdoption, CheckpointAssignmentFence, CheckpointParticipant, LeaderProof,
    LeaderProofOwner,
};
pub use barrier::{
    BarrierAck, BarrierAckDisposition, BarrierAnnouncement, BarrierCoordinator, ClusterKv,
    InMemoryKv, Phase, QuorumOutcome, ACK_KEY, ANNOUNCEMENT_KEY,
};
#[cfg(feature = "cluster")]
pub use controller::{CheckpointPrepareObservation, PeriodicCheckpointHold};
pub use controller::{
    ClusterController, LocalProcessAuthorityEvidence, LocalProcessAuthorityEvidenceError,
    LocalProcessAuthorityIdentity, RecoverPhase, RecoveryAdmissionSnapshot, RecoveryAnnouncement,
    RecoveryControlError, RecoveryFault, RecoveryFaultDisposition, RecoveryFaultReportOutcome,
    RecoveryFaultRequest, RecoveryRound, RecoveryRoundId, RecoveryStoppedReport,
    ReleaseCommitStatus,
};
// Re-exported from `crate::checkpoint_decision` (lives outside the
// cluster gate because single-instance also relies on it for crash-safe
// 2PC). Callers that already qualify with `cluster::control::…` keep
// working.
pub use crate::checkpoint_decision::{CheckpointDecisionStore, DecisionError};
pub use catalog_manifest::{
    CatalogManifest, CatalogManifestEntry, CatalogManifestError, CatalogManifestRef,
    CatalogManifestStore, CatalogObjectKind, CatalogSealOutcome,
};
pub use leader::leader_of;
pub use leader_lease::{
    lease_grants_leadership, lease_grants_proof, AssignmentDrainDecision, AssignmentDrainVerdict,
    AssignmentRecoveryDecision, AuthorityAssignmentDecision, ClusterArtifactCleanupCursor,
    ClusterArtifactCleanupPhase, ClusterAttemptStatus, ClusterCheckpointAuthorityError,
    ClusterCommitHead, ClusterOutcomeInventory, ClusterOutcomeRetentionBoundary, HandoffCut,
    IndexedClusterCommit, LeaderCandidacy, LeaderLease, LeaderLeaseConfig, LeaderLeaseManager,
    LeaderLeaseObservation, LeaderLeaseOwner, LeaderLeaseStore, LeaseError, LeaseOutcome,
    RecordAssignmentDrainDecisionResult, RecordAssignmentRecoveryDecisionResult,
    SubscriptionReplayPin, SubscriptionReplayPinAcquire, SUBSCRIPTION_REPLAY_PIN_RENEW_INTERVAL,
};
pub use lease_deadline::LeaseDeadline;
pub use namespace_proof::{
    prove_shared_object_store_namespaces, NamespaceProofError, VerifiedClusterNamespaces,
    MAX_SHARED_NAMESPACE_PROOF_TIMEOUT,
};
pub use process_lease::{
    ProcessLease, ProcessLeaseAuthority, ProcessLeaseConfig, ProcessLeaseError, ProcessLeaseFence,
    ProcessLeaseManager, ProcessLeaseObservation, ProcessLeaseOutcome, ProcessLeaseStore,
};
pub use snapshot::{
    AssignmentSnapshot, AssignmentSnapshotRef, AssignmentSnapshotStore, RotateOutcome,
    SnapshotError,
};
pub use topology::{
    ClusterTopologyValidation, TopologyAbortReason, TopologyActivation, TopologyAdmissionPhase,
    TopologyAdmissionPlan, TopologyAdmissionStatus, TopologyBaseline, TopologyCatalogState,
    TopologyCheckpointCut, TopologyCommit, TopologyCompatibilityRef, TopologyCutCommit,
    TopologyError, TopologyInstallationReceipt, TopologyJournalUsage, TopologyMigrationRoot,
    TopologyMigrationRootBinding, TopologyMigrationRootRef, TopologyOperationId,
    TopologyParticipantCertificate, TopologyPlanRef, TopologyPreparation, TopologyPreservedObject,
    TopologyRecoveryBinding, TopologyRecoveryCut, TopologyRecoveryInput, TopologyRelease,
    TopologyRestoreInput, TopologySourceInitialization, TopologySubscriptionRoot,
    TopologyTargetPreparationReceipt, TopologyVersion, TopologyWithdrawal, MAX_TOPOLOGY_OPERATIONS,
    MAX_TOPOLOGY_ROOT_MANIFEST_BYTES, MAX_TOPOLOGY_SOURCE_CHANNELS,
    TOPOLOGY_COMMIT_PROTOCOL_VERSION, TOPOLOGY_INSTALLATION_PROTOCOL_VERSION,
    TOPOLOGY_PREPARATION_PROTOCOL_VERSION, TOPOLOGY_PROTOCOL_VERSION,
    TOPOLOGY_RECOVERY_PROTOCOL_VERSION, TOPOLOGY_SUBMISSION_PROTOCOL_VERSION,
    TOPOLOGY_TARGET_PREPARATION_PROTOCOL_VERSION,
};

#[cfg(feature = "cluster")]
pub mod chitchat_kv;
#[cfg(feature = "cluster")]
pub use chitchat_kv::ChitchatKv;

#[cfg(feature = "cluster")]
pub mod tls;
#[cfg(feature = "cluster")]
pub use tls::{claim_cluster_plaintext, set_cluster_tls, ClusterTls};
