//! Finished topology changes leave the authority record, which every append rewrites whole.

use std::collections::BTreeMap;

use object_store::path::Path as OsPath;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::topology_admission::CONTROL_TIMEOUT;
use super::topology_audit::read_roster;
use super::{
    encode_authority_record, LeaderAuthorityRecord, LeaderLeaseStore, LeaseError,
    AUTHORITY_RECORD_CAPACITY, TOPOLOGY_HISTORY_RECORD_VERSION,
};
use crate::checkpoint::CheckpointAssignmentFence;
use crate::cluster::control::topology::{
    is_digest, ClusterTopologyObjectTransition, TopologyAdmissionStatus, TopologyError,
    TopologyOperationId, MAX_TOPOLOGY_OPERATIONS,
};
use crate::cluster::control::{CatalogManifestRef, TopologyVersion};

/// A trim starts at either bound and stops below both, so it runs once in many changes.
const TRIM_START_OPERATIONS: usize = MAX_TOPOLOGY_OPERATIONS / 2;
const TRIM_START_BYTES: usize = 96 * 1024;
const TRIM_STOP_OPERATIONS: usize = TRIM_START_OPERATIONS / 2;
const TRIM_STOP_BYTES: usize = TRIM_START_BYTES / 2;

/// Largest encoding of one change from admission to its last receipt.
const TOPOLOGY_OPERATION_FIXED_BYTES: u64 = 4 * 1024;
const TOPOLOGY_OPERATION_PARTICIPANT_BYTES: u64 = 1280;

fn topology_operation_bytes(participants: usize) -> u64 {
    TOPOLOGY_OPERATION_FIXED_BYTES + TOPOLOGY_OPERATION_PARTICIPANT_BYTES * participants as u64
}

const RETIRED_NAMES_PREFIX: &str = "control/topology-retired-names/v1/";
const MAX_RETIRED_NAMES_BYTES: u64 = 4 * 1024 * 1024;

/// What later records still need from the changes a trim removed from the journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TopologyHistory {
    /// Topology that the newest forgotten commit installed, and the append that committed it. The
    /// first journaled commit continues from it.
    pub(super) topology_version: TopologyVersion,
    pub(super) manifest: CatalogManifestRef,
    pub(super) authority_sequence: u64,
    /// First epoch after that commit's cut. Nothing maps an older checkpoint to a later topology.
    pub(super) replay_before_epoch: u64,
    /// Last incarnation of every name the forgotten commits retired.
    retired_names: RetiredNamesRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredNamesRef {
    sha256: String,
    encoded_len: u64,
}

impl RetiredNamesRef {
    fn path(&self) -> OsPath {
        OsPath::from(format!("{RETIRED_NAMES_PREFIX}{}.json", self.sha256))
    }
}

impl TopologyHistory {
    /// History that ends at `operation`, or `None` when it committed nothing.
    fn ending_at(
        operation: &TopologyAdmissionStatus,
        retired_names: RetiredNamesRef,
    ) -> Option<Self> {
        let commit = operation.commit.as_ref()?;
        let cut = operation.committed_cut()?;
        Some(Self {
            topology_version: commit.topology_version,
            manifest: commit.manifest.clone(),
            authority_sequence: commit.authority_sequence,
            replay_before_epoch: cut.checkpoint.epoch.saturating_add(1),
            retired_names,
        })
    }
}

impl LeaderAuthorityRecord {
    pub(super) fn validate_topology_history(&self) -> Result<(), LeaseError> {
        let Some(history) = &self.topology_history else {
            return Ok(());
        };
        if self.version < TOPOLOGY_HISTORY_RECORD_VERSION
            || self.committed_topology_operation().is_none()
            || self
                .topology_baseline
                .as_ref()
                .is_none_or(|baseline| history.authority_sequence <= baseline.authority_sequence)
            || history.replay_before_epoch < 2
            || !is_digest(&history.retired_names.sha256)
            || history.retired_names.encoded_len == 0
            || history.retired_names.encoded_len > MAX_RETIRED_NAMES_BYTES
        {
            return Err(LeaseError::Invalid(
                "topology history does not precede the retained commits".into(),
            ));
        }
        Ok(())
    }

    /// Oldest finished changes past the trim bounds, or that leave no room for a change on
    /// `room_for` nodes. The newest commit stays, since startup and recovery restore from it, and a
    /// change in preparation keeps the journal as it is.
    fn forgettable_topology_operations(
        &self,
        room_for: Option<usize>,
    ) -> Result<Vec<TopologyOperationId>, LeaseError> {
        let mut forgotten = Vec::new();
        let operations = &self.topology_operations;
        if operations.iter().any(TopologyAdmissionStatus::is_preparing) {
            return Ok(forgotten);
        }
        let sizes = operations
            .iter()
            .map(|operation| serde_json::to_vec(operation).map(|encoded| encoded.len()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut count = operations.len();
        let mut bytes = sizes.iter().sum::<usize>();
        let room_bytes = match room_for {
            Some(participants) => {
                let excess = self.topology_change_excess(participants)?;
                bytes.saturating_sub(usize::try_from(excess).unwrap_or(usize::MAX))
            }
            None => bytes,
        };
        if count < TRIM_START_OPERATIONS && bytes < TRIM_START_BYTES && bytes <= room_bytes {
            return Ok(forgotten);
        }
        let stop_bytes = TRIM_STOP_BYTES.min(room_bytes);
        let newest_commit = self.committed_topology_operation();
        for (operation, size) in operations.iter().zip(sizes) {
            if count <= TRIM_STOP_OPERATIONS && bytes <= stop_bytes {
                break;
            }
            if operation.blocks_admission() || newest_commit == Some(operation) {
                continue;
            }
            forgotten.push(operation.operation_id);
            count -= 1;
            bytes -= size;
        }
        Ok(forgotten)
    }

    pub(super) fn reaches_topology_trim_bound(&self) -> bool {
        self.forgettable_topology_operations(None)
            .map_or(true, |forgotten| !forgotten.is_empty())
    }

    /// A trim removes finished changes and records the newest removed commit, and nothing else.
    pub(super) fn validate_topology_trim(&self, next: &Self) -> Result<(), LeaseError> {
        let (retained, forgotten): (Vec<_>, Vec<_>) = self
            .topology_operations
            .iter()
            .cloned()
            .partition(|operation| next.topology_operations.contains(operation));
        let newest_forgotten = forgotten
            .iter()
            .rev()
            .find(|operation| operation.commit.is_some());
        let history_matches = match (newest_forgotten, &next.topology_history) {
            (None, history) => *history == self.topology_history,
            (Some(operation), Some(history)) => {
                TopologyHistory::ending_at(operation, history.retired_names.clone()).as_ref()
                    == Some(history.as_ref())
            }
            (Some(_), None) => false,
        };
        let mut expected = self.preserve_with_lease(next.lease.clone());
        expected.version = self.version.max(TOPOLOGY_HISTORY_RECORD_VERSION);
        expected.topology_history.clone_from(&next.topology_history);
        expected.topology_operations = retained;
        if !history_matches
            || forgotten.is_empty()
            || forgotten
                .iter()
                .any(TopologyAdmissionStatus::blocks_admission)
            || self.committed_topology_operation() != next.committed_topology_operation()
            || self.lease.proof() != next.lease.proof()
            || *next != expected
        {
            return Err(LeaseError::Invalid(
                "a trim may only forget finished topology changes before the newest commit".into(),
            ));
        }
        Ok(())
    }

    /// Bytes a change on `participants` nodes could need beyond the record's capacity.
    fn topology_change_excess(&self, participants: usize) -> Result<u64, LeaseError> {
        let used = encode_authority_record(self)?.len() as u64;
        Ok((used + topology_operation_bytes(participants))
            .saturating_sub(AUTHORITY_RECORD_CAPACITY))
    }

    /// Reject a change whose receipts could outgrow the record.
    pub(super) fn require_topology_operation_capacity(
        &self,
        participants: usize,
    ) -> Result<(), TopologyError> {
        let excess = self.topology_change_excess(participants)?;
        let changes = self.topology_operations.len();
        if changes >= MAX_TOPOLOGY_OPERATIONS || excess > 0 {
            return Err(TopologyError::Conflict(format!(
                "the authority record has no room for another topology change on {participants} nodes: it keeps {changes} changes, and the change could need {excess} bytes more than its {AUTHORITY_RECORD_CAPACITY} bytes allow"
            )));
        }
        Ok(())
    }
}

impl LeaderLeaseStore {
    /// Trim the journal before pruning the records it retains. Failing leaves it as it was, and
    /// the next append tries again.
    pub(super) async fn trim_topology_journal(&self) {
        match tokio::time::timeout(CONTROL_TIMEOUT, self.forget_topology_operations(None)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => tracing::warn!(%error, "topology journal trim failed"),
            Err(_) => tracing::warn!(timeout = ?CONTROL_TIMEOUT, "topology journal trim timed out"),
        }
    }

    /// Refuse a change the record has no room for. Forgetting finished changes may make room, and
    /// the change is then retried as contended.
    pub(super) async fn require_topology_change_room(
        &self,
        current: &LeaderAuthorityRecord,
        assignment: &CheckpointAssignmentFence,
    ) -> Result<(), TopologyError> {
        let participants = assignment.participants.len();
        let Err(error) = current.require_topology_operation_capacity(participants) else {
            return Ok(());
        };
        // Boxed so the rare trim does not grow the admission future every change polls.
        if Box::pin(self.forget_topology_operations(Some(participants))).await? {
            return Err(TopologyError::Contended);
        }
        Err(error)
    }

    /// Forget the oldest finished changes once the journal reaches a trim bound, or leaves no room
    /// for a change on `room_for` nodes, and report whether any were. Any process may do it: the
    /// append keeps the current lease and is valid only as an exact trim of its predecessor. It
    /// does not wait for checkpoint cleanup, which a stopped cluster cannot run.
    pub(super) async fn forget_topology_operations(
        &self,
        room_for: Option<usize>,
    ) -> Result<bool, TopologyError> {
        let Some(head) = self.load_record().await? else {
            return Ok(false);
        };
        let forgotten = head.forgettable_topology_operations(room_for)?;
        if forgotten.is_empty() {
            return Ok(false);
        }
        let commits = head
            .topology_operations
            .iter()
            .filter(|operation| {
                operation.commit.is_some() && forgotten.contains(&operation.operation_id)
            })
            .collect::<Vec<_>>();
        let history = match commits.last() {
            None => head.topology_history.clone(),
            Some(newest) => {
                let names = self.retired_names_through(&head, &commits).await?;
                let retired_names = self.store_retired_names(&names).await?;
                TopologyHistory::ending_at(newest, retired_names).map(Box::new)
            }
        };
        let trimmed = self
            .append_audited_transition(&head, |next, _| {
                next.version = next.version.max(TOPOLOGY_HISTORY_RECORD_VERSION);
                next.topology_history.clone_from(&history);
                next.topology_operations
                    .retain(|operation| !forgotten.contains(&operation.operation_id));
                Ok::<_, TopologyError>(())
            })
            .await?;
        if let Some(trimmed) = trimmed {
            tracing::info!(
                forgotten = forgotten.len(),
                retained = trimmed.topology_operations.len(),
                "trimmed finished topology changes from the authority record"
            );
        }
        Ok(true)
    }

    /// Last retired incarnation of each name, from the forgotten and the journaled commits.
    pub(super) async fn retired_names_from(
        &self,
        head: &LeaderAuthorityRecord,
    ) -> Result<BTreeMap<String, u64>, TopologyError> {
        let commits = head
            .topology_operations
            .iter()
            .filter(|operation| operation.commit.is_some())
            .collect::<Vec<_>>();
        self.retired_names_through(head, &commits).await
    }

    /// Last retired incarnation of each name, from the forgotten commits and `commits`.
    async fn retired_names_through(
        &self,
        head: &LeaderAuthorityRecord,
        commits: &[&TopologyAdmissionStatus],
    ) -> Result<BTreeMap<String, u64>, TopologyError> {
        let mut names = self.forgotten_retired_names(head).await?;
        let descriptors = read_roster(commits.iter().copied().map(|operation| async move {
            let plan = self.load_topology_plan(&operation.plan).await?;
            let reference = plan.compatibility.as_ref().ok_or_else(|| {
                TopologyError::Protocol("committed topology has no compatibility mapping".into())
            })?;
            self.load_topology_compatibility(reference).await
        }))
        .await?;
        for object in descriptors
            .into_iter()
            .flat_map(|descriptor| descriptor.objects)
            .filter(|object| object.transition == ClusterTopologyObjectTransition::Remove)
        {
            let generation = names.entry(object.name).or_default();
            *generation = (*generation).max(object.catalog_generation);
        }
        Ok(names)
    }

    async fn forgotten_retired_names(
        &self,
        head: &LeaderAuthorityRecord,
    ) -> Result<BTreeMap<String, u64>, TopologyError> {
        let Some(history) = &head.topology_history else {
            return Ok(BTreeMap::new());
        };
        let reference = &history.retired_names;
        let bytes = self
            .read_admission_blob(&reference.path(), reference.encoded_len)
            .await?;
        if format!("{:x}", Sha256::digest(&bytes)) != reference.sha256 {
            return Err(TopologyError::Invalid(
                "retired names differ from their immutable reference".into(),
            ));
        }
        serde_json::from_slice(&bytes).map_err(|error| TopologyError::Invalid(error.to_string()))
    }

    async fn store_retired_names(
        &self,
        names: &BTreeMap<String, u64>,
    ) -> Result<RetiredNamesRef, TopologyError> {
        let bytes =
            serde_json::to_vec(names).map_err(|error| TopologyError::Invalid(error.to_string()))?;
        let reference = RetiredNamesRef {
            sha256: format!("{:x}", Sha256::digest(&bytes)),
            encoded_len: bytes.len() as u64,
        };
        self.stage_admission_blob(&reference.path(), &bytes).await?;
        Ok(reference)
    }
}
