//! Recorded changes of a local pipeline's identity at one committed cut.
//!
//! A local topology migration continues the parent pipeline's latest committed cut under the
//! target pipeline's identity. Only the edge from the target's first commit to that cut may join
//! two identities, and only when a crossing names both, the cut, the deployment and how the
//! source inventory changes. Every other identity change still breaks continuity.

use serde::{Deserialize, Serialize};

use super::{CheckpointScope, CommittedCheckpointIndex, CommittedCheckpointRef, PipelineIdentity};

/// The committed cut a local topology migration started from and the pipeline that continues it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineIdentityCrossing {
    /// The parent pipeline's latest committed cut when the migration was recorded.
    pub parent_cut: CommittedCheckpointRef,
    /// Identity the parent cut is bound to.
    pub parent_pipeline: PipelineIdentity,
    /// Identity of the pipeline that continues from the parent cut.
    pub target_pipeline: PipelineIdentity,
    /// Deployment owning both pipelines' cuts.
    pub deployment_id: String,
    /// The parent cut's source names, sorted.
    pub parent_source_names: Vec<String>,
    /// The target pipeline's source names, sorted.
    pub target_source_names: Vec<String>,
}

impl PipelineIdentityCrossing {
    /// Check the crossing's own shape.
    ///
    /// # Errors
    /// Returns the rule the crossing breaks.
    pub fn validate(&self) -> Result<(), String> {
        self.parent_cut.validate()?;
        if self.parent_pipeline == self.target_pipeline {
            return Err("an identity crossing must change the pipeline identity".into());
        }
        if self.deployment_id.is_empty() {
            return Err("an identity crossing must name its deployment".into());
        }
        for names in [&self.parent_source_names, &self.target_source_names] {
            if names.windows(2).any(|pair| pair[0] >= pair[1]) {
                return Err("identity crossing source names must be sorted and unique".into());
            }
        }
        Ok(())
    }

    /// Sources the parent cut and the target pipeline share, sorted.
    #[must_use]
    pub fn kept_source_names(&self) -> Vec<String> {
        self.parent_source_names
            .iter()
            .filter(|name| self.target_source_names.binary_search(name).is_ok())
            .cloned()
            .collect()
    }

    fn joins(&self, successor: &CommittedCheckpointIndex) -> bool {
        successor.predecessor.as_ref() == Some(&self.parent_cut)
            && successor.pipeline_identity == self.target_pipeline
    }
}

impl CommittedCheckpointIndex {
    /// Validate continuity from `predecessor`, the parent cut of `crossing`, to this index, the
    /// target pipeline's first commit after it.
    ///
    /// # Errors
    /// Returns an error when either index is invalid or the edge is not exactly the crossing.
    pub fn validate_crossing_predecessor_index(
        &self,
        predecessor: &CommittedCheckpointIndex,
        crossing: &PipelineIdentityCrossing,
    ) -> Result<(), String> {
        self.validate()?;
        predecessor.validate()?;
        crossing.validate()?;
        if self.version < predecessor.version {
            return Err(
                "committed checkpoint index version regresses across its predecessor".into(),
            );
        }
        let (_, actual) = predecessor.encode_and_reference()?;
        if self.predecessor.as_ref() != Some(&actual)
            || actual != crossing.parent_cut
            || self.scope != CheckpointScope::Local
            || predecessor.scope != CheckpointScope::Local
            || self.deployment_id != crossing.deployment_id
            || predecessor.deployment_id != crossing.deployment_id
            || predecessor.pipeline_identity != crossing.parent_pipeline
            || self.pipeline_identity != crossing.target_pipeline
            || predecessor.vnode_count != self.vnode_count
            || predecessor.source_names != crossing.parent_source_names
            || self.source_names != crossing.target_source_names
        {
            return Err(
                "committed checkpoint predecessor breaks its recorded topology migration".into(),
            );
        }
        self.validate_source_watermark_continuity(predecessor, &crossing.kept_source_names())?;
        self.validate_view_frontier_continuity(predecessor)
    }
}

/// The identity crossings a local checkpoint namespace's catalog records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedIdentityCrossings {
    /// The latest catalog version's crossing: the only one recovery and a new commit may use.
    pub current: Option<PipelineIdentityCrossing>,
    /// Every recorded crossing, oldest first: retention and readers of older cuts may walk any.
    pub recorded: Vec<PipelineIdentityCrossing>,
}

impl RecordedIdentityCrossings {
    /// Validate the edge from a new commit to the authoritative latest one. Cuts of one pipeline
    /// chain directly; otherwise only the current crossing may join them.
    ///
    /// # Errors
    /// Returns an error when continuity is broken.
    pub fn validate_commit_predecessor(
        &self,
        index: &CommittedCheckpointIndex,
        predecessor: &CommittedCheckpointIndex,
    ) -> Result<(), String> {
        validate_across(self.current.as_ref(), index, predecessor)
    }

    /// Validate an edge of the committed chain: cuts of one pipeline chain directly, and any
    /// recorded crossing may join two.
    ///
    /// # Errors
    /// Returns an error when continuity is broken.
    pub fn validate_recorded_predecessor(
        &self,
        index: &CommittedCheckpointIndex,
        predecessor: &CommittedCheckpointIndex,
    ) -> Result<(), String> {
        validate_across(&self.recorded, index, predecessor)
    }

    /// Whether `pipeline` may settle an uncommitted checkpoint attempt by `attempted`: its own,
    /// or one by the target of a recorded crossing from it, which a migration abandoned after its
    /// pipeline began a checkpoint leaves behind.
    #[must_use]
    pub fn admits_attempt_of(
        &self,
        pipeline: &PipelineIdentity,
        attempted: &PipelineIdentity,
    ) -> bool {
        pipeline == attempted
            || self.recorded.iter().any(|crossing| {
                crossing.parent_pipeline == *pipeline && crossing.target_pipeline == *attempted
            })
    }

    /// Whether `retired`, an older cut on the chain ending at `protected`, belongs to this
    /// namespace's lineage: the same deployment, scope and vnode domain, and either the protected
    /// pipeline or the parent of a recorded crossing at or before that crossing's cut.
    #[must_use]
    pub fn admits_retired_cut(
        &self,
        protected: &CommittedCheckpointIndex,
        retired: &CommittedCheckpointIndex,
        retired_ref: &CommittedCheckpointRef,
    ) -> bool {
        if retired.deployment_id != protected.deployment_id
            || retired.scope != protected.scope
            || retired.vnode_count != protected.vnode_count
            || retired.epoch >= protected.epoch
        {
            return false;
        }
        retired.pipeline_identity == protected.pipeline_identity
            || self.recorded.iter().any(|crossing| {
                crossing.parent_pipeline == retired.pipeline_identity
                    && crossing.deployment_id == retired.deployment_id
                    && (retired.epoch < crossing.parent_cut.epoch
                        || (retired.epoch == crossing.parent_cut.epoch
                            && retired_ref == &crossing.parent_cut))
            })
    }
}

/// Cuts of one pipeline chain directly; cuts of two only through one of `crossings` that joins
/// them.
fn validate_across<'a>(
    crossings: impl IntoIterator<Item = &'a PipelineIdentityCrossing>,
    index: &CommittedCheckpointIndex,
    predecessor: &CommittedCheckpointIndex,
) -> Result<(), String> {
    if index.pipeline_identity == predecessor.pipeline_identity {
        return index.validate_predecessor_index(predecessor);
    }
    let crossing = crossings
        .into_iter()
        .find(|crossing| crossing.joins(index))
        .ok_or_else(|| {
            "committed checkpoint predecessor is bound to another pipeline and no recorded \
             topology migration joins them"
                .to_owned()
        })?;
    index.validate_crossing_predecessor_index(predecessor, crossing)
}
