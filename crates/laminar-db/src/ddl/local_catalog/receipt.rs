//! What a topology migration reports to its caller.

use laminar_core::catalog::{CatalogObjectKind, LocalTopologyMigration, LocalTopologyTransition};

/// A topology migration recorded in a checkpointed local database's catalog.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TopologyMigrationReceipt {
    /// Catalog version that records the migration; the next start runs its definitions.
    pub catalog_version: u64,
    /// Epoch of the committed checkpoint the migrated pipeline continues.
    pub parent_epoch: u64,
    /// The committed checkpoint the migrated pipeline continues.
    pub parent_checkpoint_id: u64,
    /// Identity of the pipeline that committed the parent checkpoint.
    pub parent_pipeline_sha256: String,
    /// Identity of the migrated pipeline.
    pub target_pipeline_sha256: String,
    /// How far the migration has gone.
    pub phase: TopologyMigrationPhase,
    /// Every object of either pipeline, by name.
    pub objects: Vec<MigratedObject>,
}

/// How far a topology migration has gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyMigrationPhase {
    /// Recorded in the catalog; the next start runs the migrated pipeline.
    Committed,
    /// The migrated pipeline is running.
    Active,
}

/// An object of a topology migration and what the migration does with it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MigratedObject {
    /// Canonical object name.
    pub name: String,
    /// What kind of object it is.
    pub kind: CatalogObjectKind,
    /// What the migration does with the object.
    pub change: ObjectChange,
}

/// What a topology migration does with an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectChange {
    /// Keeps the object and its committed state.
    Kept,
    /// Adds the object; a source starts from its initial position, a view over a kept changelog
    /// aggregate or changelog view from its rows at the parent checkpoint, and anything else
    /// starts empty there.
    Added,
    /// Removes the object and drops its committed state.
    Removed,
}

impl TopologyMigrationReceipt {
    pub(super) fn new(catalog_version: u64, migration: &LocalTopologyMigration) -> Self {
        let crossing = &migration.crossing;
        Self {
            catalog_version,
            parent_epoch: crossing.parent_cut.epoch,
            parent_checkpoint_id: crossing.parent_cut.checkpoint_id,
            parent_pipeline_sha256: crossing.parent_pipeline.sha256.clone(),
            target_pipeline_sha256: crossing.target_pipeline.sha256.clone(),
            phase: TopologyMigrationPhase::Committed,
            objects: migration
                .objects
                .iter()
                .map(|object| MigratedObject {
                    name: object.name.clone(),
                    kind: object.kind,
                    change: match object.transition {
                        LocalTopologyTransition::Keep => ObjectChange::Kept,
                        LocalTopologyTransition::Add => ObjectChange::Added,
                        LocalTopologyTransition::Remove => ObjectChange::Removed,
                    },
                })
                .collect(),
        }
    }
}
