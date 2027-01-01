//! The durable catalog of a checkpointed embedded or single-node database.
//!
//! Definitions are kept as create-only versions in the checkpoint namespace. Before any
//! checkpoint has committed, definitions run as they always did and every start records them
//! once its recovery succeeds; an active checkpointed pipeline changes its topology only through
//! a migration, so a checkpoint is always taken with the latest version. Once one has committed,
//! the definitions a process issues before its first start restate the catalog, and the topology
//! stays the one the checkpoint was taken with.

mod abandon;
mod additions;
mod declaration;
mod live_migration;
mod migration;
mod process_functions;
mod receipt;
mod restatement;

use std::collections::BTreeSet;

use laminar_core::catalog::{
    LocalTopologyBootstrap, LocalTopologyCatalog, LocalTopologyLog, LocalTopologyMigration,
};
use laminar_core::checkpoint::{CommittedCheckpointIndex, RecordedIdentityCrossings};
use laminar_core::checkpoint_decision::{CheckpointDecisionStore, CheckpointOutcome};
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};

pub use declaration::TopologyDeclaration;
pub(crate) use live_migration::LiveMigrationControl;
pub use receipt::{MigratedObject, ObjectChange, TopologyMigrationPhase, TopologyMigrationReceipt};
pub(crate) use restatement::Restated;
use restatement::Restatement;

use crate::db::LaminarDB;
use crate::error::DbError;

/// What this process knows of its local catalog.
#[derive(Default)]
pub(crate) enum LocalCatalog {
    /// Not read yet.
    #[default]
    Unread,
    /// Not a checkpointed local database in a namespace this process locks.
    OutOfScope,
    /// No checkpoint had committed when this process read the catalog, so definitions run as
    /// they always did; its first start records them as a new bootstrap.
    Unbound,
    /// A checkpoint has committed and the pipeline has not started in this process.
    Restating(Restatement),
    /// A checkpoint has committed and the latest version's definitions are installed.
    Bound(LocalTopologyCatalog),
    /// Recorded by this process's first start; each later start records its definitions over the
    /// latest version.
    Appending,
}

impl LaminarDB {
    /// Read the catalog on first use. Callers hold the schema creation lock, which every start
    /// takes, so no checkpoint commits while this decides whether one has.
    pub(crate) async fn read_local_catalog(&self) -> Result<(), DbError> {
        if !matches!(*self.local_catalog.lock(), LocalCatalog::Unread) {
            return Ok(());
        }
        let state = match self.ensure_local_checkpoint_namespace()? {
            Some(root) if latest_committed_outcome(&root).await?.is_some() => {
                match self
                    .local_topology_log()?
                    .load()
                    .await
                    .map_err(|error| catalog_error(&error))?
                {
                    Some(catalog) => LocalCatalog::Restating(Restatement::new(catalog)),
                    None => LocalCatalog::Unbound,
                }
            }
            Some(_) => LocalCatalog::Unbound,
            None => LocalCatalog::OutOfScope,
        };
        *self.local_catalog.lock() = state;
        if self.restated_catalog_names_functions() {
            self.start_functions_with_input(&BTreeSet::new());
        }
        Ok(())
    }

    /// Whether a checkpoint has committed in the store that the next start opens.
    pub(crate) async fn has_committed_checkpoint(&self) -> Result<bool, DbError> {
        let decisions = if let Some(root) = self.ensure_local_checkpoint_namespace()? {
            open_local_decisions(&root)?
        } else if let Some(store) = self.checkpoint_object_store()? {
            CheckpointDecisionStore::new(store)
        } else {
            return Ok(false);
        };
        let committed = decisions
            .latest_committed_outcome()
            .await
            .map_err(|error| decision_error("read the latest committed checkpoint", &error))?;
        Ok(committed.is_some())
    }

    pub(crate) fn local_catalog_is_bound(&self) -> bool {
        matches!(*self.local_catalog.lock(), LocalCatalog::Bound(_))
    }

    /// The identity crossings the bound catalog records, which this start's checkpoints may use.
    pub(crate) fn local_identity_crossings(&self) -> RecordedIdentityCrossings {
        match &*self.local_catalog.lock() {
            LocalCatalog::Bound(catalog) => catalog.crossings.clone(),
            _ => RecordedIdentityCrossings::default(),
        }
    }

    /// The migration that created the bound catalog's latest version, if one did.
    pub(crate) fn local_topology_migration(&self) -> Option<LocalTopologyMigration> {
        match &*self.local_catalog.lock() {
            LocalCatalog::Bound(catalog) => catalog.latest.migration.clone(),
            _ => None,
        }
    }

    /// Record the definitions a start runs once its recovery has validated the latest checkpoint
    /// or found none. The first start in this process begins a new bootstrap; later ones extend
    /// the latest version on disk, which another process may have written while this one was
    /// stopped.
    pub(crate) async fn seal_local_catalog(&self) -> Result<(), DbError> {
        let bootstrap = match &*self.local_catalog.lock() {
            LocalCatalog::Unbound => LocalTopologyBootstrap::Restart,
            LocalCatalog::Appending => LocalTopologyBootstrap::Inherit,
            _ => return Ok(()),
        };
        self.record_definitions(bootstrap).await?;
        *self.local_catalog.lock() = LocalCatalog::Appending;
        Ok(())
    }

    /// A start without a runtime validates no checkpoint, so it records its definitions only while
    /// none has committed.
    pub(crate) async fn seal_local_catalog_without_recovery(&self) -> Result<(), DbError> {
        if !matches!(
            *self.local_catalog.lock(),
            LocalCatalog::Unbound | LocalCatalog::Appending
        ) {
            return Ok(());
        }
        match self.ensure_local_checkpoint_namespace()? {
            Some(root) if latest_committed_outcome(&root).await?.is_none() => {
                self.seal_local_catalog().await
            }
            _ => Ok(()),
        }
    }

    async fn record_definitions(&self, bootstrap: LocalTopologyBootstrap) -> Result<(), DbError> {
        let entries = self.catalog_ddl_inventory()?;
        let log = self.local_topology_log()?;
        let latest = log
            .load()
            .await
            .map_err(|error| catalog_error(&error))?
            .map(|catalog| catalog.latest);
        if latest
            .as_ref()
            .is_some_and(|latest| latest.entries == entries)
        {
            return Ok(());
        }
        log.append(latest.as_ref(), entries, None, bootstrap, None)
            .await
            .map(drop)
            .map_err(|error| catalog_error(&error))
    }

    fn local_topology_log(&self) -> Result<LocalTopologyLog, DbError> {
        let store = self.checkpoint_object_store()?.ok_or_else(|| {
            DbError::Checkpoint("the local catalog has no checkpoint store".into())
        })?;
        Ok(LocalTopologyLog::new(store))
    }
}

fn open_local_decisions(root: &std::path::Path) -> Result<CheckpointDecisionStore, DbError> {
    CheckpointDecisionStore::local_filesystem(root)
        .map_err(|error| decision_error("open the local checkpoint decisions", &error))
}

fn parse_one_statement(sql: &str) -> Result<StreamingStatement, DbError> {
    let mut statements = parse_streaming_sql(sql)?;
    match statements.pop() {
        Some(statement) if statements.is_empty() => Ok(statement),
        _ => Err(DbError::InvalidOperation(format!(
            "'{sql}' is not one statement"
        ))),
    }
}

async fn latest_committed_outcome(
    root: &std::path::Path,
) -> Result<Option<CheckpointOutcome>, DbError> {
    open_local_decisions(root)?
        .latest_committed_outcome()
        .await
        .map_err(|error| decision_error("read the latest committed checkpoint", &error))
}

/// The latest committed checkpoint in `root`, also while a later attempt is left unsettled.
async fn latest_committed_cut(
    root: &std::path::Path,
) -> Result<Option<CommittedCheckpointIndex>, DbError> {
    let outcome = latest_committed_outcome(root).await?;
    let Some(cut) = outcome.and_then(|outcome| outcome.committed_checkpoint) else {
        return Ok(None);
    };
    let cut = open_local_decisions(root)?
        .load_committed_checkpoint(&cut)
        .await;
    cut.map(Some)
        .map_err(|error| decision_error("read the latest committed checkpoint", &error))
}

/// Whether `migration`'s pipeline has yet to commit a checkpoint: its parent is still the latest
/// committed checkpoint in `root`.
async fn is_migration_uncommitted(
    root: &std::path::Path,
    migration: &LocalTopologyMigration,
) -> Result<bool, DbError> {
    let latest_cut = latest_committed_outcome(root)
        .await?
        .and_then(|outcome| outcome.committed_checkpoint);
    Ok(latest_cut.as_ref() == Some(&migration.crossing.parent_cut))
}

fn decision_error(operation: &str, error: &impl std::fmt::Display) -> DbError {
    DbError::Checkpoint(format!("{operation}: {error}"))
}

fn catalog_error(error: &laminar_core::catalog::LocalTopologyError) -> DbError {
    DbError::Checkpoint(error.to_string())
}
