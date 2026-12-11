//! The durable catalog of a checkpointed embedded or single-node database.
//!
//! Definitions are kept as create-only versions in the checkpoint namespace. Before any
//! checkpoint has committed, definitions run as they always did and every start records them
//! once its recovery succeeds; a checkpointed pipeline refuses topology changes while active, so
//! a checkpoint is always taken with the latest version. Once one has committed, the definitions
//! a process issues before its first start restate the catalog, and the topology stays the one
//! the checkpoint was taken with.

mod restatement;

use laminar_core::catalog::{LocalTopologyBootstrap, LocalTopologyLog};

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
    /// A checkpoint has committed and its definitions are installed.
    Bound,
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
            Some(root) => {
                let catalog = self
                    .local_topology_log()?
                    .load()
                    .await
                    .map_err(|error| catalog_error(&error))?;
                match catalog {
                    Some(catalog) if local_namespace_has_committed(&root).await? => {
                        LocalCatalog::Restating(Restatement::new(catalog))
                    }
                    _ => LocalCatalog::Unbound,
                }
            }
            None => LocalCatalog::OutOfScope,
        };
        *self.local_catalog.lock() = state;
        Ok(())
    }

    pub(crate) fn local_catalog_is_bound(&self) -> bool {
        matches!(*self.local_catalog.lock(), LocalCatalog::Bound)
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
            Some(root) if !local_namespace_has_committed(&root).await? => {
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
        log.append(latest.as_ref(), entries, bootstrap)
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

async fn local_namespace_has_committed(root: &std::path::Path) -> Result<bool, DbError> {
    let decisions =
        laminar_core::checkpoint_decision::CheckpointDecisionStore::local_filesystem(root)
            .map_err(|error| {
                DbError::Checkpoint(format!("open the local checkpoint decisions: {error}"))
            })?;
    let latest = decisions
        .latest_committed_outcome()
        .await
        .map_err(|error| {
            DbError::Checkpoint(format!("read the latest committed checkpoint: {error}"))
        })?;
    Ok(latest.is_some())
}

fn catalog_error(error: &laminar_core::catalog::LocalTopologyError) -> DbError {
    DbError::Checkpoint(error.to_string())
}
