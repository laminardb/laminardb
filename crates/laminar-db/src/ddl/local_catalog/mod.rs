//! The durable catalog of a checkpointed embedded or single-node database.
//!
//! Definitions are kept as create-only versions in the checkpoint namespace. Before any
//! checkpoint has committed, definitions run as they always did and the first start whose
//! recovery succeeds seals them. Once one has committed, the definitions a process issues before
//! its first start restate the catalog, and the topology stays the one the checkpoint was taken
//! with.

mod restatement;

use laminar_core::catalog::{LocalTopologyBootstrap, LocalTopologyLog, LocalTopologyVersion};

use restatement::Restatement;

use crate::db::LaminarDB;
use crate::error::DbError;
use crate::handle::ExecuteResult;

/// What this process knows of its local catalog.
#[derive(Default)]
pub(crate) enum LocalCatalog {
    /// Not read yet.
    #[default]
    Unread,
    /// Not a checkpointed local database in a namespace this process locks.
    OutOfScope,
    /// No checkpoint has committed, so definitions run as they always did; the first start whose
    /// recovery succeeds seals them over `latest`.
    Unbound {
        latest: Option<LocalTopologyVersion>,
    },
    /// A checkpoint has committed and the pipeline has not started in this process.
    Restating(Restatement),
    /// A checkpoint has committed and its definitions are installed.
    Bound,
    /// Sealed by this process's first start: each change the topology gate accepts becomes a new
    /// version.
    Appending { latest: LocalTopologyVersion },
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
                    catalog => LocalCatalog::Unbound {
                        latest: catalog.map(|catalog| catalog.latest),
                    },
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

    /// Write the definitions a start recovered with, or found no checkpoint for, as a version
    /// that is its own bootstrap, unless the latest version already holds them. Later changes
    /// become new versions while the topology gate, which knows of any commit, accepts them.
    pub(crate) async fn seal_local_catalog(&self) -> Result<(), DbError> {
        let latest = match &*self.local_catalog.lock() {
            LocalCatalog::Unbound { latest } => latest.clone(),
            _ => return Ok(()),
        };
        let sealed = self
            .record_definitions(latest, LocalTopologyBootstrap::Restart)
            .await?;
        *self.local_catalog.lock() = LocalCatalog::Appending { latest: sealed };
        Ok(())
    }

    /// Record a change accepted while no checkpoint has committed as the next version. The
    /// change is already applied, so a failed write fences this instance; the next process runs
    /// with the catalog as it was before the change.
    pub(crate) async fn append_local_catalog_version(
        &self,
        change: &ExecuteResult,
    ) -> Result<(), DbError> {
        let latest = match &*self.local_catalog.lock() {
            LocalCatalog::Appending { latest } => latest.clone(),
            _ => return Ok(()),
        };
        match self
            .record_definitions(Some(latest), LocalTopologyBootstrap::Inherit)
            .await
        {
            Ok(recorded) => {
                *self.local_catalog.lock() = LocalCatalog::Appending { latest: recorded };
                Ok(())
            }
            Err(error) => {
                let object = match change {
                    ExecuteResult::Ddl(info) => info.object_name.as_str(),
                    _ => "catalog",
                };
                Err(self.fence_catalog(format!(
                    "[LDB-6044] the change to '{object}' is applied but the local catalog could \
                     not record it; this LaminarDB instance is permanently fenced: {error}"
                )))
            }
        }
    }

    /// The version holding the current definitions: `latest` when it already does, otherwise a
    /// new one appended after it.
    async fn record_definitions(
        &self,
        latest: Option<LocalTopologyVersion>,
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<LocalTopologyVersion, DbError> {
        let entries = self.catalog_ddl_inventory()?;
        match latest {
            Some(latest) if latest.entries == entries => Ok(latest),
            latest => self
                .local_topology_log()?
                .append(latest.as_ref(), entries, bootstrap)
                .await
                .map_err(|error| catalog_error(&error)),
        }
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
