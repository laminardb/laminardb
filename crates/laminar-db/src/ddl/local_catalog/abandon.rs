//! Abandoning a recorded topology migration before its pipeline has committed a checkpoint.

use laminar_core::catalog::LocalTopologyBootstrap;

use super::migration::CatalogChange;
use super::{catalog_error, is_migration_uncommitted, LocalCatalog, Restatement};
use crate::db::LaminarDB;
use crate::error::DbError;

impl LaminarDB {
    /// Abandon the topology migration the latest catalog version records, before its pipeline
    /// has committed a checkpoint: the next version restores the definitions it started from,
    /// and the next start continues the checkpoint as before the migration.
    ///
    /// # Errors
    /// Refuses a pipeline that is not stopped, a latest version without a migration, a migrated
    /// pipeline that has already committed a checkpoint, and a process that issued definitions. A
    /// version a storage failure may have recorded fences this process.
    pub async fn abandon_topology_migration(&self) -> Result<(), DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        self.ensure_stopped_local_checkpoint("abandoning a topology migration")?;
        let root = self.local_namespace_root()?;
        self.read_local_catalog().await?;
        let (catalog, is_bound) = match &*self.local_catalog.lock() {
            LocalCatalog::Bound(catalog) => (catalog.clone(), true),
            LocalCatalog::Restating(restatement) if restatement.is_empty() => {
                (restatement.catalog().clone(), false)
            }
            LocalCatalog::Restating(_) => {
                return Err(DbError::InvalidOperation(
                    "abandon a topology migration before issuing definitions".into(),
                ))
            }
            _ => return Err(no_migration_to_abandon()),
        };
        let migration = catalog
            .latest
            .migration
            .as_ref()
            .ok_or_else(no_migration_to_abandon)?;
        if !is_migration_uncommitted(&root, migration).await? {
            return Err(DbError::InvalidOperation(format!(
                "the topology migration in catalog version {} has committed a checkpoint; \
                 migrate again instead of abandoning it",
                catalog.latest.sequence
            )));
        }
        let log = self.local_topology_log()?;
        let parent = log
            .version(catalog.latest.sequence - 1)
            .await
            .map_err(|error| catalog_error(&error))?;
        let _topology = self.topology_ddl_lock.write().await;
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        // A declared migration's version is its own bootstrap; restoring its parent as its own
        // bootstrap keeps the abandoned declaration from restating it.
        let bootstrap = if catalog.latest.bootstrap_sequence == catalog.latest.sequence {
            LocalTopologyBootstrap::Restart
        } else {
            LocalTopologyBootstrap::Inherit
        };
        let mut change = CatalogChange::begin(self);
        let version = log
            .append(
                Some(&catalog.latest),
                parent.entries,
                parent.process_functions,
                bootstrap,
                None,
            )
            .await
            .map_err(|error| change.fail(&error))?;
        let installed = catalog.latest.entries.clone();
        let catalog = catalog
            .followed_by(version)
            .map_err(|error| catalog_error(&error))?;
        if is_bound {
            self.install_recorded_version(&installed, catalog).await?;
        } else {
            *self.local_catalog.lock() = LocalCatalog::Restating(Restatement::new(catalog));
        }
        change.finish();
        Ok(())
    }
}

fn no_migration_to_abandon() -> DbError {
    DbError::InvalidOperation("no topology migration to abandon".into())
}
