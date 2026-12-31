//! Live topology migrations of a running, checkpointed embedded or single-node pipeline.
//!
//! The migration compiles and refuses before it touches the pipeline. It then holds periodic
//! checkpoints, takes one, and stops the pipeline while keeping the checkpoint namespace and the
//! `ShuttingDown` fence, so no other start, stop or definition interleaves. An exactly-once
//! pipeline's coordinator then aborts its sinks' open epoch while it still holds the sinks it may
//! remove. It records the migration over the latest committed checkpoint, the one it took unless
//! a manual checkpoint committed after it, and starts the migrated pipeline from it. Sources are
//! not paused, so rows read after that checkpoint are processed again after the restart. A
//! failure before the migration is recorded starts the parent pipeline again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use laminar_core::catalog::{LocalTopologyBootstrap, LocalTopologyCatalog};
use laminar_sql::parser::parse_streaming_sql;

use super::migration::{migration_statements, CompiledMigration, MigrationCompilation};
use super::{LocalCatalog, TopologyMigrationPhase, TopologyMigrationReceipt};
use crate::db::{DbState, LaminarDB};
use crate::error::DbError;
use crate::handle::ExecuteResult;
use crate::recovery_manager::checkpoint_error;

/// Most attempts to finish a migration's stop that did not settle before its deadline.
const STOP_SETTLEMENT_ATTEMPTS: usize = 3;

/// What a live topology migration needs from the database it migrates.
#[derive(Default)]
pub(crate) struct LiveMigrationControl {
    /// The database, recorded when its pipeline starts, so a call through `&self` can restart
    /// the running pipeline.
    pub(crate) database: parking_lot::Mutex<Weak<LaminarDB>>,
    /// Set while a live migration owns the pipeline: periodic checkpoints wait and a public start
    /// or stop is refused until the migration has started the pipeline again.
    pub(crate) is_active: Arc<AtomicBool>,
}

/// A script that migrates a running checkpointed local pipeline as one change.
pub(crate) struct LiveMigrationScript {
    pub(crate) database: Arc<LaminarDB>,
    pub(crate) statements: Vec<String>,
}

/// A live migration's ownership of the pipeline lifecycle, which ends with the migration.
struct LiveMigrationClaim<'a>(&'a AtomicBool);

impl<'a> LiveMigrationClaim<'a> {
    fn hold(is_active: &'a AtomicBool) -> Self {
        is_active.store(true, Ordering::Release);
        Self(is_active)
    }
}

impl Drop for LiveMigrationClaim<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl LaminarDB {
    /// The script as one live migration. `None` when it runs statement by statement instead: in
    /// a cluster, without a local catalog (checkpoints on a shared object store), when the
    /// pipeline is not running, during catalog replay, or when the script holds other statements.
    pub(crate) fn live_migration_script(
        &self,
        statements: &[&str],
    ) -> Result<Option<LiveMigrationScript>, DbError> {
        if self.is_cluster_runtime()
            || !self.is_checkpoint_enabled()
            || DbState::load(&self.state) != DbState::Running
            || crate::db::catalog_manifest_replay_active()
            || !matches!(
                *self.local_catalog.lock(),
                LocalCatalog::Bound(_) | LocalCatalog::Appending
            )
        {
            return Ok(None);
        }
        for statement in statements {
            let parsed = parse_streaming_sql(statement)?;
            if !parsed.iter().all(crate::db::is_topology_ddl) {
                return Ok(None);
            }
        }
        let Some(database) = self.live_migration.database.lock().upgrade() else {
            return Ok(None);
        };
        Ok(Some(LiveMigrationScript {
            database,
            statements: migration_statements(statements)?,
        }))
    }

    /// Migrate the running pipeline. Callers hold the schema creation lock.
    pub(super) async fn migrate_running_topology(
        self: &Arc<Self>,
        statements: &[String],
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<ExecuteResult, DbError> {
        let catalog = self.installed_local_catalog().await?;
        let compiled = match self
            .compile_topology_migration(&catalog.latest, &self.running_functions(), statements)
            .await?
        {
            MigrationCompilation::Unchanged(result) => return Ok(result),
            MigrationCompilation::Changed(compiled) => compiled,
        };
        let _claim = LiveMigrationClaim::hold(&self.live_migration.is_active);
        self.ensure_running_pipeline_is_parent(&compiled).await?;
        let checkpoint = self.checkpoint().await?;
        if !checkpoint.success {
            return Err(DbError::Checkpoint(format!(
                "the topology migration's checkpoint failed: {}",
                checkpoint.error.as_deref().unwrap_or("no reason recorded")
            )));
        }
        if let Err(error) = self.stop_pipeline_for_local_topology_migration().await {
            return Err(self.settle_stop_and_restart_parent(error).await);
        }
        if let Err(error) = self.settle_parent_sink_epoch().await {
            return Err(self.restart_parent(error).await);
        }
        match self
            .record_live_migration(catalog, compiled, bootstrap)
            .await
        {
            Ok(mut receipt) => {
                if let Err(source) = self.start_after_local_topology_migration_stop().await {
                    return Err(DbError::TopologyMigrationNotStarted {
                        receipt: Box::new(receipt),
                        source: Box::new(source),
                    });
                }
                receipt.phase = TopologyMigrationPhase::Active;
                Ok(ExecuteResult::TopologyMigration(Box::new(receipt)))
            }
            Err(error)
                if self.is_closed() || self.catalog_cleanup_fenced.load(Ordering::Acquire) =>
            {
                Err(error)
            }
            Err(error) => Err(self.restart_parent(error).await),
        }
    }

    /// Finish a stop that failed before it settled, as a retried stop does, then start the
    /// parent again; the old runtime is gone before a new one starts. A pipeline that something
    /// else stopped or closed is left as it is.
    async fn settle_stop_and_restart_parent(self: &Arc<Self>, error: DbError) -> DbError {
        for _ in 0..STOP_SETTLEMENT_ATTEMPTS {
            if self.is_closed() || DbState::load(&self.state) != DbState::ShuttingDown {
                return error;
            }
            if self
                .stop_pipeline_for_local_topology_migration()
                .await
                .is_ok()
            {
                return self.restart_parent(error).await;
            }
        }
        DbError::Pipeline(format!(
            "{error}; the pipeline is still stopping: stop it, then start it"
        ))
    }

    /// Settle the stopped parent's open sink epoch while its coordinator still holds the sinks'
    /// abort cleaners: the migrated pipeline does not have the sinks the migration removes.
    async fn settle_parent_sink_epoch(&self) -> Result<(), DbError> {
        match self.coordinator.lock().await.as_mut() {
            Some(coordinator) => coordinator.settle_sink_epoch_for_topology_migration().await,
            None => Ok(()),
        }
    }

    /// Start the parent pipeline again after a migration that recorded nothing failed.
    async fn restart_parent(self: &Arc<Self>, error: DbError) -> DbError {
        match self.start_after_local_topology_migration_stop().await {
            Ok(()) => error,
            Err(restart) => DbError::Pipeline(format!(
                "{error}; the pipeline did not start again: {restart}"
            )),
        }
    }

    /// The running pipeline must be the one the latest catalog version compiles to, so the
    /// checkpoint it takes can be the migration's parent.
    async fn ensure_running_pipeline_is_parent(
        &self,
        compiled: &CompiledMigration,
    ) -> Result<(), DbError> {
        let running = self
            .coordinator
            .lock()
            .await
            .as_ref()
            .map(crate::checkpoint_coordinator::CheckpointCoordinator::bound_pipeline_identity)
            .transpose()?;
        if running.as_ref() == Some(&compiled.parent_pipeline) {
            return Ok(());
        }
        Err(checkpoint_error(
            "the running pipeline was not started with the latest catalog version; stop and \
             start it, then migrate",
        ))
    }

    /// Record the migration over the latest committed checkpoint, which the stop and the sink
    /// epoch's settlement left settled.
    async fn record_live_migration(
        &self,
        catalog: LocalTopologyCatalog,
        compiled: CompiledMigration,
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<TopologyMigrationReceipt, DbError> {
        let (cut_ref, cut) = self.settled_committed_cut().await?;
        let (definitions, migration) = compiled.continuing(cut_ref, &cut)?;
        self.record_topology_migration(catalog, definitions, migration, bootstrap)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use laminar_core::streaming::StreamCheckpointConfig;

    use super::LocalCatalog;
    use crate::db::{DbState, LaminarDB};
    use crate::handle::ExecuteResult;
    use crate::pipeline_lifecycle::PUBLIC_PIPELINE_STOP_TIMEOUT;

    const ADDED_VIEW: &str = "CREATE MATERIALIZED VIEW peak AS SELECT MAX(seq) AS highest FROM gen";
    const DEADLINE: Duration = Duration::from_secs(30);

    async fn running_checkpointed(storage: &std::path::Path) -> Arc<LaminarDB> {
        let db = LaminarDB::builder()
            .storage_dir(storage)
            .checkpoint(StreamCheckpointConfig {
                interval_ms: None,
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        db.execute("CREATE SOURCE gen FROM GENERATOR ('rows.per.second' = '1000')")
            .await
            .unwrap();
        db.execute("CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen")
            .await
            .unwrap();
        db.start().await.unwrap();
        assert!(db.checkpoint().await.unwrap().success);
        db
    }

    /// Starts migrating `db` to add a view and returns once the migration has stopped the
    /// pipeline, held there until `release` is notified.
    async fn migration_held_after_its_stop(
        db: &Arc<LaminarDB>,
        release: &Arc<tokio::sync::Notify>,
    ) -> tokio::task::JoinHandle<Result<ExecuteResult, crate::error::DbError>> {
        let entered = Arc::new(tokio::sync::Notify::new());
        *db.stop_after_claim_gate.lock() = Some((Arc::clone(&entered), Arc::clone(release)));
        let migrating = Arc::clone(db);
        let migration = tokio::spawn(async move { migrating.execute(ADDED_VIEW).await });
        tokio::time::timeout(DEADLINE, entered.notified())
            .await
            .expect("the migration never stopped the pipeline");
        *db.stop_after_claim_gate.lock() = None;
        migration
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_live_migration_owns_the_pipeline_until_it_starts_it_again() {
        let storage = tempfile::tempdir().unwrap();
        let db = running_checkpointed(storage.path()).await;
        let release = Arc::new(tokio::sync::Notify::new());
        let migration = migration_held_after_its_stop(&db, &release).await;

        for error in [
            db.start().await.unwrap_err(),
            db.stop_pipeline().await.unwrap_err(),
        ] {
            assert!(
                error
                    .to_string()
                    .contains("topology migration restarts the pipeline"),
                "{error}"
            );
        }
        db.checkpoint()
            .await
            .expect_err("no checkpoint while the migration holds the pipeline");
        let defining = Arc::clone(&db);
        let mut definition = tokio::spawn(async move {
            defining
                .execute("CREATE MATERIALIZED VIEW low AS SELECT MIN(seq) AS lowest FROM gen")
                .await
        });
        let early = tokio::time::timeout(Duration::from_millis(200), &mut definition).await;

        release.notify_one();
        let result = migration.await.unwrap().expect("migrate");
        assert!(
            matches!(result, ExecuteResult::TopologyMigration(_)),
            "{result:?}"
        );
        assert_eq!(DbState::load(&db.state), DbState::Running);
        let defined = match early {
            Ok(defined) => defined,
            Err(_) => tokio::time::timeout(DEADLINE, definition)
                .await
                .expect("the definition waits for the migration"),
        };
        let error = defined
            .unwrap()
            .expect_err("a definition sent while the migration holds the pipeline is refused");
        assert!(error.to_string().contains("LDB-6043"), "{error}");
        db.stop_pipeline()
            .await
            .expect("a public stop once the migration returned");
        db.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cancelled_caller_does_not_stop_a_live_migration() {
        let storage = tempfile::tempdir().unwrap();
        let db = running_checkpointed(storage.path()).await;
        let release = Arc::new(tokio::sync::Notify::new());
        let migration = migration_held_after_its_stop(&db, &release).await;

        migration.abort();
        release.notify_one();
        tokio::time::timeout(DEADLINE, async {
            while DbState::load(&db.state) != DbState::Running
                || db.live_migration.is_active.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the migration did not start the pipeline again");
        assert!(db.checkpoint().await.unwrap().success);
        db.execute("SELECT highest FROM peak")
            .await
            .expect("the added view runs");
        db.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_database_without_a_local_catalog_keeps_refusing_running_ddl() {
        let storage = tempfile::tempdir().unwrap();
        let db = running_checkpointed(storage.path()).await;
        // As for checkpoints on a shared object store, which keep no local catalog.
        *db.local_catalog.lock() = LocalCatalog::OutOfScope;
        let error = db.execute(ADDED_VIEW).await.unwrap_err().to_string();
        assert!(error.contains("LDB-6043"), "{error}");
        assert_eq!(DbState::load(&db.state), DbState::Running);
        db.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stop_that_overruns_its_deadline_settles_and_the_parent_runs_again() {
        let storage = tempfile::tempdir().unwrap();
        let db = running_checkpointed(storage.path()).await;
        let release = Arc::new(tokio::sync::Notify::new());
        let migration = migration_held_after_its_stop(&db, &release).await;
        let lifecycle = db.lifecycle_lock.lock().await;
        release.notify_one();
        tokio::time::sleep(PUBLIC_PIPELINE_STOP_TIMEOUT + Duration::from_secs(1)).await;
        drop(lifecycle);

        let error = migration
            .await
            .unwrap()
            .expect_err("the first stop overran its deadline");
        assert!(error.to_string().contains("lifecycle ownership"), "{error}");
        assert_eq!(DbState::load(&db.state), DbState::Running);
        assert!(!db.live_migration.is_active.load(Ordering::Acquire));
        assert!(db.checkpoint().await.unwrap().success);
        let result = db
            .execute(ADDED_VIEW)
            .await
            .expect("migrate once the stop settles");
        assert!(
            matches!(result, ExecuteResult::TopologyMigration(_)),
            "{result:?}"
        );
        db.shutdown().await.unwrap();
    }
}
