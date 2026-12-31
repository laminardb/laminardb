//! Topology migrations of a checkpointed embedded or single-node database.
//!
//! A migration compiles the changed definitions in an isolated catalog, refuses any change whose
//! state could not continue from the latest committed checkpoint, and creates the next catalog
//! version with a record of the migration. The next start recovers that checkpoint for the new
//! topology: kept objects continue, added sources start from their initial position, added
//! streams, views and sinks start empty at the checkpoint (an added view over a kept changelog
//! from that changelog's rows there, see `additions`), and removed objects' state is dropped.
//! A stopped pipeline migrates here; a running one first checkpoints and stops (see
//! `live_migration`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use futures::future::BoxFuture;

use laminar_connectors::connector::DeliveryGuarantee;
use laminar_core::catalog::{
    operator_owner, stage_owner, CatalogManifestEntry, CatalogObjectKind, LocalTopologyBootstrap,
    LocalTopologyCatalog, LocalTopologyError, LocalTopologyMigration, LocalTopologyObject,
    LocalTopologyTransition, LocalTopologyVersion,
};
use laminar_core::checkpoint::{
    CommittedCheckpointIndex, CommittedCheckpointRef, PipelineIdentity, PipelineIdentityCrossing,
};
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};
use sqlparser::ast::{ObjectType, Statement};

use super::additions::refuse_unseeded_additions;
use super::process_functions::NamedDefinitions;
use super::{
    catalog_error, decision_error, open_local_decisions, LocalCatalog, Restated,
    TopologyMigrationReceipt,
};
use crate::db::{canonical_object_name, DbState, LaminarDB, RuntimeMode};
use crate::error::DbError;
use crate::handle::ExecuteResult;
use crate::pipeline_identity::{compatibility_digest, PipelineCompatibilityIdentities};
use crate::recovery_manager::checkpoint_error;

/// Most statements one migration applies.
const MAX_MIGRATION_STATEMENTS: usize = 256;

/// A catalog version this process is writing and has not yet installed. Dropped unfinished, as
/// when its caller is cancelled, it fences the instance: the version may or may not be on disk,
/// and only a new process reads which.
pub(super) struct CatalogChange<'a> {
    db: &'a LaminarDB,
    is_finished: bool,
}

impl<'a> CatalogChange<'a> {
    pub(super) fn begin(db: &'a LaminarDB) -> Self {
        Self {
            db,
            is_finished: false,
        }
    }

    /// The version is installed.
    pub(super) fn finish(mut self) {
        self.is_finished = true;
    }

    /// The log returned an error instead of the version. A version that may exist fences the
    /// instance; any other error proves the version was not created.
    pub(super) fn fail(&mut self, error: &LocalTopologyError) -> DbError {
        self.is_finished = true;
        match error {
            LocalTopologyError::Unresolved { .. } => self.db.fence_catalog(format!(
                "[LDB-6044] {error}; this LaminarDB instance is permanently fenced: restart the \
                 process"
            )),
            LocalTopologyError::Store(_)
            | LocalTopologyError::Invalid { .. }
            | LocalTopologyError::Conflict(_)
            | LocalTopologyError::Full => catalog_error(error),
        }
    }
}

impl Drop for CatalogChange<'_> {
    fn drop(&mut self) {
        if !self.is_finished {
            let error = self.db.fence_catalog(
                "[LDB-6044] a topology migration stopped while it changed the local catalog; \
                 this LaminarDB instance is permanently fenced: reopen the database"
                    .into(),
            );
            tracing::error!(%error, "a local catalog change did not finish");
        }
    }
}

/// The committed state a migration continues.
struct MigrationParent {
    catalog: LocalTopologyCatalog,
    /// The process functions that ran with it.
    functions: BTreeSet<String>,
    cut: CommittedCheckpointIndex,
    cut_ref: CommittedCheckpointRef,
}

/// What a migration's statements compile to.
pub(super) enum MigrationCompilation {
    /// They leave the catalog unchanged; the last statement's result.
    Unchanged(ExecuteResult),
    /// They change it.
    Changed(CompiledMigration),
}

/// What a migration records.
pub(super) struct MigratedDefinitions {
    /// The parent's definitions with its process functions named. The version before the
    /// migration's records them if the parent's entries do not name its functions yet and the
    /// migration changes which ones run.
    named_parent: Option<NamedDefinitions>,
    entries: Vec<CatalogManifestEntry>,
    process_functions: Option<BTreeMap<String, serde_json::Value>>,
}

impl MigratedDefinitions {
    /// Record `target` over `parent`. The entries keep leaving out the process functions while the
    /// ones that run stay those of `named_parent`.
    fn new(
        parent: &LocalTopologyVersion,
        named_parent: NamedDefinitions,
        target: NamedDefinitions,
    ) -> Self {
        let is_named = parent.process_functions.is_some();
        let (before, after) = (&named_parent.process_functions, &target.process_functions);
        if !is_named && before.keys().eq(after.keys()) {
            return Self {
                named_parent: None,
                entries: target.without_functions(),
                process_functions: None,
            };
        }
        Self {
            named_parent: (!is_named).then_some(named_parent),
            entries: target.entries,
            process_functions: Some(target.process_functions),
        }
    }
}

/// A migration compiled against the parent's definitions, before it is bound to the committed
/// checkpoint it continues.
pub(super) struct CompiledMigration {
    definitions: MigratedDefinitions,
    objects: Vec<LocalTopologyObject>,
    pub(super) parent_pipeline: PipelineIdentity,
    target_pipeline: PipelineIdentity,
    parent_source_names: Vec<String>,
    target_source_names: Vec<String>,
}

impl CompiledMigration {
    /// The migration continuing `cut`, which must have been taken with the parent's definitions.
    pub(super) fn continuing(
        self,
        cut_ref: CommittedCheckpointRef,
        cut: &CommittedCheckpointIndex,
    ) -> Result<(MigratedDefinitions, LocalTopologyMigration), DbError> {
        if self.parent_pipeline != cut.pipeline_identity
            || self.parent_source_names != cut.source_names
        {
            return Err(checkpoint_error(
                "the latest committed checkpoint was not taken with the latest catalog version, \
                 or its definitions resolve differently now; start the pipeline once, then \
                 migrate. A process function that ran then must be registered now, also to drop it",
            ));
        }
        let migration = LocalTopologyMigration {
            crossing: PipelineIdentityCrossing {
                parent_cut: cut_ref,
                parent_pipeline: self.parent_pipeline,
                target_pipeline: self.target_pipeline,
                deployment_id: cut.deployment_id.clone(),
                parent_source_names: self.parent_source_names,
                target_source_names: self.target_source_names,
            },
            objects: self.objects,
        };
        Ok((self.definitions, migration))
    }
}

impl LaminarDB {
    /// Change the topology of a checkpointed embedded or single-node database and keep its
    /// committed state. Process functions keep theirs too; register them before the call.
    ///
    /// `sql` holds `CREATE` and `DROP` statements for sources, sinks, streams, materialized views,
    /// tables and lookup tables. They are compiled against the definitions the latest committed
    /// checkpoint was taken with and recorded as the next catalog version. Kept objects keep their
    /// state and source positions, added sources start from their initial position, added
    /// streams, views and sinks start empty at the checkpoint, and removed objects' state is
    /// dropped; kept interval and temporal joins keep the rows and versions they hold, and kept
    /// tables loaded whole the rows they loaded. An added table loaded whole loads its connector's
    /// snapshot when the migrated pipeline starts, and again at each start until it commits a
    /// checkpoint; an on-demand lookup table, kept or added, queries its connector on each cache
    /// miss. A view added over a kept changelog aggregate or changelog view instead starts from
    /// that changelog's rows at the checkpoint, so it can apply the changes that follow; one over
    /// a kept append-only stream starts at the checkpoint, like one over a kept source. An added
    /// source's rows older than the kept sources' committed watermark are late, as for any
    /// source; with no kept source there is no committed watermark. Definitions issued before the
    /// call must restate one catalog version, or be none.
    ///
    /// `CREATE STREAM activity AS SELECT * FROM laminar_process('events')` adds the registered
    /// process function whose main output is `activity` and whose input is `events`, with all its
    /// outputs. It starts empty at the checkpoint, like an added stream. `DROP STREAM activity`
    /// drops the function with its outputs and its state. After the first such change the catalog
    /// decides which registered functions run, and versions before 0.48 cannot read it.
    ///
    /// A stopped pipeline's next start runs the migration, and the receipt's phase is
    /// [`TopologyMigrationPhase::Committed`](super::TopologyMigrationPhase::Committed). A running pipeline holds its periodic checkpoints,
    /// takes one, stops, records the migration and starts again from that checkpoint, and the
    /// phase is [`TopologyMigrationPhase::Active`](super::TopologyMigrationPhase::Active). Its sources are not paused: rows read after
    /// that checkpoint are processed again after the restart, as on any restart, so at-least-once
    /// sinks may receive them twice; exactly-once sinks publish them once, since the stop aborts
    /// their open epoch. The migration finishes even if the caller stops waiting for it.
    ///
    /// # Errors
    /// Refuses, before recording anything or stopping the pipeline: a pipeline that is neither
    /// stopped nor running, a database without a committed local checkpoint, a stopped exactly-once
    /// pipeline, custom functions or optimizer rules, creating a process function that is not
    /// registered, a function registered before the start that neither the checkpoint nor the
    /// migration runs, other statements, an object dropped and created again, a kept object whose
    /// definition changes,
    /// adding or dropping only tables nothing loads (without a connector, or `static` lookup
    /// tables), which are not part of the pipeline, added objects whose state cannot start empty
    /// (an interval or temporal join among them), and added stateful objects that read changes made
    /// before the checkpoint, except a materialized view reading a kept changelog aggregate or
    /// changelog view directly, which starts from its rows at the checkpoint, and an added
    /// materialized view over a kept append-only view. A running pipeline whose migration fails
    /// before it is recorded starts again unchanged and returns the failure, as does one whose
    /// exactly-once sinks have not published the latest checkpoint. A migration that is recorded
    /// but whose pipeline does not start returns [`DbError::TopologyMigrationNotStarted`] with the
    /// receipt; the next start runs it. A version a storage failure may have recorded, or recorded
    /// definitions that then fail to install, fence this process; the next process reads the
    /// catalog as it was recorded.
    pub async fn migrate_topology(
        self: &Arc<Self>,
        sql: &str,
    ) -> Result<TopologyMigrationReceipt, DbError> {
        let sql = crate::sql_utils::strip_comments(sql);
        let statements = migration_statements(&crate::sql_utils::split_statements(&sql))?;
        match self.migrate_detached(statements).await? {
            ExecuteResult::TopologyMigration(receipt) => Ok(*receipt),
            _ => Err(DbError::InvalidOperation(
                "the migration leaves the topology unchanged".into(),
            )),
        }
    }

    /// Run the migration on the database's control runtime (see [`Self::detached_topology_change`]).
    /// Returns the receipt, or the last statement's result when the statements leave the topology
    /// unchanged.
    pub(crate) fn migrate_detached(
        self: &Arc<Self>,
        statements: Vec<String>,
    ) -> BoxFuture<'static, Result<ExecuteResult, DbError>> {
        self.detached_topology_change(move |db| async move {
            db.migrate_topology_statements(&statements).await
        })
    }

    /// Run `change` as a task on the database's control runtime, which neither a cancelled caller
    /// nor the end of the caller's runtime stops: once a running pipeline is stopped, only the
    /// change starts it again. The boxed future ends the type recursion through the candidate
    /// catalog's `execute`.
    pub(super) fn detached_topology_change<T, F>(
        self: &Arc<Self>,
        change: impl FnOnce(Arc<Self>) -> F,
    ) -> BoxFuture<'static, Result<T, DbError>>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, DbError>> + Send + 'static,
    {
        let executor = match self.control_runtime.handle() {
            Ok(executor) => executor,
            Err(error) => return Box::pin(std::future::ready(Err(error))),
        };
        let task = executor.spawn(change(Arc::clone(self)));
        Box::pin(async move {
            task.await.map_err(|error| {
                DbError::Pipeline(format!("the topology migration task failed: {error}"))
            })?
        })
    }

    async fn migrate_topology_statements(
        self: &Arc<Self>,
        statements: &[String],
    ) -> Result<ExecuteResult, DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        self.migrate_locked_topology(statements, LocalTopologyBootstrap::Inherit)
            .await
    }

    /// Migrate a stopped or running pipeline; the version it records names `bootstrap`. Callers
    /// hold the schema creation lock.
    pub(super) async fn migrate_locked_topology(
        self: &Arc<Self>,
        statements: &[String],
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<ExecuteResult, DbError> {
        self.ensure_topology_migration_allowed()?;
        match DbState::load(&self.state) {
            DbState::Created => self.migrate_stopped_topology(statements, bootstrap).await,
            DbState::Running => self.migrate_running_topology(statements, bootstrap).await,
            DbState::Starting | DbState::ShuttingDown | DbState::Faulted | DbState::Stopped => {
                Err(DbError::InvalidOperation(
                    "a topology migration needs a stopped or running pipeline".into(),
                ))
            }
        }
    }

    async fn migrate_stopped_topology(
        &self,
        statements: &[String],
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<ExecuteResult, DbError> {
        if self.config.delivery_guarantee == DeliveryGuarantee::ExactlyOnce {
            return Err(DbError::Unsupported(
                "a stopped exactly-once pipeline cannot migrate: its sinks' last epoch stays open \
                 until the running pipeline settles it; start the pipeline, then migrate it while \
                 it runs"
                    .into(),
            ));
        }
        let parent = self.committed_parent().await?;
        let compiled = match self
            .compile_topology_migration(&parent.catalog.latest, &parent.functions, statements)
            .await?
        {
            MigrationCompilation::Unchanged(result) => return Ok(result),
            MigrationCompilation::Changed(compiled) => compiled,
        };
        let (definitions, migration) = compiled.continuing(parent.cut_ref, &parent.cut)?;
        let receipt = self
            .record_topology_migration(parent.catalog, definitions, migration, bootstrap)
            .await?;
        Ok(ExecuteResult::TopologyMigration(Box::new(receipt)))
    }

    /// Create the catalog version recording `migration` over `catalog`, naming `bootstrap`, and
    /// install its definitions. The topology lock is held throughout, so a shutdown cannot
    /// release the checkpoint namespace while the version is written.
    pub(super) async fn record_topology_migration(
        &self,
        mut catalog: LocalTopologyCatalog,
        definitions: MigratedDefinitions,
        migration: LocalTopologyMigration,
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<TopologyMigrationReceipt, DbError> {
        let _topology = self.topology_ddl_lock.write().await;
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        let log = self.local_topology_log()?;
        let mut change = CatalogChange::begin(self);
        if let Some(named) = definitions.named_parent {
            catalog = self
                .record_named_functions(&log, catalog, named, &mut change)
                .await?;
        }
        let version = log
            .append(
                Some(&catalog.latest),
                definitions.entries,
                definitions.process_functions,
                bootstrap,
                Some(migration.clone()),
            )
            .await
            .map_err(|error| change.fail(&error))?;
        let receipt = TopologyMigrationReceipt::new(version.sequence, &migration);
        let installed = catalog.latest.entries.clone();
        let catalog = catalog
            .followed_by(version)
            .map_err(|error| catalog_error(&error))?;
        let installation = self.install_recorded_version(&installed, catalog).await;
        change.finish();
        installation?;
        Ok(receipt)
    }

    fn ensure_local_checkpoint(&self, operation: &str) -> Result<(), DbError> {
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        self.ensure_catalog_cleanup_unfenced(operation)?;
        if self.runtime_mode() != RuntimeMode::Local || self.config.checkpoint.is_none() {
            return Err(DbError::Unsupported(format!(
                "{operation} needs a checkpointed embedded or single-node database"
            )));
        }
        Ok(())
    }

    pub(super) fn ensure_stopped_local_checkpoint(&self, operation: &str) -> Result<(), DbError> {
        self.ensure_local_checkpoint(operation)?;
        if DbState::load(&self.state) != DbState::Created {
            return Err(DbError::InvalidOperation(format!(
                "stop the pipeline before {operation}"
            )));
        }
        Ok(())
    }

    fn ensure_topology_migration_allowed(&self) -> Result<(), DbError> {
        self.ensure_local_checkpoint("migrating a topology")?;
        let refusal = if self.has_custom_planning_extensions() {
            "custom functions or optimizer rules"
        } else if self.has_injected_decision_store() {
            "an injected checkpoint decision store, which does not carry the migration to the \
             next start"
        } else {
            return Ok(());
        };
        Err(DbError::Unsupported(format!(
            "a topology migration cannot carry the state of a pipeline with {refusal} yet"
        )))
    }

    pub(super) fn local_namespace_root(&self) -> Result<std::path::PathBuf, DbError> {
        self.ensure_local_checkpoint_namespace()?.ok_or_else(|| {
            DbError::Unsupported(
                "a topology migration needs checkpoints in a local directory".into(),
            )
        })
    }

    /// Install the latest version and read the committed checkpoint it was taken with.
    async fn committed_parent(&self) -> Result<MigrationParent, DbError> {
        let (cut_ref, cut) = self.settled_committed_cut().await?;
        let catalog = self.installed_local_catalog().await?;
        if catalog
            .latest
            .migration
            .as_ref()
            .is_some_and(|migration| migration.crossing.parent_cut == cut_ref)
        {
            return Err(DbError::InvalidOperation(format!(
                "catalog version {} records a topology migration the pipeline has not started: \
                 start it, or abandon it, before migrating again",
                catalog.latest.sequence
            )));
        }
        let functions = self.functions_of_parent(&catalog.latest, &cut).await?;
        Ok(MigrationParent {
            catalog,
            functions,
            cut,
            cut_ref,
        })
    }

    /// The latest committed checkpoint, once no checkpoint attempt is left unsettled.
    pub(super) async fn settled_committed_cut(
        &self,
    ) -> Result<(CommittedCheckpointRef, CommittedCheckpointIndex), DbError> {
        let decisions = open_local_decisions(&self.local_namespace_root()?)?;
        let head = decisions
            .checkpoint_decision_head()
            .await
            .map_err(|error| decision_error("read the checkpoint decisions", &error))?;
        if head
            .as_ref()
            .is_some_and(|head| head.active_artifacts.is_some())
        {
            return Err(DbError::InvalidOperation(
                "an interrupted checkpoint has not settled: start the pipeline, then migrate \
                 again"
                    .into(),
            ));
        }
        let cut_ref = head
            .and_then(|head| head.latest_commit)
            .and_then(|commit| commit.committed_checkpoint)
            .ok_or_else(|| {
                DbError::InvalidOperation(
                    "no checkpoint has committed: change the definitions directly".into(),
                )
            })?;
        let cut = decisions
            .load_committed_checkpoint(&cut_ref)
            .await
            .map_err(|error| decision_error("read the latest committed checkpoint", &error))?;
        Ok((cut_ref, cut))
    }

    /// The latest version, installed: a process that started the pipeline itself runs the
    /// version its start recorded.
    pub(super) async fn installed_local_catalog(&self) -> Result<LocalTopologyCatalog, DbError> {
        {
            let _topology = self.topology_ddl_lock.write().await;
            self.install_latest_local_catalog(Restated::OneVersionOrNone)
                .await?;
        }
        match &*self.local_catalog.lock() {
            LocalCatalog::Bound(catalog) => return Ok(catalog.clone()),
            LocalCatalog::Appending => {}
            _ => return Err(unrecorded_definitions()),
        }
        let inventory = self.catalog_ddl_inventory()?;
        self.local_topology_log()?
            .load()
            .await
            .map_err(|error| catalog_error(&error))?
            .filter(|catalog| catalog.latest.entries == inventory)
            .ok_or_else(unrecorded_definitions)
    }

    /// Compile the parent's definitions, with which `parent_functions` run, with `statements`
    /// applied in an isolated catalog and describe the result, refusing any change a checkpoint of
    /// the parent cannot carry.
    pub(super) async fn compile_topology_migration(
        &self,
        parent: &LocalTopologyVersion,
        parent_functions: &BTreeSet<String>,
        statements: &[String],
    ) -> Result<MigrationCompilation, DbError> {
        let candidate = self.isolated_local_catalog()?;
        let named_parent = candidate.definitions_naming(parent, parent_functions)?;
        candidate.install_named_definitions(&named_parent).await?;
        let parent_identities = candidate.local_compatibility_identities().await?;
        let mut parent_source_names = candidate.catalog.list_sources();
        parent_source_names.sort_unstable();
        let mut last = None;
        for statement in statements {
            let statement = candidate.catalog_statement(statement)?;
            last = Some(candidate.execute(&statement).await?);
        }
        let entries = candidate.catalog_ddl_inventory()?;
        let target = candidate.compile_local_topology().await?;
        if target.identities.pipeline == parent_identities.pipeline {
            refuse_catalog_only_changes(&named_parent.entries, &entries)?;
            return last.map(MigrationCompilation::Unchanged).ok_or_else(|| {
                DbError::InvalidOperation("the migration has no statements".into())
            });
        }
        if !target.pipeline.installs_runtime() {
            return Err(DbError::InvalidOperation(
                "the migrated topology has no connector or stream to run, so it could never \
                 commit the checkpoint that completes the migration"
                    .into(),
            ));
        }
        if target.identities.environment_sha256 != parent_identities.environment_sha256 {
            return Err(DbError::Unsupported(
                "a topology migration cannot change the pipeline's global state, routing or \
                 delivery settings"
                    .into(),
            ));
        }
        let mut target_source_names = candidate.catalog.list_sources();
        target_source_names.sort_unstable();
        let target_functions = candidate.running_functions();
        let mut objects = classify_objects(
            &named_parent.entries,
            &parent_identities,
            &entries,
            &target.identities,
        )?;
        let definitions =
            MigratedDefinitions::new(parent, named_parent, candidate.named_definitions()?);
        let names_functions = definitions.process_functions.is_some();
        if !names_functions {
            self.refuse_functions_beside_the_catalog(&target_functions)?;
            objects.retain(|object| !target_functions.contains(&object.name));
        }
        let target_pipeline = target.identities.pipeline.clone();
        refuse_unseeded_additions(&candidate, target, &objects).await?;

        // The next start installs these entries alone: they must compile to the same target.
        let reopened = self.isolated_local_catalog()?;
        let by_input = if names_functions {
            BTreeSet::new()
        } else {
            target_functions
        };
        reopened.start_functions_with_input(&by_input);
        reopened
            .install_remaining_entries(&definitions.entries, 0)
            .await?;
        if reopened.local_compatibility_identities().await?.pipeline != target_pipeline {
            return Err(DbError::Checkpoint(
                "the migrated definitions do not install to the pipeline they were compiled to"
                    .into(),
            ));
        }
        Ok(MigrationCompilation::Changed(CompiledMigration {
            definitions,
            objects,
            parent_pipeline: parent_identities.pipeline,
            target_pipeline,
            parent_source_names,
            target_source_names,
        }))
    }

    /// Bring the installed catalog from `installed` to `catalog`'s latest version and bind it. A
    /// failure fences this instance with the catalog between the two; the next process installs
    /// the latest version. Callers hold the topology lock.
    pub(super) async fn install_recorded_version(
        &self,
        installed: &[CatalogManifestEntry],
        catalog: LocalTopologyCatalog,
    ) -> Result<(), DbError> {
        self.know_recorded_functions(&catalog.latest)?;
        let recorded = &catalog.latest.entries;
        // Entries stay installed while they are a prefix of the recorded order; the rest are
        // created again in that order, so the installed order matches the catalog's.
        let stable = installed
            .iter()
            .filter(|entry| recorded.iter().any(|other| entry.is_same_object(other)))
            .zip(recorded)
            .take_while(|(entry, other)| entry.is_same_object(other))
            .count();
        let kept = &recorded[..stable];
        let removed = installed
            .iter()
            .rev()
            .filter(|entry| !kept.iter().any(|other| entry.is_same_object(other)));
        for entry in removed {
            let stages = self.stream_stage_targets(&entry.canonical_name);
            let retired = std::iter::once((entry.canonical_name.clone(), entry.kind))
                .chain(stages.into_iter().map(|stage| (stage.name, stage.kind)));
            for (name, kind) in retired {
                self.rollback_catalog_create(&name, kind, "a topology migration")?;
            }
        }
        if let Err(error) = self.install_remaining_entries(recorded, stable).await {
            let first = recorded.get(stable).or_else(|| recorded.first());
            return Err(self.terminal_catalog_cleanup_error(
                "a topology migration",
                first.map_or("catalog", |entry| entry.canonical_name.as_str()),
                first.map_or(CatalogObjectKind::Stream, |entry| entry.kind),
                &error,
            ));
        }
        self.forget_dropped_recorded_functions();
        *self.local_catalog.lock() = LocalCatalog::Bound(catalog);
        Ok(())
    }
}

/// Refuse a migration script's statements unless they create and remove sources, sinks, streams,
/// materialized views, tables and lookup tables, without dropping and creating one object again.
pub(super) fn migration_statements(statements: &[&str]) -> Result<Vec<String>, DbError> {
    if statements.is_empty() {
        return Err(DbError::InvalidOperation(
            "the migration has no statements".into(),
        ));
    }
    if statements.len() > MAX_MIGRATION_STATEMENTS {
        return Err(DbError::Unsupported(format!(
            "a topology migration applies at most {MAX_MIGRATION_STATEMENTS} statements"
        )));
    }
    let mut dropped = BTreeSet::new();
    for statement in statements {
        let parsed = parse_streaming_sql(statement)?;
        let [parsed] = parsed.as_slice() else {
            return Err(DbError::InvalidOperation(format!(
                "'{statement}' is not one statement"
            )));
        };
        if let Some(key) = crate::db::sensitive_catalog_property(parsed) {
            return Err(DbError::Config(format!(
                "a migrated definition cannot contain secret '{key}'; use an environment reference"
            )));
        }
        if let Some((name, kind, _)) = crate::db::catalog_create_identity(parsed)? {
            if dropped.contains(&name) {
                return Err(DbError::Unsupported(format!(
                    "{kind} '{name}' cannot be replaced in one migration; drop it in one migration \
                     and create it in a later one"
                )));
            }
            continue;
        }
        match parsed {
            StreamingStatement::DropSource { name, .. }
            | StreamingStatement::DropSink { name, .. }
            | StreamingStatement::DropStream { name, .. }
            | StreamingStatement::DropMaterializedView { name, .. }
            | StreamingStatement::DropLookupTable { name, .. } => {
                dropped.insert(canonical_object_name(name)?);
            }
            StreamingStatement::Standard(standard) => {
                let Statement::Drop {
                    object_type: ObjectType::Table,
                    names,
                    ..
                } = standard.as_ref()
                else {
                    return Err(unmigratable_statement(statement));
                };
                for name in names {
                    dropped.insert(canonical_object_name(name)?);
                }
            }
            _ => return Err(unmigratable_statement(statement)),
        }
    }
    Ok(statements
        .iter()
        .map(|statement| (*statement).to_owned())
        .collect())
}

/// Refuse definitions that change while the pipeline does not: a table nothing loads (without a
/// connector, or a `static` lookup table) is not part of the pipeline, and a migration that leaves
/// the pipeline unchanged has no checkpoint of its own to complete it.
fn refuse_catalog_only_changes(
    parent: &[CatalogManifestEntry],
    target: &[CatalogManifestEntry],
) -> Result<(), DbError> {
    let (before, after) = (by_name(parent), by_name(target));
    let changed = before
        .keys()
        .chain(after.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| before.get(*name) != after.get(*name))
        .filter_map(|name| before.get(*name).or_else(|| after.get(*name)))
        .map(|entry| format!("{} '{}'", entry.kind, entry.canonical_name))
        .collect::<Vec<_>>();
    if changed.is_empty() {
        return Ok(());
    }
    Err(DbError::Unsupported(format!(
        "adding or dropping {} alone leaves the pipeline unchanged, since a table nothing loads \
         (without a connector, or a static lookup table) is not part of it, so a migration could \
         not complete",
        changed.join(", ")
    )))
}

fn unmigratable_statement(statement: &str) -> DbError {
    DbError::Unsupported(format!(
        "a topology migration creates and drops sources, sinks, streams, materialized views, \
         tables and lookup tables only, not '{statement}'"
    ))
}

/// Each object of the parent or the target and what the migration does with it. A kept object
/// must be the same incarnation with the same resolved definition.
fn classify_objects(
    parent: &[CatalogManifestEntry],
    parent_identities: &PipelineCompatibilityIdentities,
    target: &[CatalogManifestEntry],
    target_identities: &PipelineCompatibilityIdentities,
) -> Result<Vec<LocalTopologyObject>, DbError> {
    let (before, after) = (by_name(parent), by_name(target));
    let names = before.keys().chain(after.keys()).collect::<BTreeSet<_>>();
    let mut objects = Vec::with_capacity(names.len());
    for name in names {
        if operator_owner(name) != *name {
            return Err(DbError::Unsupported(format!(
                "'{name}' ends like an internal operator of another object, so a topology \
                 migration cannot tell its state apart"
            )));
        }
        let (entry, transition) = match (before.get(name), after.get(name)) {
            (Some(kept), Some(entry)) => {
                if !kept.is_same_object(entry)
                    || object_digest(parent_identities, name)?
                        != object_digest(target_identities, name)?
                {
                    return Err(DbError::Unsupported(format!(
                        "{} '{name}' changes its definition; drop it in one migration and create \
                         it in a later one",
                        kept.kind
                    )));
                }
                (entry, LocalTopologyTransition::Keep)
            }
            (Some(entry), None) => (entry, LocalTopologyTransition::Remove),
            (None, Some(entry)) => (entry, LocalTopologyTransition::Add),
            (None, None) => continue,
        };
        objects.push(LocalTopologyObject {
            name: (*name).to_owned(),
            kind: entry.kind,
            catalog_generation: entry.catalog_generation,
            transition,
        });
    }
    Ok(objects)
}

pub(super) fn by_name(entries: &[CatalogManifestEntry]) -> BTreeMap<&str, &CatalogManifestEntry> {
    entries
        .iter()
        .map(|entry| (entry.canonical_name.as_str(), entry))
        .collect()
}

/// Digest of an object's resolved definition together with its internal stages'.
fn object_digest(
    identities: &PipelineCompatibilityIdentities,
    name: &str,
) -> Result<String, DbError> {
    let parts = identities
        .objects
        .range::<str, _>((Bound::Included(name), Bound::Unbounded))
        .take_while(|(object, _)| object.starts_with(name))
        .filter(|(object, _)| object.as_str() == name || stage_owner(object) == Some(name))
        .collect::<Vec<_>>();
    compatibility_digest(&("laminardb-local-topology-object-v1", parts))
}

fn unrecorded_definitions() -> DbError {
    DbError::InvalidOperation(
        "the local catalog does not hold the definitions of the latest committed checkpoint: \
         start the pipeline once so it records them, then migrate"
            .into(),
    )
}
