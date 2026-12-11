//! Offline topology migrations of a checkpointed embedded or single-node database.
//!
//! A migration compiles the changed definitions in an isolated catalog, refuses any change whose
//! state could not continue from the latest committed checkpoint, and creates the next catalog
//! version with a record of the migration. The next start recovers that checkpoint for the new
//! topology: kept objects continue, added sources start from their initial position, added
//! streams, views and sinks start empty at the checkpoint, and removed objects' state is dropped.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use laminar_connectors::connector::{DeliveryGuarantee, SourceInputMode};
use laminar_core::catalog::{
    operator_owner, stage_owner, CatalogManifestEntry, CatalogObjectKind, LocalTopologyBootstrap,
    LocalTopologyCatalog, LocalTopologyError, LocalTopologyMigration, LocalTopologyObject,
    LocalTopologyTransition,
};
use laminar_core::checkpoint::{
    CommittedCheckpointIndex, CommittedCheckpointRef, PipelineIdentityCrossing,
};
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};
use laminar_sql::translator::JoinOperatorConfig;

use super::{
    catalog_error, decision_error, latest_committed_outcome, open_local_decisions, LocalCatalog,
    Restated, Restatement,
};
use crate::db::{canonical_object_name, DbState, LaminarDB, RuntimeMode};
use crate::error::DbError;
use crate::pipeline_identity::{compatibility_digest, PipelineCompatibilityIdentities};
use crate::pipeline_lifecycle::CompiledLocalTopology;
use crate::recovery_manager::checkpoint_error;

/// Most statements one migration applies.
const MAX_MIGRATION_STATEMENTS: usize = 256;

/// A topology migration recorded in a checkpointed local database's catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// Every object of either pipeline, by name.
    pub objects: Vec<MigratedObject>,
}

/// An object of a topology migration and what the migration does with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigratedObject {
    /// Canonical object name.
    pub name: String,
    /// What the migration does with the object.
    pub change: ObjectChange,
}

/// What a topology migration does with an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectChange {
    /// Keeps the object and its committed state.
    Kept,
    /// Adds the object; a source starts from its initial position, anything else starts empty
    /// at the parent checkpoint.
    Added,
    /// Removes the object and drops its committed state.
    Removed,
}

impl TopologyMigrationReceipt {
    fn new(catalog_version: u64, migration: &LocalTopologyMigration) -> Self {
        let crossing = &migration.crossing;
        Self {
            catalog_version,
            parent_epoch: crossing.parent_cut.epoch,
            parent_checkpoint_id: crossing.parent_cut.checkpoint_id,
            parent_pipeline_sha256: crossing.parent_pipeline.sha256.clone(),
            target_pipeline_sha256: crossing.target_pipeline.sha256.clone(),
            objects: migration
                .objects
                .iter()
                .map(|object| MigratedObject {
                    name: object.name.clone(),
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

/// A catalog version this process is writing and has not yet installed. Dropped unfinished, as
/// when its caller is cancelled, it fences the instance: the version may or may not be on disk,
/// and only a new process reads which.
struct CatalogChange<'a> {
    db: &'a LaminarDB,
    is_finished: bool,
}

impl<'a> CatalogChange<'a> {
    fn begin(db: &'a LaminarDB) -> Self {
        Self {
            db,
            is_finished: false,
        }
    }

    /// The version is installed.
    fn finish(mut self) {
        self.is_finished = true;
    }

    /// The log returned an error instead of the version. A version that may exist fences the
    /// instance; any other error proves the version was not created.
    fn fail(&mut self, error: &LocalTopologyError) -> DbError {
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
    cut: CommittedCheckpointIndex,
    cut_ref: CommittedCheckpointRef,
}

impl LaminarDB {
    /// Change the topology of a stopped, checkpointed embedded or single-node database and keep
    /// its committed state.
    ///
    /// `sql` holds `CREATE` and `DROP` statements for sources, sinks, streams and materialized
    /// views. They are compiled against the definitions the latest committed checkpoint was taken
    /// with and recorded as the next catalog version; the next start continues from that
    /// checkpoint. Kept objects keep their state and source positions, added sources start from
    /// their initial position, added streams, views and sinks start empty at the checkpoint, and
    /// removed objects' state is dropped. An added source's rows older than the kept sources'
    /// committed watermark are late, as for any source; with no kept source there is no committed
    /// watermark. Definitions issued before the call must restate one catalog version, or be
    /// none.
    ///
    /// # Errors
    /// Refuses, before recording anything: a pipeline that is not stopped, a database without a
    /// committed local checkpoint, exactly-once delivery, process functions, custom functions or
    /// optimizer rules, other statements, an object dropped and created again, a kept object
    /// whose definition changes, table and lookup table changes, interval or temporal joins,
    /// added objects whose state cannot start empty, an added materialized view over a kept stream
    /// or view, and added stateful objects that read changes made before the checkpoint. A version
    /// a storage failure may have recorded, or recorded definitions that then fail to install,
    /// fence this process; the next process reads the catalog as it was recorded.
    pub async fn migrate_topology(&self, sql: &str) -> Result<TopologyMigrationReceipt, DbError> {
        let statements = migration_statements(sql)?;
        let _creation = self.schema_creation_lock.lock().await;
        self.ensure_topology_migration_allowed()?;
        let parent = self.committed_parent().await?;
        let (entries, migration) = self
            .compile_topology_migration(&parent, &statements)
            .await?;
        let log = self.local_topology_log()?;
        let mut change = CatalogChange::begin(self);
        let version = log
            .append(
                Some(&parent.catalog.latest),
                entries,
                LocalTopologyBootstrap::Inherit,
                Some(migration.clone()),
            )
            .await
            .map_err(|error| change.fail(&error))?;
        let receipt = TopologyMigrationReceipt::new(version.sequence, &migration);
        let installed = parent.catalog.latest.entries.clone();
        let catalog = parent
            .catalog
            .followed_by(version)
            .map_err(|error| catalog_error(&error))?;
        self.install_recorded_version(&installed, catalog).await?;
        change.finish();
        Ok(receipt)
    }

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
        let latest_cut = latest_committed_outcome(&root)
            .await?
            .and_then(|outcome| outcome.committed_checkpoint);
        if latest_cut.as_ref() != Some(&migration.crossing.parent_cut) {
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
        let mut change = CatalogChange::begin(self);
        let version = log
            .append(
                Some(&catalog.latest),
                parent.entries,
                LocalTopologyBootstrap::Inherit,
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

    fn ensure_stopped_local_checkpoint(&self, operation: &str) -> Result<(), DbError> {
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        self.ensure_catalog_cleanup_unfenced(operation)?;
        if self.runtime_mode() != RuntimeMode::Local || self.config.checkpoint.is_none() {
            return Err(DbError::Unsupported(format!(
                "{operation} needs a checkpointed embedded or single-node database"
            )));
        }
        if DbState::load(&self.state) != DbState::Created {
            return Err(DbError::InvalidOperation(format!(
                "stop the pipeline before {operation}"
            )));
        }
        Ok(())
    }

    fn ensure_topology_migration_allowed(&self) -> Result<(), DbError> {
        self.ensure_stopped_local_checkpoint("migrating a topology")?;
        let refusal = if self.config.delivery_guarantee == DeliveryGuarantee::ExactlyOnce {
            "exactly-once delivery"
        } else if !self.connector_manager.lock().process_functions().is_empty() {
            "process functions, whose bindings are fixed for a checkpoint namespace"
        } else if self.has_custom_planning_extensions() {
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

    fn local_namespace_root(&self) -> Result<std::path::PathBuf, DbError> {
        self.ensure_local_checkpoint_namespace()?.ok_or_else(|| {
            DbError::Unsupported(
                "a topology migration needs checkpoints in a local directory".into(),
            )
        })
    }

    /// Install the latest version and read the committed checkpoint it was taken with.
    async fn committed_parent(&self) -> Result<MigrationParent, DbError> {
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
                "an interrupted checkpoint has not settled: start the pipeline and stop it \
                 again, then migrate"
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
        let cut = decisions
            .load_committed_checkpoint(&cut_ref)
            .await
            .map_err(|error| decision_error("read the latest committed checkpoint", &error))?;
        Ok(MigrationParent {
            catalog,
            cut,
            cut_ref,
        })
    }

    /// The latest version, installed: a process that started the pipeline itself runs the
    /// version its start recorded.
    async fn installed_local_catalog(&self) -> Result<LocalTopologyCatalog, DbError> {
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

    /// Compile the parent's definitions with `statements` applied in an isolated catalog and
    /// describe the result, refusing any change the parent cut cannot carry.
    async fn compile_topology_migration(
        &self,
        parent: &MigrationParent,
        statements: &[String],
    ) -> Result<(Vec<CatalogManifestEntry>, LocalTopologyMigration), DbError> {
        refuse_join_state(self.connector_manager.lock().streams())?;
        let candidate = self.isolated_local_catalog()?;
        candidate
            .install_remaining_entries(&parent.catalog.latest.entries, 0)
            .await?;
        let parent_identities = candidate.local_compatibility_identities().await?;
        let mut parent_source_names = candidate.catalog.list_sources();
        parent_source_names.sort_unstable();
        if parent_identities.pipeline != parent.cut.pipeline_identity
            || parent_source_names != parent.cut.source_names
        {
            return Err(checkpoint_error(
                "the latest committed checkpoint was not taken with the latest catalog version, \
                 or its definitions resolve differently now; start the pipeline once, then \
                 migrate",
            ));
        }
        for statement in statements {
            candidate.execute(statement).await?;
        }
        let entries = candidate.catalog_ddl_inventory()?;
        let target = candidate.compile_local_topology().await?;
        if target.identities.pipeline == parent_identities.pipeline {
            return Err(DbError::InvalidOperation(
                "the migration leaves the topology unchanged".into(),
            ));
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
        let migration = LocalTopologyMigration {
            crossing: PipelineIdentityCrossing {
                parent_cut: parent.cut_ref.clone(),
                parent_pipeline: parent.cut.pipeline_identity.clone(),
                target_pipeline: target.identities.pipeline.clone(),
                deployment_id: parent.cut.deployment_id.clone(),
                parent_source_names,
                target_source_names,
            },
            objects: classify_objects(
                &parent.catalog.latest.entries,
                &parent_identities,
                &entries,
                &target.identities,
            )?,
        };
        refuse_join_state(&target.pipeline.streams)?;
        refuse_unseeded_additions(&candidate, &target, &migration)?;

        // The next start installs these entries alone: they must compile to the same target.
        let reopened = self.isolated_local_catalog()?;
        reopened.install_remaining_entries(&entries, 0).await?;
        if reopened.local_compatibility_identities().await?.pipeline != target.identities.pipeline {
            return Err(DbError::Checkpoint(
                "the migrated definitions do not install to the pipeline they were compiled to"
                    .into(),
            ));
        }
        Ok((entries, migration))
    }

    /// Bring the installed catalog from `installed` to `catalog`'s latest version and bind it. A
    /// failure fences this instance with the catalog between the two; the next process installs
    /// the latest version.
    async fn install_recorded_version(
        &self,
        installed: &[CatalogManifestEntry],
        catalog: LocalTopologyCatalog,
    ) -> Result<(), DbError> {
        let _topology = self.topology_ddl_lock.write().await;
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
        *self.local_catalog.lock() = LocalCatalog::Bound(catalog);
        Ok(())
    }
}

/// Split a migration script into its statements and refuse any but the creation and removal of
/// sources, sinks, streams and materialized views, and an object dropped and created again.
fn migration_statements(sql: &str) -> Result<Vec<String>, DbError> {
    let sql = crate::sql_utils::strip_comments(sql);
    let statements = crate::sql_utils::split_statements(&sql);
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
    for statement in &statements {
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
        match parsed {
            StreamingStatement::DropSource { name, .. }
            | StreamingStatement::DropSink { name, .. }
            | StreamingStatement::DropStream { name, .. }
            | StreamingStatement::DropMaterializedView { name, .. } => {
                dropped.insert(canonical_object_name(name)?);
            }
            StreamingStatement::CreateSource(_)
            | StreamingStatement::CreateSink(_)
            | StreamingStatement::CreateStream { .. }
            | StreamingStatement::CreateMaterializedView { .. } => {
                let created = crate::db::catalog_create_identity(parsed)?;
                if let Some((name, kind, _)) = created.filter(|(name, ..)| dropped.contains(name)) {
                    return Err(DbError::Unsupported(format!(
                        "{kind} '{name}' cannot be replaced in one migration; drop it in one \
                         migration and create it in a later one"
                    )));
                }
            }
            _ => {
                return Err(DbError::Unsupported(format!(
                    "a topology migration creates and drops sources, sinks, streams and \
                     materialized views only, not '{statement}'"
                )));
            }
        }
    }
    Ok(statements.into_iter().map(str::to_owned).collect())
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
        if transition != LocalTopologyTransition::Keep
            && matches!(
                entry.kind,
                CatalogObjectKind::Table | CatalogObjectKind::LookupTable
            )
        {
            return Err(DbError::Unsupported(format!(
                "a topology migration cannot add or remove {} '{name}'",
                entry.kind
            )));
        }
        objects.push(LocalTopologyObject {
            name: (*name).to_owned(),
            kind: entry.kind,
            catalog_generation: entry.catalog_generation,
            transition,
        });
    }
    Ok(objects)
}

fn by_name(entries: &[CatalogManifestEntry]) -> BTreeMap<&str, &CatalogManifestEntry> {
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

/// Interval and temporal joins keep state no migration can carry yet.
fn refuse_join_state(
    streams: &std::collections::HashMap<String, crate::connector_manager::StreamRegistration>,
) -> Result<(), DbError> {
    let mut joined = streams
        .values()
        .filter(|stream| {
            stream.join_config.iter().flatten().any(|join| {
                matches!(
                    join,
                    JoinOperatorConfig::StreamStream(_) | JoinOperatorConfig::Temporal(_)
                )
            })
        })
        .map(|stream| stream.name.as_str())
        .collect::<Vec<_>>();
    joined.sort_unstable();
    match joined.first() {
        Some(stream) => Err(DbError::Unsupported(format!(
            "stream '{stream}' keeps interval or temporal join state, which a topology migration \
             cannot carry yet"
        ))),
        None => Ok(()),
    }
}

/// An added object starts empty at the cut, so it must not need rows from before it: its
/// operators must be able to start empty, an added materialized view must not read a kept stream
/// or view (no rows are seeded), and an added stateful object must not read changes to rows from
/// before the cut. Both hold through other added objects and the stages split out of them.
fn refuse_unseeded_additions(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    migration: &LocalTopologyMigration,
) -> Result<(), DbError> {
    let added = migration
        .objects_with(LocalTopologyTransition::Add)
        .map(|object| (object.name.as_str(), object.kind))
        .collect::<BTreeMap<_, _>>();
    let added_names = added.keys().map(|name| (*name).to_owned()).collect();
    if let Some((operator, implementation)) =
        target.graph.operator_unable_to_start_empty(&added_names)
    {
        return Err(DbError::Unsupported(format!(
            "added operator '{operator}' ({implementation:?}) keeps state that cannot start empty \
             at the checkpoint"
        )));
    }
    let added_streams = target
        .pipeline
        .streams
        .values()
        .filter(|stream| added.contains_key(object_of(&stream.name)))
        .map(|stream| (stream.name.as_str(), stream.input_names()))
        .collect::<Vec<_>>();
    let KeptInputReaders {
        mut reads_kept_rows,
        mut reads_changes,
    } = kept_input_readers(candidate, target, migration, &added_streams)?;
    close_over_added_streams(&added_streams, &mut reads_kept_rows);
    close_over_added_streams(&added_streams, &mut reads_changes);
    let is_view = |object: &str| added.get(object) == Some(&CatalogObjectKind::MaterializedView);
    if let Some(view) = reads_kept_rows
        .iter()
        .map(|stream| object_of(stream))
        .find(|object| is_view(object))
    {
        return Err(DbError::Unsupported(format!(
            "added materialized view '{view}' reads a kept stream or view, whose rows from before \
             the checkpoint a migration does not seed yet"
        )));
    }
    let stateful = target.graph.objects_with_state(&added_names);
    if let Some(object) = reads_changes
        .iter()
        .map(|stream| object_of(stream))
        .find(|object| stateful.contains(*object) || is_view(object))
    {
        return Err(DbError::Unsupported(format!(
            "added '{object}' keeps state over changes to rows from before the checkpoint; read \
             them from a new source with its own snapshot instead"
        )));
    }
    Ok(())
}

/// The catalog object a stream belongs to: itself, or the owner of a stage split out of it.
fn object_of(stream: &str) -> &str {
    stage_owner(stream).unwrap_or(stream)
}

/// The added streams that read a kept object directly.
struct KeptInputReaders<'a> {
    /// Those reading a kept stream or view, whose rows from before the cut they never see.
    reads_kept_rows: BTreeSet<&'a str>,
    /// Those reading a kept input that updates or deletes rows from before the cut.
    reads_changes: BTreeSet<&'a str>,
}

fn kept_input_readers<'a>(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    migration: &LocalTopologyMigration,
    added_streams: &[(&'a str, rustc_hash::FxHashSet<String>)],
) -> Result<KeptInputReaders<'a>, DbError> {
    let kept = migration
        .objects_with(LocalTopologyTransition::Keep)
        .map(|object| (object.name.as_str(), object.kind))
        .collect::<BTreeMap<_, _>>();
    let mut carries_changes = BTreeMap::new();
    let mut readers = KeptInputReaders {
        reads_kept_rows: BTreeSet::new(),
        reads_changes: BTreeSet::new(),
    };
    for (stream, inputs) in added_streams {
        for input in inputs {
            let Some(kind) = kept.get(input.as_str()) else {
                continue;
            };
            if matches!(
                kind,
                CatalogObjectKind::Stream | CatalogObjectKind::MaterializedView
            ) {
                readers.reads_kept_rows.insert(*stream);
            }
            let changes = if let Some(changes) = carries_changes.get(input.as_str()) {
                *changes
            } else {
                let changes = kept_input_carries_changes(candidate, target, input)?;
                carries_changes.insert(input.as_str(), changes);
                changes
            };
            if changes {
                readers.reads_changes.insert(*stream);
            }
        }
    }
    Ok(readers)
}

/// Mark every added stream that reads a marked one. Each pass marks another stream or ends, so
/// the loop runs at most once per stream.
fn close_over_added_streams<'a>(
    added_streams: &[(&'a str, rustc_hash::FxHashSet<String>)],
    marked: &mut BTreeSet<&'a str>,
) {
    let mut has_marked = true;
    while has_marked {
        has_marked = false;
        for (stream, inputs) in added_streams {
            if inputs.iter().any(|input| marked.contains(input.as_str())) {
                has_marked |= marked.insert(stream);
            }
        }
    }
}

/// Whether a kept input delivers updates and deletes of rows it delivered before the cut.
fn kept_input_carries_changes(
    candidate: &LaminarDB,
    target: &CompiledLocalTopology,
    name: &str,
) -> Result<bool, DbError> {
    if target.pipeline.streams.contains_key(name) {
        return Ok(target.outputs.changelog_carrying.contains(name));
    }
    if let Some((contract, _)) =
        candidate.resolve_registered_source_contract(name, &target.pipeline.sources)?
    {
        return Ok(contract.input_mode != SourceInputMode::AppendOnly);
    }
    Ok(candidate
        .catalog
        .get_source(name)
        .is_some_and(|source| !source.primary_key.is_empty()))
}

fn no_migration_to_abandon() -> DbError {
    DbError::InvalidOperation("no topology migration to abandon".into())
}

fn unrecorded_definitions() -> DbError {
    DbError::InvalidOperation(
        "the local catalog does not hold the definitions of the latest committed checkpoint: \
         start the pipeline once so it records them, then migrate"
            .into(),
    )
}
