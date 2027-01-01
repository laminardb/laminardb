//! Definitions declared as the whole topology of a checkpointed embedded or single-node database,
//! as a server declares its configuration file.
//!
//! The catalog's bootstrap holds the definitions last declared, so an object whose latest
//! definition differs from the bootstrap's was changed by a migration since. A declaration must
//! keep each such change, so it never discards state that a migration created. What is left to
//! change becomes one migration whose version is its own bootstrap.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use laminar_core::catalog::{
    CatalogManifestEntry, CatalogObjectKind, LocalTopologyBootstrap, LocalTopologyCatalog,
};

use super::migration::{by_name, migration_statements, CatalogChange};
use super::restatement::{defines_exactly, CatalogDefinition};
use super::{
    catalog_error, is_migration_uncommitted, latest_committed_outcome, parse_one_statement,
    LocalCatalog, Restatement, TopologyMigrationReceipt,
};
use crate::connector_manager::ConnectorManager;
use crate::db::{DbState, LaminarDB, RuntimeMode};
use crate::error::DbError;
use crate::handle::ExecuteResult;
use crate::process_function::defines_process_stream;

/// What declaring a topology did.
#[derive(Debug)]
pub enum TopologyDeclaration {
    /// The database keeps no local catalog: it does not checkpoint to a local directory, or no
    /// checkpoint has committed yet. Nothing was done; the definitions apply as statements.
    Uncataloged,
    /// The definitions are the topology already.
    Unchanged,
    /// The definitions were recorded as a topology migration.
    Migrated(Box<TopologyMigrationReceipt>),
}

/// What a declaration says about the process functions that it does not define.
#[derive(Clone, Copy)]
enum UndeclaredFunctions {
    /// Nothing: they stay as they are.
    Keep,
    /// That none runs.
    Drop,
}

/// A definition of the declaration and its statement.
struct DeclaredDefinition {
    definition: CatalogDefinition,
    sql: String,
}

/// The definitions that a declaration is compared with, those of the process functions among them.
struct DeclaredOver {
    latest: Vec<CatalogManifestEntry>,
    bootstrap: Vec<CatalogManifestEntry>,
    /// The functions of the latest version that are not compared, because the declaration leaves
    /// them as they are.
    left_alone: Vec<CatalogManifestEntry>,
}

/// What a declaration changes in the catalog.
enum DeclarationPlan {
    /// Nothing.
    Unchanged,
    /// The definitions are the latest version's but not the bootstrap's: record the latest
    /// version again as its own bootstrap.
    Rebase,
    /// Migrate with these statements.
    Migrate(Vec<String>),
}

impl LaminarDB {
    /// Make `definitions` the whole topology of a checkpointed embedded or single-node database:
    /// objects they do not define are dropped, and objects the topology lacks are created, as one
    /// topology migration (see [`LaminarDB::migrate_topology`]) whose catalog version the next
    /// start's definitions restate.
    ///
    /// `definitions` holds one `CREATE` statement per source, sink, stream, materialized view,
    /// table and lookup table. They are compared with the catalog by name, kind and definition;
    /// layout, comments and `IF NOT EXISTS` do not count. Definitions equal to the ones last
    /// declared change nothing, and changes migrations have made since then stand. A process
    /// function that they do not define stays as it is.
    ///
    /// A database without a local catalog returns [`TopologyDeclaration::Uncataloged`] without
    /// reading the definitions.
    ///
    /// # Errors
    /// Refuses, before recording anything or stopping the pipeline: a statement that is not such
    /// a definition, an object defined twice, an object whose definition differs from the running
    /// one (remove it, declare, then add it back changed, which starts it empty), and a
    /// declaration that would undo a change a migration made since the definitions were last
    /// declared (define each object as it is now, and leave out the ones a migration dropped).
    /// Every refusal and failure of [`LaminarDB::migrate_topology`] applies.
    pub async fn declare_topology(
        self: &Arc<Self>,
        definitions: &str,
    ) -> Result<TopologyDeclaration, DbError> {
        self.declare(definitions, UndeclaredFunctions::Keep).await
    }

    /// Whether the database keeps a local catalog, so that a declaration or a topology change
    /// migrates it: it is embedded or on a single node, and has committed a checkpoint in a local
    /// directory.
    ///
    /// # Errors
    /// Those of reading the catalog, and definitions issued since the start of the process that no
    /// catalog version holds.
    pub async fn has_topology_catalog(&self) -> Result<bool, DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        Ok(self.declared_catalog().await?.is_some())
    }

    /// Declare a topology as [`LaminarDB::declare_topology`] does, together with the process
    /// functions that run: `definitions` creates each with `CREATE STREAM output AS SELECT * FROM
    /// laminar_process('input')`, and a function that they do not create is dropped with its state.
    /// The function must be registered, and its statement may stand anywhere among the others.
    ///
    /// # Errors
    /// Those of [`LaminarDB::declare_topology`].
    pub async fn declare_topology_with_process_functions(
        self: &Arc<Self>,
        definitions: &str,
    ) -> Result<TopologyDeclaration, DbError> {
        self.declare(definitions, UndeclaredFunctions::Drop).await
    }

    async fn declare(
        self: &Arc<Self>,
        definitions: &str,
        undeclared: UndeclaredFunctions,
    ) -> Result<TopologyDeclaration, DbError> {
        let definitions = definitions.to_owned();
        self.detached_topology_change(move |db| async move {
            db.apply_declared_definitions(&definitions, undeclared)
                .await
        })
        .await
    }

    async fn apply_declared_definitions(
        self: &Arc<Self>,
        definitions: &str,
        undeclared: UndeclaredFunctions,
    ) -> Result<TopologyDeclaration, DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        let Some(catalog) = self.declared_catalog().await? else {
            return Ok(TopologyDeclaration::Uncataloged);
        };
        let declared = declared_definitions(definitions)?;
        let over = self
            .definitions_to_compare(&catalog, &declared, undeclared)
            .await?;
        let plan = plan_declaration(&over, &declared, &self.connector_manager)?;
        match plan {
            DeclarationPlan::Unchanged => Ok(TopologyDeclaration::Unchanged),
            DeclarationPlan::Rebase => {
                self.rebase_local_catalog(catalog).await?;
                Ok(TopologyDeclaration::Unchanged)
            }
            DeclarationPlan::Migrate(statements) => {
                match self
                    .migrate_locked_topology(&statements, LocalTopologyBootstrap::Restart)
                    .await?
                {
                    ExecuteResult::TopologyMigration(receipt) => {
                        Ok(TopologyDeclaration::Migrated(receipt))
                    }
                    _ => Ok(TopologyDeclaration::Unchanged),
                }
            }
        }
    }

    /// The versions of `catalog` that `declared` is compared with, without the functions that it
    /// leaves as they are.
    async fn definitions_to_compare(
        &self,
        catalog: &LocalTopologyCatalog,
        declared: &[DeclaredDefinition],
        undeclared: UndeclaredFunctions,
    ) -> Result<DeclaredOver, DbError> {
        let latest = self.definitions_of_latest(&catalog.latest).await?;
        let running = latest.function_entries();
        let declared_last = catalog.bootstrap_functions.as_ref().unwrap_or(&running);
        let mut bootstrap = catalog.bootstrap.entries.clone();
        if catalog.bootstrap.process_functions.is_none() {
            bootstrap.extend(declared_last.iter().cloned());
        }
        let mut over = DeclaredOver {
            latest: latest.entries,
            bootstrap,
            left_alone: Vec::new(),
        };
        if matches!(undeclared, UndeclaredFunctions::Keep) {
            let functions = running.iter().chain(declared_last);
            let mut left_alone = functions
                .map(|entry| entry.canonical_name.as_str())
                .collect::<BTreeSet<_>>();
            for declared in declared {
                left_alone.remove(declared.definition.canonical_name.as_str());
            }
            let is_compared =
                |entry: &CatalogManifestEntry| !left_alone.contains(entry.canonical_name.as_str());
            over.bootstrap.retain(is_compared);
            (over.latest, over.left_alone) = over.latest.into_iter().partition(is_compared);
        }
        Ok(over)
    }

    /// The catalog a declaration changes, or `None` without one. Callers hold the schema creation
    /// lock.
    async fn declared_catalog(&self) -> Result<Option<LocalTopologyCatalog>, DbError> {
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        if self.runtime_mode() != RuntimeMode::Local || self.config.checkpoint.is_none() {
            return Ok(None);
        }
        self.ensure_catalog_cleanup_unfenced("declaring a topology")?;
        self.read_local_catalog().await?;
        match &*self.local_catalog.lock() {
            LocalCatalog::Unread | LocalCatalog::OutOfScope | LocalCatalog::Unbound => {
                return Ok(None)
            }
            LocalCatalog::Restating(restatement) if restatement.is_empty() => {
                return Ok(Some(restatement.catalog().clone()))
            }
            LocalCatalog::Restating(_) => {
                return Err(DbError::InvalidOperation(
                    "declare the topology before issuing definitions".into(),
                ))
            }
            LocalCatalog::Bound(catalog) => return Ok(Some(catalog.clone())),
            LocalCatalog::Appending => {}
        }
        if latest_committed_outcome(&self.local_namespace_root()?)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        self.installed_local_catalog().await.map(Some)
    }

    /// Record the latest version again as its own bootstrap. A migration whose pipeline has not
    /// committed a checkpoint must stay the latest version: a stopped pipeline keeps it for its
    /// start, and a running one refuses the declaration until that checkpoint commits.
    async fn rebase_local_catalog(&self, catalog: LocalTopologyCatalog) -> Result<(), DbError> {
        if let Some(migration) = &catalog.latest.migration {
            if is_migration_uncommitted(&self.local_namespace_root()?, migration).await? {
                return match DbState::load(&self.state) {
                    DbState::Created => Ok(()),
                    DbState::Starting
                    | DbState::Running
                    | DbState::ShuttingDown
                    | DbState::Faulted
                    | DbState::Stopped => Err(DbError::InvalidOperation(format!(
                        "catalog version {} records a topology migration whose pipeline has not \
                         committed a checkpoint yet: declare the topology again once it has",
                        catalog.latest.sequence
                    ))),
                };
            }
        }
        let _topology = self.topology_ddl_lock.write().await;
        if self.is_closed() {
            return Err(DbError::Shutdown);
        }
        let log = self.local_topology_log()?;
        let mut change = CatalogChange::begin(self);
        let version = log
            .append(
                Some(&catalog.latest),
                catalog.latest.entries.clone(),
                catalog.latest.process_functions.clone(),
                LocalTopologyBootstrap::Restart,
                None,
            )
            .await
            .map_err(|error| change.fail(&error))?;
        let catalog = catalog
            .followed_by(version)
            .map_err(|error| catalog_error(&error))?;
        match &mut *self.local_catalog.lock() {
            LocalCatalog::Restating(restatement) => *restatement = Restatement::new(catalog),
            LocalCatalog::Bound(bound) => *bound = catalog,
            LocalCatalog::Unread
            | LocalCatalog::OutOfScope
            | LocalCatalog::Unbound
            | LocalCatalog::Appending => {}
        }
        change.finish();
        Ok(())
    }
}

/// Parse a declaration: one catalog definition per statement and per object.
fn declared_definitions(sql: &str) -> Result<Vec<DeclaredDefinition>, DbError> {
    let sql = crate::sql_utils::strip_comments(sql);
    let mut declared: Vec<DeclaredDefinition> = Vec::new();
    for statement in crate::sql_utils::split_statements(&sql) {
        let parsed = parse_one_statement(statement)?;
        let Some((definition, _)) = CatalogDefinition::of(&parsed)? else {
            return Err(DbError::Unsupported(format!(
                "a declared topology holds CREATE statements for sources, sinks, streams, \
                 materialized views, tables and lookup tables only, not '{statement}'"
            )));
        };
        if declared
            .iter()
            .any(|known| known.definition.canonical_name == definition.canonical_name)
        {
            return Err(DbError::InvalidOperation(format!(
                "the declared topology defines '{}' twice",
                definition.canonical_name
            )));
        }
        declared.push(DeclaredDefinition {
            definition,
            sql: statement.to_owned(),
        });
    }
    Ok(declared)
}

/// Compare a declaration with the catalog's latest version and its bootstrap.
fn plan_declaration(
    over: &DeclaredOver,
    declared: &[DeclaredDefinition],
    manager: &parking_lot::Mutex<ConnectorManager>,
) -> Result<DeclarationPlan, DbError> {
    let definitions = declared
        .iter()
        .map(|declared| &declared.definition)
        .collect::<Vec<_>>();
    if defines_exactly(&definitions, &over.bootstrap) {
        return Ok(DeclarationPlan::Unchanged);
    }
    let latest = by_name(&over.latest);
    let declared_by_name = definitions
        .iter()
        .map(|definition| (definition.canonical_name.as_str(), *definition))
        .collect::<BTreeMap<_, _>>();
    refuse_undone_migrations(&latest, &by_name(&over.bootstrap), &declared_by_name)?;
    for definition in &definitions {
        let running = latest.get(definition.canonical_name.as_str());
        if running.is_some_and(|entry| !definition.defines(entry)) {
            return Err(DbError::Unsupported(format!(
                "{} '{}' differs from the running definition, and a migration cannot change an \
                 object: remove it and declare, then add it back changed, which starts it empty",
                definition.kind, definition.canonical_name
            )));
        }
    }
    if defines_exactly(&definitions, &over.latest) {
        return Ok(DeclarationPlan::Rebase);
    }
    let is_declared = |entry: &&CatalogManifestEntry| {
        declared_by_name.contains_key(entry.canonical_name.as_str())
    };
    let (mut kept, dropped) = over.latest.iter().partition::<Vec<_>, _>(is_declared);
    kept.extend(&over.left_alone);
    let created = declared
        .iter()
        .filter(|declared| !latest.contains_key(declared.definition.canonical_name.as_str()))
        .collect::<Vec<_>>();
    let mut statements = Vec::from_iter(dropped.into_iter().rev().map(drop_statement));
    statements.extend(create_statements(&kept, created, &manager.lock())?);
    let statements = statements.iter().map(String::as_str).collect::<Vec<_>>();
    Ok(DeclarationPlan::Migrate(migration_statements(&statements)?))
}

/// The statements that create `created` over the `kept` objects: as they are declared, except that
/// each process function is created right after what it reads.
fn create_statements(
    kept: &[&CatalogManifestEntry],
    created: Vec<&DeclaredDefinition>,
    manager: &ConnectorManager,
) -> Result<Vec<String>, DbError> {
    let (functions, others) = created
        .into_iter()
        .partition::<Vec<_>, _>(|declared| declared.definition.creates_process_function());
    let mut functions = functions
        .into_iter()
        .map(|function| (function.definition.canonical_name.clone(), &function.sql))
        .collect::<BTreeMap<_, _>>();
    let names = functions.keys().cloned().collect::<BTreeSet<_>>();
    let mut functions_over = |inputs: Vec<String>| {
        let functions_over = manager.process_functions_over(inputs, &names).into_iter();
        functions_over
            .filter_map(|function| functions.remove(&function.output_name))
            .collect::<Vec<_>>()
    };
    let mut statements = Vec::new();
    for entry in kept {
        statements.extend(functions_over(published_names(entry, manager)?));
    }
    for declared in others {
        statements.push(&declared.sql);
        let name = declared.definition.canonical_name.clone();
        statements.extend(functions_over(vec![name]));
    }
    // The migration refuses these: they are not registered, or read what nothing declares.
    statements.extend(functions.into_values());
    Ok(statements.into_iter().cloned().collect())
}

/// The names under which `entry` can be read. The entry of a process function stands for all its
/// outputs.
fn published_names(
    entry: &CatalogManifestEntry,
    manager: &ConnectorManager,
) -> Result<Vec<String>, DbError> {
    let name = &entry.canonical_name;
    let is_function = defines_process_stream(&parse_one_statement(&entry.ddl)?)?;
    let function = manager
        .registered_process_function(name)
        .filter(|_| is_function);
    Ok(function.map_or_else(
        || vec![name.clone()],
        |function| function.output_names().collect(),
    ))
}

/// Refuse a declaration that would undo a change a migration made after the bootstrap: each
/// object the latest version defines differently from the bootstrap must be declared as the
/// latest defines it, or left out if the latest dropped it.
fn refuse_undone_migrations(
    latest: &BTreeMap<&str, &CatalogManifestEntry>,
    bootstrap: &BTreeMap<&str, &CatalogManifestEntry>,
    declared: &BTreeMap<&str, &CatalogDefinition>,
) -> Result<(), DbError> {
    let names = latest
        .keys()
        .chain(bootstrap.keys())
        .collect::<BTreeSet<_>>();
    let undone = names
        .into_iter()
        .filter(|name| {
            let running = latest.get(*name);
            let migrated = match (running, bootstrap.get(*name)) {
                (Some(running), Some(bootstrap)) => {
                    !running.is_same_object(bootstrap) || running.ddl != bootstrap.ddl
                }
                (None, None) => false,
                _ => true,
            };
            if !migrated {
                return false;
            }
            match (running, declared.get(*name)) {
                (Some(running), Some(definition)) => !definition.defines(running),
                (None, None) => false,
                _ => true,
            }
        })
        .copied()
        .collect::<Vec<_>>();
    if undone.is_empty() {
        return Ok(());
    }
    Err(DbError::InvalidOperation(format!(
        "the declared topology would undo what topology migrations changed since the definitions \
         were last declared, for {}: declare each object as it runs now, and leave out the ones \
         a migration dropped",
        undone.join(", ")
    )))
}

/// The statement that drops `entry`'s object, naming it exactly.
fn drop_statement(entry: &CatalogManifestEntry) -> String {
    let keyword = match entry.kind {
        CatalogObjectKind::Source => "SOURCE",
        CatalogObjectKind::Sink => "SINK",
        CatalogObjectKind::Table => "TABLE",
        CatalogObjectKind::LookupTable => "LOOKUP TABLE",
        CatalogObjectKind::Stream => "STREAM",
        CatalogObjectKind::MaterializedView => "MATERIALIZED VIEW",
    };
    let name = sqlparser::ast::Ident::with_quote('"', entry.canonical_name.as_str());
    format!("DROP {keyword} {name}")
}
