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
use laminar_sql::parser::parse_streaming_sql;

use super::migration::{by_name, migration_statements, CatalogChange};
use super::restatement::{defines_exactly, CatalogDefinition};
use super::{
    catalog_error, is_migration_uncommitted, latest_committed_outcome, LocalCatalog, Restatement,
    TopologyMigrationReceipt,
};
use crate::db::{DbState, LaminarDB, RuntimeMode};
use crate::error::DbError;
use crate::handle::ExecuteResult;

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

/// A definition of the declaration and its statement.
struct DeclaredDefinition {
    definition: CatalogDefinition,
    sql: String,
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
    /// declared change nothing, and changes migrations have made since then stand.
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
        let definitions = definitions.to_owned();
        self.detached_topology_change(move |db| async move {
            db.apply_declared_definitions(&definitions).await
        })
        .await
    }

    async fn apply_declared_definitions(
        self: &Arc<Self>,
        definitions: &str,
    ) -> Result<TopologyDeclaration, DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        let Some(catalog) = self.declared_catalog().await? else {
            return Ok(TopologyDeclaration::Uncataloged);
        };
        match plan_declaration(&catalog, &declared_definitions(definitions)?)? {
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
        let parsed = parse_streaming_sql(statement)?;
        let [parsed] = parsed.as_slice() else {
            return Err(DbError::InvalidOperation(format!(
                "'{statement}' is not one statement"
            )));
        };
        let Some((definition, _)) = CatalogDefinition::of(parsed)? else {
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
    catalog: &LocalTopologyCatalog,
    declared: &[DeclaredDefinition],
) -> Result<DeclarationPlan, DbError> {
    let definitions = declared
        .iter()
        .map(|declared| &declared.definition)
        .collect::<Vec<_>>();
    if defines_exactly(&definitions, &catalog.bootstrap.entries) {
        return Ok(DeclarationPlan::Unchanged);
    }
    let latest = by_name(&catalog.latest.entries);
    let declared_by_name = definitions
        .iter()
        .map(|definition| (definition.canonical_name.as_str(), *definition))
        .collect::<BTreeMap<_, _>>();
    refuse_undone_migrations(
        &latest,
        &by_name(&catalog.bootstrap.entries),
        &declared_by_name,
    )?;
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
    if defines_exactly(&definitions, &catalog.latest.entries) {
        return Ok(DeclarationPlan::Rebase);
    }
    let drops = catalog
        .latest
        .entries
        .iter()
        .rev()
        .filter(|entry| !declared_by_name.contains_key(entry.canonical_name.as_str()))
        .map(drop_statement);
    let creates = declared
        .iter()
        .filter(|declared| !latest.contains_key(declared.definition.canonical_name.as_str()))
        .map(|declared| declared.sql.clone());
    let statements = drops.chain(creates).collect::<Vec<_>>();
    let statements = statements.iter().map(String::as_str).collect::<Vec<_>>();
    Ok(DeclarationPlan::Migrate(migration_statements(&statements)?))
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
