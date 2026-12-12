//! Definitions issued before the first start of a process whose checkpoint has committed.
//!
//! Each must define the same object as the catalog's entry of that name, in the latest version
//! or in the bootstrap; layout and `IF NOT EXISTS` do not matter. A definition the latest version
//! holds installs that version's entries up to it, in catalog order, so whatever an application
//! registers between statements is there when needed. The start then requires the definitions
//! to be all of one version, in any order, and installs the rest of the latest.

use futures::FutureExt;
use laminar_core::catalog::{CatalogManifestEntry, CatalogObjectKind, LocalTopologyCatalog};
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};

use super::LocalCatalog;
use crate::db::{CatalogBootstrapGuard, LaminarDB, CATALOG_MANIFEST_REPLAY};
use crate::ddl::catalog::committed_topology_error;
use crate::ddl::schema_resolution::RESOLVED_SCHEMA;
use crate::error::DbError;
use crate::handle::{DdlInfo, ExecuteResult};
use crate::recovery_manager::{checkpoint_error, START_OVER};

/// The definitions a process whose checkpoint has committed issued before its first start.
pub(crate) struct Restatement {
    catalog: LocalTopologyCatalog,
    definitions: Vec<CatalogDefinition>,
    installed: usize,
}

/// The definition a statement gives a catalog object, compared with catalog entries by name,
/// kind and parsed definition.
pub(super) struct CatalogDefinition {
    pub(super) canonical_name: String,
    pub(super) kind: CatalogObjectKind,
    statement: StreamingStatement,
}

impl CatalogDefinition {
    /// The definition `statement` gives its catalog object, with the statement's type, or `None`
    /// for a statement that defines no catalog object.
    pub(super) fn of(
        statement: &StreamingStatement,
    ) -> Result<Option<(Self, &'static str)>, DbError> {
        Ok(crate::db::catalog_create_identity(statement)?.map(
            |(canonical_name, kind, statement_type)| {
                let definition = Self {
                    canonical_name,
                    kind,
                    statement: statement.clone().into_definition(),
                };
                (definition, statement_type)
            },
        ))
    }

    pub(super) fn defines(&self, entry: &CatalogManifestEntry) -> bool {
        if entry.canonical_name != self.canonical_name || entry.kind != self.kind {
            return false;
        }
        let Ok(mut statements) = parse_streaming_sql(&entry.ddl) else {
            return false;
        };
        statements.len() == 1
            && statements
                .pop()
                .map(StreamingStatement::into_definition)
                .as_ref()
                == Some(&self.statement)
    }
}

/// What the definitions issued before the latest version installs must restate.
#[derive(Clone, Copy)]
pub(crate) enum Restated {
    /// All of one version: a start runs exactly the definitions the catalog holds.
    OneVersion,
    /// All of one version, or none: a migration installs the latest version itself.
    OneVersionOrNone,
}

/// Where a restated definition stands in the catalog.
enum CatalogMatch {
    /// The latest version's entries the process has not installed yet, up to this definition.
    Install(Vec<CatalogManifestEntry>),
    /// Already installed, or held only by a bootstrap entry that a later version dropped.
    Acknowledge,
    /// No entry of that name defines it; whether the latest version holds the name.
    Differs { is_known_name: bool },
}

impl Restatement {
    pub(super) fn new(catalog: LocalTopologyCatalog) -> Self {
        Self {
            catalog,
            definitions: Vec::new(),
            installed: 0,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.definitions.is_empty()
    }

    pub(super) fn catalog(&self) -> &LocalTopologyCatalog {
        &self.catalog
    }

    fn find(&self, definition: &CatalogDefinition) -> CatalogMatch {
        let latest = &self.catalog.latest.entries;
        match latest.iter().position(|entry| definition.defines(entry)) {
            Some(index) if index >= self.installed => {
                CatalogMatch::Install(latest[self.installed..=index].to_vec())
            }
            Some(_) => CatalogMatch::Acknowledge,
            None if self
                .catalog
                .bootstrap
                .entries
                .iter()
                .any(|entry| definition.defines(entry)) =>
            {
                CatalogMatch::Acknowledge
            }
            None => CatalogMatch::Differs {
                is_known_name: latest
                    .iter()
                    .any(|entry| entry.canonical_name == definition.canonical_name),
            },
        }
    }

    fn accept(&mut self, definition: CatalogDefinition, newly_installed: usize) {
        self.installed += newly_installed;
        if !self
            .definitions
            .iter()
            .any(|known| known.canonical_name == definition.canonical_name)
        {
            self.definitions.push(definition);
        }
    }

    fn restates_one_version(&self) -> bool {
        defines_exactly(&self.definitions, &self.catalog.latest.entries)
            || defines_exactly(&self.definitions, &self.catalog.bootstrap.entries)
    }
}

/// Whether `definitions`, one per object, define exactly the objects of `entries`.
pub(super) fn defines_exactly(
    definitions: &[impl std::borrow::Borrow<CatalogDefinition>],
    entries: &[CatalogManifestEntry],
) -> bool {
    entries.len() == definitions.len()
        && entries.iter().all(|entry| {
            definitions
                .iter()
                .any(|known| known.borrow().defines(entry))
        })
}

impl LaminarDB {
    /// Before the first start after a commit, a definition restates the catalog: one it holds is
    /// installed or acknowledged, and any other change is refused, because the next start would
    /// refuse the checkpoint. Returns `None` for statements this does not decide.
    pub(crate) async fn restate_local_definition(
        &self,
        statement: &StreamingStatement,
    ) -> Result<Option<ExecuteResult>, DbError> {
        self.read_local_catalog().await?;
        let restated = {
            let state = self.local_catalog.lock();
            let LocalCatalog::Restating(restatement) = &*state else {
                return Ok(None);
            };
            CatalogDefinition::of(statement)?.map(|(definition, statement_type)| {
                (restatement.find(&definition), definition, statement_type)
            })
        };
        let Some((found, definition, statement_type)) = restated else {
            return if self.leaves_catalog_unchanged(statement)? {
                Ok(None)
            } else {
                Err(committed_topology_error("topology DDL"))
            };
        };
        let (result, newly_installed) = match found {
            CatalogMatch::Install(entries) => {
                let _topology = self.topology_ddl_lock.write().await;
                (self.install_local_entries(&entries).await?, entries.len())
            }
            CatalogMatch::Acknowledge => {
                let acknowledged = ExecuteResult::Ddl(DdlInfo {
                    statement_type: statement_type.to_string(),
                    object_name: definition.canonical_name.clone(),
                    #[cfg(feature = "cluster")]
                    topology_operation: None,
                    applied: false,
                });
                (acknowledged, 0)
            }
            CatalogMatch::Differs { is_known_name } => {
                let relation = if is_known_name {
                    "differs from the definition"
                } else {
                    "is not among the definitions"
                };
                return Err(DbError::Pipeline(format!(
                    "[LDB-6043] {statement_type} '{}' {relation} the committed checkpoint was \
                     taken with; keep the definitions it was taken with, or {START_OVER}",
                    definition.canonical_name
                )));
            }
        };
        if let LocalCatalog::Restating(restatement) = &mut *self.local_catalog.lock() {
            restatement.accept(definition, newly_installed);
        }
        Ok(Some(result))
    }

    /// Install the rest of the latest version once a checkpoint has committed. The definitions
    /// issued so far must satisfy `restated`. Callers hold the topology lock.
    pub(crate) async fn install_latest_local_catalog(
        &self,
        restated: Restated,
    ) -> Result<(), DbError> {
        self.read_local_catalog().await?;
        let (installed, catalog) = {
            let state = self.local_catalog.lock();
            let LocalCatalog::Restating(restatement) = &*state else {
                return Ok(());
            };
            let unrestated =
                matches!(restated, Restated::OneVersionOrNone) && restatement.is_empty();
            if !unrestated && !restatement.restates_one_version() {
                return Err(checkpoint_error(format!(
                    "the {} definitions issued before start are neither the {} the committed \
                     checkpoint was taken with nor the {} declared last, when the database first \
                     started or by a declared topology; issue all of either, or {START_OVER}",
                    restatement.definitions.len(),
                    restatement.catalog.latest.entries.len(),
                    restatement.catalog.bootstrap.entries.len(),
                )));
            }
            (restatement.installed, restatement.catalog.clone())
        };
        self.install_remaining_entries(&catalog.latest.entries, installed)
            .await?;
        *self.local_catalog.lock() = LocalCatalog::Bound(catalog);
        Ok(())
    }

    /// Install the entries after the first `installed`, which are in place, then require the
    /// catalog to hold exactly `entries` with their recorded generations.
    pub(super) async fn install_remaining_entries(
        &self,
        entries: &[CatalogManifestEntry],
        installed: usize,
    ) -> Result<(), DbError> {
        if installed < entries.len() {
            self.install_local_entries(&entries[installed..]).await?;
        }
        self.connector_manager
            .lock()
            .apply_catalog_generations(entries)?;
        if self.catalog_ddl_inventory()? != entries {
            return Err(checkpoint_error(
                "the installed definitions differ from the local catalog",
            ));
        }
        Ok(())
    }

    /// Create `entries` in order with their recorded contracts, removing them all again if one
    /// fails. Returns the last one's result.
    async fn install_local_entries(
        &self,
        entries: &[CatalogManifestEntry],
    ) -> Result<ExecuteResult, DbError> {
        let mut guard = CatalogBootstrapGuard::new(self);
        let mut last = None;
        for entry in entries {
            let result = CATALOG_MANIFEST_REPLAY
                .scope(
                    (),
                    RESOLVED_SCHEMA.scope(
                        entry.schema_binding.clone(),
                        self.execute_single_already_gated(&entry.ddl).boxed(),
                    ),
                )
                .await?;
            if !matches!(&result, ExecuteResult::Ddl(info) if info.applied && info.object_name == entry.canonical_name)
            {
                return Err(DbError::Checkpoint(format!(
                    "local catalog entry '{}' did not install exactly once",
                    entry.canonical_name
                )));
            }
            guard.record(entry.canonical_name.clone(), entry.kind);
            last = Some(result);
        }
        guard.sealed();
        last.ok_or_else(|| DbError::Checkpoint("no local catalog entries to install".into()))
    }
}
