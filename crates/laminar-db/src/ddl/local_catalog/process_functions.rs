//! The process functions of a local catalog.
//!
//! At first the entries of a catalog do not name them: every registered function runs. The first
//! migration that adds or drops one records a version that names those that run, then its own.
//! From then on the entries decide, and registering a function only makes it known.

use std::collections::{BTreeMap, BTreeSet};

use laminar_core::catalog::{
    CatalogManifestEntry, CatalogObjectKind, LocalTopologyBootstrap, LocalTopologyCatalog,
    LocalTopologyLog, LocalTopologyVersion,
};
use laminar_core::checkpoint::{
    CheckpointStore, CommittedCheckpointIndex, ObjectStoreCheckpointStore, StateFrameKey,
};
use laminar_sql::parser::parse_streaming_sql;

use super::migration::CatalogChange;
use super::{catalog_error, latest_committed_cut, LocalCatalog};
use crate::connector_manager::FunctionStart;
use crate::db::{DbState, LaminarDB};
use crate::error::DbError;
use crate::process_function::{ProcessFunctionDescriptor, ProcessFunctionRegistration};

/// The entries that define a topology, with the functions that it runs among them.
pub(super) struct NamedDefinitions {
    pub(super) entries: Vec<CatalogManifestEntry>,
    pub(super) process_functions: BTreeMap<String, serde_json::Value>,
}

impl NamedDefinitions {
    pub(super) fn without_functions(self) -> Vec<CatalogManifestEntry> {
        let Self {
            mut entries,
            process_functions,
        } = self;
        entries.retain(|entry| !process_functions.contains_key(&entry.canonical_name));
        entries
    }

    pub(super) fn function_entries(&self) -> Vec<CatalogManifestEntry> {
        let entries = self.entries.iter();
        let functions =
            entries.filter(|entry| self.process_functions.contains_key(&entry.canonical_name));
        functions.cloned().collect()
    }
}

fn recorded_manifest(function: &ProcessFunctionRegistration) -> Result<serde_json::Value, DbError> {
    let manifest = function.descriptor.to_manifest_json()?;
    serde_json::from_slice(&manifest)
        .map_err(|error| DbError::Checkpoint(format!("record process function: {error}")))
}

impl LaminarDB {
    /// Whether the definitions of this database are versions of a local catalog.
    pub(crate) fn keeps_local_catalog(&self) -> bool {
        matches!(
            *self.local_catalog.lock(),
            LocalCatalog::Bound(_) | LocalCatalog::Appending
        )
    }

    /// Whether the entries of the local catalog name the process functions that run.
    pub(crate) fn local_catalog_names_functions(&self) -> bool {
        let state = self.local_catalog.lock();
        let latest = match &*state {
            LocalCatalog::Restating(restatement) => &restatement.catalog().latest,
            LocalCatalog::Bound(catalog) => &catalog.latest,
            LocalCatalog::Unread
            | LocalCatalog::OutOfScope
            | LocalCatalog::Unbound
            | LocalCatalog::Appending => return false,
        };
        latest.process_functions.is_some()
    }

    /// Know every function that `version` names, also one that this process has not registered:
    /// a migration can drop it, and nothing can run it.
    pub(super) fn know_recorded_functions(
        &self,
        version: &LocalTopologyVersion,
    ) -> Result<(), DbError> {
        let mut manager = self.connector_manager.lock();
        for (name, manifest) in version.process_functions.iter().flatten() {
            if manager.registered_process_function(name).is_some() {
                continue;
            }
            let undefined = || {
                DbError::Checkpoint(format!(
                    "the local catalog has no definition of process function '{name}'"
                ))
            };
            let mut entries = version.entries.iter();
            let entry = entries
                .find(|entry| entry.canonical_name == *name)
                .ok_or_else(undefined)?;
            let manifest = manifest.to_string();
            let descriptor = ProcessFunctionDescriptor::from_manifest_json(manifest.as_bytes())?;
            let function = ProcessFunctionRegistration::without_handler(&entry.ddl, descriptor)?
                .ok_or_else(undefined)?;
            manager.register_process_function(function, FunctionStart::Statement);
        }
        Ok(())
    }

    /// Forget the functions that only the catalog held and that no longer run.
    pub(super) fn forget_dropped_recorded_functions(&self) {
        let mut manager = self.connector_manager.lock();
        let dropped = manager
            .registered_process_functions()
            .filter(|function| {
                function.handler.is_none() && !manager.runs_process_function(&function.output_name)
            })
            .map(|function| function.output_name.clone())
            .collect::<Vec<_>>();
        for function in dropped {
            manager.unregister_process_function(&function);
        }
    }

    /// The registered functions that ran when `cut` was taken with a catalog that does not name
    /// them: each has saved a frame in every checkpoint.
    pub(super) async fn functions_of_unnamed_cut(
        &self,
        cut: &CommittedCheckpointIndex,
    ) -> Result<BTreeSet<String>, DbError> {
        let registered = self.registered_functions();
        if registered.is_empty() {
            return Ok(registered);
        }
        let store = self.checkpoint_object_store()?.ok_or_else(|| {
            DbError::Checkpoint("the local catalog has no checkpoint store".into())
        })?;
        let mut store = ObjectStoreCheckpointStore::new(store, "")
            .with_key_group_count(self.checkpoint_key_groups());
        let checkpoint = self.config.checkpoint.as_ref();
        if let Some(limit) = checkpoint.and_then(|checkpoint| checkpoint.max_node_data_bytes) {
            store = store.with_max_node_data_bytes(limit)?;
        }
        let mut ran = BTreeSet::new();
        for participant in &cut.participants {
            let manifest = store
                .load_manifest_verified(
                    participant.participant_id,
                    cut.checkpoint_id,
                    participant.manifest_len,
                    &participant.manifest_sha256,
                )
                .await?
                .ok_or_else(|| {
                    DbError::Checkpoint("the latest committed checkpoint has no manifest".into())
                })?;
            for frame in &manifest.state_frames {
                let StateFrameKey::OperatorWhole { operator_id } = &frame.key else {
                    continue;
                };
                let operator = operator_id.strip_prefix("graph:");
                ran.extend(operator.and_then(|name| registered.get(name)).cloned());
            }
        }
        Ok(ran)
    }

    /// The functions that run with `latest`, the catalog's latest version.
    pub(super) async fn functions_of_latest(
        &self,
        latest: &LocalTopologyVersion,
    ) -> Result<BTreeSet<String>, DbError> {
        if latest.process_functions.is_none() && DbState::load(&self.state) != DbState::Created {
            return Ok(self.running_functions());
        }
        let root = self.local_namespace_root()?;
        match latest_committed_cut(&root).await? {
            Some(cut) => self.functions_of_parent(latest, &cut).await,
            None => Ok(self.running_functions()),
        }
    }

    /// The functions that ran with `parent` when `cut` was taken. Its entries name them, or the cut
    /// tells them.
    pub(super) async fn functions_of_parent(
        &self,
        parent: &LocalTopologyVersion,
        cut: &CommittedCheckpointIndex,
    ) -> Result<BTreeSet<String>, DbError> {
        match &parent.process_functions {
            Some(named) => Ok(named.keys().cloned().collect()),
            None => self.functions_of_unnamed_cut(cut).await,
        }
    }

    /// The definitions of `parent`, with the `functions` that run with it among them: where its
    /// entries name them, or each right after what it reads.
    pub(super) fn definitions_naming(
        &self,
        parent: &LocalTopologyVersion,
        functions: &BTreeSet<String>,
    ) -> Result<NamedDefinitions, DbError> {
        if let Some(process_functions) = &parent.process_functions {
            return Ok(NamedDefinitions {
                entries: parent.entries.clone(),
                process_functions: process_functions.clone(),
            });
        }
        let manager = self.connector_manager.lock();
        let mut named = NamedDefinitions {
            entries: Vec::with_capacity(parent.entries.len() + functions.len()),
            process_functions: BTreeMap::new(),
        };
        for entry in &parent.entries {
            named.entries.push(entry.clone());
            for function in manager.process_functions_over(&entry.canonical_name, functions) {
                let name = &function.output_name;
                named.entries.push(CatalogManifestEntry {
                    schema_binding: None,
                    canonical_name: name.clone(),
                    kind: CatalogObjectKind::Stream,
                    catalog_generation: 1,
                    ddl: function.main_output_ddl()?,
                });
                let manifest = recorded_manifest(function)?;
                named.process_functions.insert(name.clone(), manifest);
            }
        }
        let mut functions = functions.iter();
        match functions.find(|name| !named.process_functions.contains_key(*name)) {
            Some(name) => Err(DbError::Checkpoint(format!(
                "the local catalog does not hold what process function '{name}' reads"
            ))),
            None => Ok(named),
        }
    }

    /// Install `definitions` in this candidate.
    pub(super) async fn install_named_definitions(
        &self,
        definitions: &NamedDefinitions,
    ) -> Result<(), DbError> {
        self.start_functions_with_input(&BTreeSet::new());
        self.install_remaining_entries(&definitions.entries, 0)
            .await
    }

    /// Let the creation of its input start each of `functions`, and a statement every other one.
    pub(super) fn start_functions_with_input(&self, functions: &BTreeSet<String>) {
        self.connector_manager.lock().start_with_input(functions);
    }

    /// `statement` as the catalog keeps it: one that creates a process function binds it to what
    /// the stored state of the registered one depends on.
    pub(super) fn catalog_statement(&self, statement: &str) -> Result<String, DbError> {
        let parsed = parse_streaming_sql(statement)?;
        let [parsed] = parsed.as_slice() else {
            return Err(DbError::InvalidOperation(format!(
                "'{statement}' is not one statement"
            )));
        };
        match self.process_function_created_by(parsed)? {
            Some(function) => function.main_output_ddl(),
            None => Ok(statement.to_owned()),
        }
    }

    /// Refuse a migration that leaves out a function that this process registered before its
    /// start: the entries that it records would not name the function, and the next start would
    /// run it.
    pub(super) fn refuse_functions_beside_the_catalog(
        &self,
        running: &BTreeSet<String>,
    ) -> Result<(), DbError> {
        let manager = self.connector_manager.lock();
        let mut functions = manager.process_functions_started_by(FunctionStart::Input);
        let Some(function) = functions.find(|function| !running.contains(&function.output_name))
        else {
            return Ok(());
        };
        let (output, input) = (&function.output_name, &function.input_name);
        Err(DbError::InvalidOperation(format!(
            "process function '{output}' is registered, and the latest checkpoint was taken \
             without it: add CREATE STREAM {output} AS SELECT * FROM laminar_process('{input}') to \
             the migration, or do not register the function"
        )))
    }

    /// Make `version`, which names the functions, the installed definitions. They hold everything
    /// else already. A function that they do not name stops being published, and from now on only a
    /// statement starts one.
    fn install_function_names(&self, version: &LocalTopologyVersion) -> Result<(), DbError> {
        let published = self
            .connector_manager
            .lock()
            .process_functions_from_last_reader();
        for name in published
            .iter()
            .filter(|name| !version.names_function(name))
        {
            self.rollback_catalog_create(
                name,
                CatalogObjectKind::Stream,
                "naming the process functions",
            )?;
        }
        let entries = version.entries.iter();
        let definitions = entries.map(|entry| (entry.canonical_name.clone(), entry.ddl.clone()));
        let mut manager = self.connector_manager.lock();
        manager.replace_ddl(definitions);
        manager.start_with_input(&BTreeSet::new());
        Ok(())
    }

    /// The installed definitions, which name the functions that run.
    pub(super) fn named_definitions(&self) -> Result<NamedDefinitions, DbError> {
        let entries = self.catalog_ddl_inventory()?;
        let manager = self.connector_manager.lock();
        let functions = manager.running_process_functions();
        let manifests = functions
            .map(|function| Ok((function.output_name.clone(), recorded_manifest(function)?)));
        Ok(NamedDefinitions {
            entries,
            process_functions: manifests.collect::<Result<_, DbError>>()?,
        })
    }

    /// The main outputs of the functions that this process knows.
    pub(super) fn registered_functions(&self) -> BTreeSet<String> {
        let manager = self.connector_manager.lock();
        let functions = manager.registered_process_functions();
        functions
            .map(|function| function.output_name.clone())
            .collect()
    }

    /// The main outputs of the functions that run.
    pub(super) fn running_functions(&self) -> BTreeSet<String> {
        let manager = self.connector_manager.lock();
        let functions = manager.running_process_functions();
        functions
            .map(|function| function.output_name.clone())
            .collect()
    }

    /// Record and install the version after `catalog`'s latest that names the functions which run
    /// with it, as `named` lists them, and changes nothing else. Callers hold the topology lock.
    pub(super) async fn record_named_functions(
        &self,
        log: &LocalTopologyLog,
        catalog: LocalTopologyCatalog,
        named: NamedDefinitions,
        change: &mut CatalogChange<'_>,
    ) -> Result<LocalTopologyCatalog, DbError> {
        let version = log
            .append(
                Some(&catalog.latest),
                named.entries,
                Some(named.process_functions),
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .map_err(|error| change.fail(&error))?;
        let catalog = catalog
            .followed_by(version)
            .map_err(|error| catalog_error(&error))?;
        self.install_function_names(&catalog.latest)?;
        *self.local_catalog.lock() = LocalCatalog::Bound(catalog.clone());
        Ok(catalog)
    }
}
