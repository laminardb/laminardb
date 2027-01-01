//! Resolve and admit a private catalog, seal it, then install its committed contracts.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::Ordering;

use futures::FutureExt;
use laminar_core::cluster::control::{CatalogManifest, CatalogObjectKind, LeaderProof};
use laminar_sql::parser::{parse_streaming_sql, StreamingStatement};

use super::{
    validate_cluster_catalog_create, CatalogBootstrapGuard, DbState, LaminarDB, CATALOG_BOOTSTRAP,
};
use crate::error::DbError;
use crate::handle::ExecuteResult;
use crate::process_function::lacks_contract;

type BootstrapEntry = (String, StreamingStatement, String, CatalogObjectKind);

impl LaminarDB {
    /// Resolve, validate and durably seal the complete startup catalog before activation.
    /// Existing sealed catalogs accept their unchanged original definitions without discovery.
    /// The outputs of registered process functions need no definition: the engine adds the missing
    /// ones, those of a function directly after its input. Once the catalog is sealed it decides
    /// which functions run, and each of those must be registered before this call. A registered
    /// function that it lacks is only offered, for a later `CREATE STREAM`. Nodes with different
    /// handlers for a function that runs refuse to exchange rows: after every node has stopped, all
    /// of them may register a new handler version over the same state and outputs.
    ///
    /// # Errors
    /// Rejects divergent definitions, unsupported plans, stale leader authority and failed sealing.
    /// Authorized external preparation may leave unused artifacts if publication fails.
    pub async fn execute_cluster_bootstrap_batch(
        &self,
        sql: &[String],
    ) -> Result<Vec<ExecuteResult>, DbError> {
        let _creation = self.schema_creation_lock.lock().await;
        {
            let _catalog = self.topology_ddl_lock.read().await;
            self.ensure_bootstrap_available()?;
        }
        self.connector_registry.freeze();
        let parsed = parse_bootstrap(self, sql)?;
        // No catalog lock spans discovery or object-store I/O. The creation gate serializes DDL.
        if let Some(manifest) = self.restore_catalog_from_manifest().boxed().await? {
            return self
                .validate_sealed_topology_bootstrap(&manifest, &parsed)
                .await;
        }
        let parsed = with_process_outputs(self, parsed)?;
        let store = self.catalog_manifest_store.lock().clone().ok_or_else(|| {
            DbError::Pipeline("cluster catalog manifest store is not configured".into())
        })?;
        let controller = self.cluster_controller.lock().clone().ok_or_else(|| {
            DbError::Pipeline(
                "[LDB-6043] cluster catalog bootstrap requires a cluster controller".into(),
            )
        })?;
        let proof = controller
            .capture_catalog_bootstrap_proof()
            .ok_or_else(|| {
                DbError::Pipeline(
                    "[LDB-6043] cluster catalog bootstrap requires the active durable leader lease"
                        .into(),
                )
            })?;
        self.recheck_unsealed_bootstrap(&proof)?;
        let candidate = self.isolated_topology_catalog()?;
        for (sql, statement, name, _) in &parsed {
            let result = CATALOG_BOOTSTRAP
                .scope((), candidate.execute_parsed_single(sql, statement).boxed())
                .await?;
            if !matches!(result, ExecuteResult::Ddl(ref info) if info.applied && info.object_name == *name)
            {
                return Err(DbError::Pipeline(format!(
                    "candidate definition '{name}' did not apply exactly once"
                )));
            }
            self.recheck_unsealed_bootstrap(&proof)?;
        }
        candidate.require_cataloged_process_outputs()?;
        // Reuse the startup compiler, including exact delivery, topology and mutation admission.
        let complete_connector_graph = {
            let manager = candidate.connector_manager.lock();
            manager.sources().len() == candidate.catalog.list_sources().len()
                && manager
                    .sinks()
                    .values()
                    .all(|sink| sink.connector_type.is_some())
        };
        if complete_connector_graph {
            candidate.plan_topology_graph().await?;
        } else if candidate
            .connector_manager
            .lock()
            .sinks()
            .values()
            .any(|sink| sink.connector_type.is_some())
        {
            return Err(DbError::Unsupported("external sink preparation requires a complete admitted connector graph; catalog ingress sources cannot prove external delivery".into()));
        }
        self.recheck_unsealed_bootstrap(&proof)?;
        self.prepare_bootstrap_sinks(&candidate, &proof).await?;
        let manifest = CatalogManifest::new(candidate.catalog_manifest_inventory()?)
            .map_err(|error| DbError::Pipeline(format!("invalid resolved catalog: {error}")))?;
        #[cfg(test)]
        let gate = { self.catalog_seal_gate.lock().clone() };
        #[cfg(test)]
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        self.recheck_unsealed_bootstrap(&proof)?;
        store
            .seal(&manifest, &proof)
            .boxed()
            .await
            .map_err(|error| DbError::Pipeline(format!("catalog manifest seal failed: {error}")))?;
        self.recheck_unsealed_bootstrap(&proof)?;
        let _catalog = self.topology_ddl_lock.write().await;
        self.recheck_unsealed_bootstrap(&proof)?;
        self.install_bootstrap(&manifest, &parsed).await
    }

    fn ensure_bootstrap_available(&self) -> Result<(), DbError> {
        self.ensure_catalog_cleanup_unfenced("cluster catalog bootstrap")?;
        self.ensure_coordinated_recovery_mutation_unfenced("cluster catalog bootstrap")?;
        if self.shutdown.load(Ordering::Acquire) {
            return Err(DbError::Shutdown);
        }
        if DbState::load(&self.state) != DbState::Created {
            return Err(DbError::InvalidOperation(
                "cluster catalog bootstrap is only valid before pipeline startup".into(),
            ));
        }
        Ok(())
    }

    fn recheck_unsealed_bootstrap(&self, proof: &LeaderProof) -> Result<(), DbError> {
        self.ensure_bootstrap_available()?;
        self.validate_catalog_seal_authority(Some(proof))?;
        if !self.catalog_manifest_inventory()?.is_empty() {
            return Err(DbError::Pipeline(
                "cannot seal a new cluster catalog over uncommitted local topology".into(),
            ));
        }
        Ok(())
    }

    async fn prepare_bootstrap_sinks(
        &self,
        candidate: &LaminarDB,
        proof: &LeaderProof,
    ) -> Result<(), DbError> {
        let registrations = candidate.connector_manager.lock().sinks().clone();
        let mut names: Vec<_> = registrations.keys().collect();
        names.sort_unstable();
        for name in names {
            self.recheck_unsealed_bootstrap(proof)?;
            candidate
                .prepare_registered_sink(&registrations[name])
                .await?;
        }
        Ok(())
    }

    async fn install_bootstrap(
        &self,
        manifest: &CatalogManifest,
        parsed: &[BootstrapEntry],
    ) -> Result<Vec<ExecuteResult>, DbError> {
        let mut guard = CatalogBootstrapGuard::new(self);
        let mut results = Vec::with_capacity(parsed.len());
        for ((sql, statement, name, kind), entry) in parsed.iter().zip(&manifest.entries) {
            let result = CATALOG_BOOTSTRAP
                .scope(
                    (),
                    crate::ddl::schema_resolution::RESOLVED_SCHEMA.scope(
                        entry.schema_binding.clone(),
                        self.execute_parsed_single(sql, statement).boxed(),
                    ),
                )
                .await?;
            if !matches!(&result, ExecuteResult::Ddl(info) if info.applied && info.object_name == *name)
            {
                return Err(DbError::Pipeline(format!(
                    "cluster catalog create '{name}' did not apply exactly once"
                )));
            }
            guard.record(name.clone(), *kind);
            results.push(result);
        }
        if self.reconcile_catalog_manifest_inventory(manifest)? != manifest.entries {
            return Err(DbError::Pipeline(
                "installed catalog differs from its sealed schema contracts".into(),
            ));
        }
        guard.sealed();
        Ok(results)
    }
}

fn parse_bootstrap(db: &LaminarDB, sql: &[String]) -> Result<Vec<BootstrapEntry>, DbError> {
    if sql.len() > 4096
        || sql
            .iter()
            .map(String::len)
            .try_fold(0_usize, usize::checked_add)
            .is_none_or(|size| size > 8 * 1024 * 1024)
    {
        return Err(DbError::InvalidOperation(
            "catalog bootstrap exceeds 4096 entries or 8 MiB of original SQL".into(),
        ));
    }
    let sql = sql
        .iter()
        .flat_map(|batch| crate::sql_utils::split_statements(batch));
    let entries = sql
        .map(|sql| parse_bootstrap_entry(db, sql))
        .collect::<Result<Vec<_>, _>>()?;
    require_distinct_names(&entries)?;
    Ok(entries)
}

/// `entries` with the outputs of the registered functions that they lack, those of a function right
/// after its input. A statement as a user writes it stands for all outputs of its function.
fn with_process_outputs(
    db: &LaminarDB,
    entries: Vec<BootstrapEntry>,
) -> Result<Vec<BootstrapEntry>, DbError> {
    let mut functions = {
        let manager = db.connector_manager.lock();
        let functions = manager.registered_process_functions().cloned();
        functions
            .map(|function| (function.output_name.clone(), function))
            .collect::<BTreeMap<_, _>>()
    };
    let mut pending = Vec::with_capacity(entries.len());
    for entry in entries {
        let (_, statement, name, _) = &entry;
        if lacks_contract(statement)? {
            db.process_function_created_by(statement)?;
        } else {
            functions.remove(name);
            pending.push(entry);
        }
    }
    pending.reverse();
    let mut entries = Vec::new();
    while let Some(entry) = pending.pop() {
        let (_, _, name, _) = &entry;
        let readers = functions.extract_if(.., |_, function| function.input_name == *name);
        let mut outputs = Vec::new();
        for (_, function) in readers {
            for sql in function.catalog_statements()? {
                outputs.push(parse_bootstrap_entry(db, &sql)?);
            }
        }
        pending.extend(outputs.into_iter().rev());
        entries.push(entry);
    }
    if let Some((output, function)) = functions.first_key_value() {
        return Err(DbError::InvalidOperation(format!(
            "process function '{output}' reads '{}', which the catalog of the cluster does not define",
            function.input_name
        )));
    }
    require_distinct_names(&entries)?;
    Ok(entries)
}

fn require_distinct_names(entries: &[BootstrapEntry]) -> Result<(), DbError> {
    if entries.len() > 4096 {
        return Err(DbError::InvalidOperation(
            "catalog bootstrap exceeds 4096 parsed entries".into(),
        ));
    }
    let mut names = HashSet::new();
    match entries.iter().find(|(_, _, name, _)| !names.insert(name)) {
        Some((_, _, name, _)) => Err(DbError::InvalidOperation(format!(
            "cluster bootstrap defines '{name}' more than once"
        ))),
        None => Ok(()),
    }
}

fn parse_bootstrap_entry(db: &LaminarDB, sql: &str) -> Result<BootstrapEntry, DbError> {
    let [statement] = <[_; 1]>::try_from(parse_streaming_sql(sql)?).map_err(|_| {
        DbError::InvalidOperation(
            "cluster bootstrap entries must contain exactly one SQL statement".into(),
        )
    })?;
    let (name, kind, _) = validate_cluster_catalog_create(db, sql, &statement)?;
    Ok((sql.to_owned(), statement, name, kind))
}

impl LaminarDB {
    pub(crate) fn preflight_cluster_catalog_mutation(
        &self,
        sql: &str,
        statement: &StreamingStatement,
    ) -> Result<(), DbError> {
        if !super::is_topology_ddl(statement) || super::catalog_manifest_replay_active() {
            return Ok(());
        }
        let store_configured = self.catalog_manifest_store.lock().is_some();
        if !store_configured && !self.is_cluster_runtime() {
            return Ok(());
        }
        validate_cluster_catalog_create(self, sql, statement)?;
        if !store_configured && !super::catalog_bootstrap_active() {
            return Err(DbError::Pipeline(
                "cluster topology DDL requires a catalog manifest store".into(),
            ));
        }
        if !super::catalog_bootstrap_active() {
            return Err(DbError::Pipeline(
                "[LDB-6043] configured cluster topology can change only through startup bootstrap/replay until a replicated topology-version barrier is implemented".into(),
            ));
        }
        Ok(())
    }
}
