//! One OS lease for the local checkpoint and schema-contract namespace.

use super::{LaminarDB, RuntimeMode};
use crate::error::DbError;
use laminar_connectors::storage::StorageProvider;
use laminar_core::checkpoint::checkpoint_store::DEFAULT_MAX_CHECKPOINT_NODE_DATA_BYTES;
use laminar_core::checkpoint::{CheckpointStoreError, ObjectStoreCheckpointStore};
use laminar_core::streaming::StreamCheckpointConfig;

impl LaminarDB {
    /// Lock a local runtime's checkpoint namespace on the local filesystem and return its
    /// directory, or `None` for a cluster, a database without checkpoints, or checkpoints on a
    /// shared object store.
    pub(crate) fn ensure_local_checkpoint_namespace(
        &self,
    ) -> Result<Option<std::path::PathBuf>, DbError> {
        if self.runtime_mode() != RuntimeMode::Local {
            return Ok(None);
        }
        let Some(config) = &self.config.checkpoint else {
            return Ok(None);
        };
        let root = match self.config.object_store_url.as_deref() {
            Some(url) if StorageProvider::detect_uri(url) == Some(StorageProvider::Local) => {
                laminar_core::checkpoint::object_store_builder::file_url_path(url)
                    .map_err(|error| DbError::Config(format!("checkpoint directory: {error}")))?
            }
            Some(_) => return Ok(None),
            None => config
                .data_dir
                .clone()
                .or_else(|| self.config.storage_dir.clone())
                .unwrap_or_else(|| std::path::PathBuf::from("./data")),
        };
        let mut namespace = self.checkpoint_namespace_lock.lock();
        if namespace.is_some() {
            return Ok(Some(root));
        }
        laminar_core::durable_fs::ensure_durable_directory(&root)
            .map_err(|error| DbError::Config(format!("checkpoint directory: {error}")))?;
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(".laminardb-checkpoint.lock"))
            .map_err(|error| {
                DbError::Config(format!("[LDB-0014] checkpoint namespace lock: {error}"))
            })?;
        lock.try_lock().map_err(|error| {
            DbError::Config(format!(
                "[LDB-0014] checkpoint namespace is already owned by another live process: {error}"
            ))
        })?;
        *namespace = Some(std::sync::Arc::new(lock));
        Ok(Some(root))
    }

    /// Release the checkpoint namespace once no durable write admitted under it still runs, so
    /// its next owner, in this process or another, starts after them. A write keeps the
    /// namespace's lock file open until it finishes, even after the task that issued it stopped.
    ///
    /// # Errors
    ///
    /// Keeps the namespace and returns `DbError::Checkpoint` if a write still runs at `deadline`.
    pub(crate) async fn release_checkpoint_namespace_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        const RELEASE_POLL: std::time::Duration = std::time::Duration::from_millis(10);
        loop {
            {
                let mut namespace = self.checkpoint_namespace_lock.lock();
                let Some(owner) = namespace.take() else {
                    return Ok(());
                };
                match std::sync::Arc::try_unwrap(owner) {
                    Ok(lock) => {
                        drop(lock);
                        return Ok(());
                    }
                    Err(owner) => *namespace = Some(owner),
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(DbError::Checkpoint(
                    "a durable checkpoint write still holds the local checkpoint namespace; \
                     retry"
                        .into(),
                ));
            }
            tokio::time::sleep(RELEASE_POLL).await;
        }
    }

    /// A catalog that compiles this database's definitions outside its checkpoint namespace: the
    /// same configuration, variables, optimizer rules, connector registry, process functions and
    /// vnode domain, with no checkpoints.
    pub(crate) fn isolated_local_catalog(&self) -> Result<LaminarDB, DbError> {
        let mut config = self.config.clone();
        config.checkpoint = None;
        let mut candidate = Self::open_with_config_and_vars_and_rules(
            config,
            self.config_vars.as_ref().clone(),
            &self.physical_optimizer_rules,
            self.pipeline_target_partitions,
            RuntimeMode::Local,
        )?;
        candidate.connector_registry = std::sync::Arc::clone(&self.connector_registry);
        candidate
            .connector_manager
            .lock()
            .copy_process_functions(&self.connector_manager.lock());
        candidate
            .migrated_database_checkpoint
            .clone_from(&self.config.checkpoint);
        candidate
            .vnode_registry
            .lock()
            .clone_from(&self.vnode_registry.lock());
        Ok(candidate)
    }

    /// The checkpoint configuration the topology this database admits recovers under: its own,
    /// or that of the database whose topology migration it compiles.
    pub(crate) fn recovery_checkpoint(&self) -> Option<&StreamCheckpointConfig> {
        self.config
            .checkpoint
            .as_ref()
            .or(self.migrated_database_checkpoint.as_ref())
    }

    /// The checkpoints that this database keeps in `objects`, under its limits.
    pub(crate) fn checkpoint_store_in(
        &self,
        objects: std::sync::Arc<dyn object_store::ObjectStore>,
    ) -> Result<ObjectStoreCheckpointStore, CheckpointStoreError> {
        let checkpoint = self.config.checkpoint.as_ref();
        let limit = checkpoint.and_then(|checkpoint| checkpoint.max_node_data_bytes);
        ObjectStoreCheckpointStore::new(objects, "")
            .with_key_group_count(self.checkpoint_key_groups())
            .with_max_node_data_bytes(limit.unwrap_or(DEFAULT_MAX_CHECKPOINT_NODE_DATA_BYTES))
    }

    /// Whether the topology this database admits recovers from checkpoints.
    pub(crate) fn recovers_from_checkpoints(&self) -> bool {
        self.recovery_checkpoint().is_some()
    }

    /// Whether a topology change, or the catalog of a cluster, is creating and dropping objects here.
    pub(crate) fn applies_topology_change(&self) -> bool {
        super::catalog_manifest_replay_active() || self.migrated_database_checkpoint.is_some()
    }

    /// Whether the application registered functions or optimizer rules an isolated catalog
    /// cannot reproduce.
    pub(crate) fn has_custom_planning_extensions(&self) -> bool {
        !self.custom_udfs.is_empty()
            || !self.custom_udafs.is_empty()
            || !self.physical_optimizer_rules.is_empty()
    }

    /// Whether the builder supplied the checkpoint decision store instead of the namespace.
    pub(crate) fn has_injected_decision_store(&self) -> bool {
        #[cfg(feature = "cluster")]
        return self.decision_store.lock().is_some();
        #[cfg(not(feature = "cluster"))]
        false
    }
}
