use super::{checked_pipeline_deadline, Arc, DbError, LaminarDB, RuntimeMode, StorageProvider};

pub(super) fn checkpoint_store(
    backing: Arc<dyn object_store::ObjectStore>,
    max_node_data_bytes: u64,
    key_group_count: laminar_core::state::KeyGroupCount,
    participant_id: u64,
    exclusive_writer: bool,
) -> Result<Box<dyn laminar_core::checkpoint::CheckpointStore>, DbError> {
    let store = laminar_core::checkpoint::ObjectStoreCheckpointStore::new(backing, "")
        .with_max_node_data_bytes(max_node_data_bytes)?
        .with_key_group_count(key_group_count)
        .with_participant_id(participant_id);
    let store = if exclusive_writer {
        store.with_exclusive_writer()
    } else {
        store
    };
    Ok(Box::new(store))
}

pub(super) fn validate_checkpoint_timing(
    config: &laminar_core::streaming::StreamCheckpointConfig,
) -> Result<(), DbError> {
    if config.interval_ms == Some(0) {
        return Err(DbError::Config(
            "checkpoint.interval_ms must be greater than zero; use None for manual-only".into(),
        ));
    }
    if let Some(stall_ms) = config.sink_epoch_gate_stall_timeout_ms {
        // A healthy epoch can stay closed for one interval plus one attempt.
        let timeout = config.timeout_ms.map_or(
            crate::checkpoint_coordinator::CheckpointConfig::default().checkpoint_timeout,
            std::time::Duration::from_millis,
        );
        let floor = config
            .interval_ms
            .map(|interval_ms| std::time::Duration::from_millis(interval_ms) + timeout);
        if floor.is_none_or(|floor| std::time::Duration::from_millis(stall_ms) <= floor) {
            return Err(DbError::Config(
                "checkpoint.sink_epoch_gate_stall_timeout_ms needs periodic checkpoints and must \
                 exceed interval_ms plus the checkpoint timeout"
                    .into(),
            ));
        }
    }
    let Some(timeout_ms) = config.timeout_ms else {
        return Ok(());
    };
    if timeout_ms == 0 {
        return Err(DbError::Config(
            "checkpoint.timeout_ms must be greater than zero".into(),
        ));
    }
    checked_pipeline_deadline(std::time::Duration::from_millis(timeout_ms), "checkpoint").map_err(
        |_| DbError::Config("checkpoint.timeout_ms exceeds the platform clock range".into()),
    )?;
    Ok(())
}

impl LaminarDB {
    pub(in crate::pipeline_lifecycle) async fn initialize_checkpointing(
        &self,
        identity_registrations: crate::pipeline_identity::PipelineRegistrations<'_>,
        exchange_plan: &crate::exchange_plan::ExchangePlan,
        startup_runtime: RuntimeMode,
        injected_cluster_checkpoint_store: Option<Arc<dyn object_store::ObjectStore>>,
        expected_deployment: Option<&str>,
    ) -> Result<Option<laminar_core::checkpoint::PipelineIdentity>, DbError> {
        let participant = self.checkpoint_participant();
        let bound_pipeline_identity =
            if self.config.checkpoint.is_some() || startup_runtime == RuntimeMode::Cluster {
                let identity_context = crate::pipeline_identity::PipelineIdentityContext::new(
                    &self.config,
                    &self.catalog,
                    &self.connector_registry,
                    identity_registrations,
                    exchange_plan,
                    self.checkpoint_key_groups().get(),
                );
                Some(crate::pipeline_identity::compute(&identity_context)?)
            } else {
                None
            };
        if let Some(ref cp_config) = self.config.checkpoint {
            use crate::checkpoint_coordinator::{
                CheckpointConfig as CkpConfig, CheckpointCoordinator,
            };

            let max_node_data_bytes = cp_config.max_node_data_bytes.ok_or_else(|| {
                DbError::Config(
                    "checkpoint.max_node_data_bytes was not resolved at construction".into(),
                )
            })?;
            validate_checkpoint_timing(cp_config)?;
            let key_group_count = self.checkpoint_key_groups();

            let data_dir = cp_config
                .data_dir
                .clone()
                .or_else(|| self.config.storage_dir.clone())
                .unwrap_or_else(|| std::path::PathBuf::from("./data"));
            let explicit_file_checkpoint_root = self
                .config
                .object_store_url
                .as_deref()
                .filter(|url| StorageProvider::detect_uri(url) == Some(StorageProvider::Local))
                .map(|url| {
                    laminar_core::checkpoint::object_store_builder::file_url_path(url)
                        .map_err(|error| DbError::Config(format!("object store: {error}")))
                })
                .transpose()?;
            let local_checkpoint_root = explicit_file_checkpoint_root.as_ref().unwrap_or(&data_dir);
            let uses_local_checkpoint_store = injected_cluster_checkpoint_store.is_none()
                && (self.config.object_store_url.is_none()
                    || explicit_file_checkpoint_root.is_some());
            if startup_runtime == RuntimeMode::Local && uses_local_checkpoint_store {
                self.ensure_local_checkpoint_namespace()?;
            }
            let participant_id = participant.unwrap_or(laminar_core::state::LOCAL_NODE_ID.0);
            let pipeline_identity = bound_pipeline_identity.clone().ok_or_else(|| {
                DbError::Checkpoint(
                    "checkpoint startup did not derive the pipeline identity".into(),
                )
            })?;

            let checkpoint_backing = self
                .checkpoint_object_store()?
                .ok_or_else(|| DbError::Checkpoint("checkpoint object store is disabled".into()))?;
            let probe_timeout = std::time::Duration::from_secs(10);
            let probe = if uses_local_checkpoint_store {
                laminar_core::checkpoint::probe_object_store_conditional_create(
                    checkpoint_backing.as_ref(),
                    "",
                    probe_timeout,
                )
                .await
            } else {
                laminar_core::checkpoint::probe_object_store_conditional_update(
                    checkpoint_backing.as_ref(),
                    "",
                    probe_timeout,
                )
                .await
            };
            probe.map_err(|error| {
                DbError::Config(format!(
                    "checkpoint object store does not provide required conditional writes: {error}"
                ))
            })?;
            let store = checkpoint_store(
                Arc::clone(&checkpoint_backing),
                max_node_data_bytes,
                key_group_count,
                participant_id,
                uses_local_checkpoint_store,
            )?;
            let reader_store = checkpoint_store(
                Arc::clone(&checkpoint_backing),
                max_node_data_bytes,
                key_group_count,
                participant_id,
                false,
            )?;
            let decision_backing = (!uses_local_checkpoint_store).then_some(checkpoint_backing);

            let defaults = CkpConfig::default();
            let config = CkpConfig {
                checkpoint_timeout: cp_config.timeout_ms.map_or(
                    defaults.checkpoint_timeout,
                    std::time::Duration::from_millis,
                ),
                max_node_data_bytes,
                ..defaults
            };
            let mut coord = CheckpointCoordinator::new(config, store)?;
            coord.bind_pipeline_identity(pipeline_identity.clone())?;
            coord.bind_topology_migration(self.local_topology_migration());
            if let Some(ref prom) = *self.engine_metrics.lock() {
                coord.set_metrics(Arc::clone(prom));
            }

            #[cfg(feature = "cluster")]
            if let Some(controller) = self.cluster_controller.lock().clone() {
                if coord.participant_id() != controller.instance_id().0 {
                    return Err(DbError::Config(format!(
                        "[LDB-0012] checkpoint store participant {} does not match cluster \
                         instance {}",
                        coord.participant_id(),
                        controller.instance_id().0
                    )));
                }
                coord.set_cluster_controller(controller);
            }

            let ds = {
                #[cfg(feature = "cluster")]
                {
                    if let Some(injected) = self.decision_store.lock().clone() {
                        injected
                    } else if let Some(backing) = decision_backing.as_ref() {
                        Arc::new(
                            laminar_core::checkpoint_decision::CheckpointDecisionStore::new(
                                Arc::clone(backing),
                            ),
                        )
                    } else {
                        Arc::new(
                            laminar_core::checkpoint_decision::CheckpointDecisionStore::local_filesystem(
                                local_checkpoint_root,
                            )
                            .map_err(|error| {
                                DbError::Config(format!(
                                    "open durable local checkpoint metadata store: {error}"
                                ))
                            })?
                            .with_identity_crossings(self.local_identity_crossings()),
                        )
                    }
                }
                #[cfg(not(feature = "cluster"))]
                {
                    if let Some(backing) = decision_backing.as_ref() {
                        Arc::new(
                            laminar_core::checkpoint_decision::CheckpointDecisionStore::new(
                                Arc::clone(backing),
                            ),
                        )
                    } else {
                        Arc::new(
                            laminar_core::checkpoint_decision::CheckpointDecisionStore::local_filesystem(
                                local_checkpoint_root,
                            )
                            .map_err(|error| {
                                DbError::Config(format!(
                                    "open durable local checkpoint metadata store: {error}"
                                ))
                            })?
                            .with_identity_crossings(self.local_identity_crossings()),
                        )
                    }
                }
            };
            let deployment_id = if let Some(expected) = expected_deployment {
                ds.load_deployment_id()
                    .await
                    .map_err(|error| {
                        DbError::Checkpoint(format!("load committed deployment identity: {error}"))
                    })?
                    .filter(|actual| actual == expected)
                    .ok_or_else(|| {
                        DbError::Checkpoint(
                            "committed topology requires its existing exact deployment identity"
                                .into(),
                        )
                    })?
            } else {
                ds.load_or_create_deployment_id().await.map_err(|error| {
                    DbError::Checkpoint(format!(
                    "load/create durable deployment identity before checkpoint startup: {error}"
                ))
                })?
            };
            #[cfg(feature = "cluster")]
            {
                self.start_node_read_pin(&coord).await?;
                coord.follow_committed_head()?;
            }
            coord.set_decision_store(Arc::clone(&ds))?;
            coord.bind_deployment_id(deployment_id.clone())?;

            let vnode_registry = self.vnode_registry.lock().clone();
            if let Some(registry) = vnode_registry {
                let owner = {
                    #[cfg(feature = "cluster")]
                    {
                        self.cluster_controller
                            .lock()
                            .as_ref()
                            .map_or(laminar_core::state::LOCAL_NODE_ID, |c| {
                                laminar_core::state::NodeId(c.instance_id().0)
                            })
                    }
                    #[cfg(not(feature = "cluster"))]
                    {
                        laminar_core::state::LOCAL_NODE_ID
                    }
                };
                let version = registry.assignment_version();
                coord.set_assignment_version(version);
                if startup_runtime == RuntimeMode::Cluster {
                    coord.set_vnode_set(laminar_core::state::owned_vnodes(&registry, owner));
                }
            }

            let mut current = self.coordinator.lock().await;
            if let Some(earlier) = current.as_ref() {
                coord.inherit_commit_history(earlier);
            }
            self.start_committed_view_reads(&coord, reader_store, &ds);
            *current = Some(coord);
        }
        Ok(bound_pipeline_identity)
    }

    /// Serve committed view reads from `reader_store`, and start the services that follow
    /// each commit: freshness monitoring and append-log compaction. In a cluster, append-log
    /// retention follows each view's committed frontier.
    ///
    /// The earlier coordinator serves reads until this call, so `coord` must already hold its
    /// committed cut and, in a cluster, the durable pin that protects it.
    fn start_committed_view_reads(
        &self,
        coord: &crate::checkpoint_coordinator::CheckpointCoordinator,
        reader_store: Box<dyn laminar_core::checkpoint::CheckpointStore>,
        ds: &Arc<laminar_core::checkpoint_decision::CheckpointDecisionStore>,
    ) {
        let metrics = self.engine_metrics.lock().clone();
        let freshness = {
            let mut views = self.mv_store.write();
            views.set_committed_views(Arc::new(crate::mv_store::CommittedViews::new(
                Arc::from(reader_store),
                Arc::clone(ds),
                coord.committed_reads(),
                self.config.materialized_view_read_cache_bytes,
            )));
            #[cfg(feature = "cluster")]
            if self.cluster_controller.lock().is_some() {
                views.follow_committed_frontiers(coord.committed_reads().0);
            }
            views.freshness_contracts()
        };
        crate::mv_store::spawn_freshness_monitor(freshness, coord.committed_reads().0, metrics);
        crate::mv_store::spawn_log_compactor(Arc::clone(&self.mv_store), coord.committed_reads().0);
    }

    /// In a cluster, pin this node's committed reads against cluster cleanup.
    #[cfg(feature = "cluster")]
    async fn start_node_read_pin(
        &self,
        coord: &crate::checkpoint_coordinator::CheckpointCoordinator,
    ) -> Result<(), DbError> {
        let controller = self.cluster_controller.lock().clone();
        let Some(controller) = controller else {
            return Ok(());
        };
        let authority = controller.checkpoint_authority().map_err(|error| {
            DbError::Checkpoint(format!("committed-read pin authority: {error}"))
        })?;
        let (cuts, pins) = coord.committed_reads();
        crate::checkpoint_coordinator::start_cluster_read_pin(
            pins,
            cuts,
            authority,
            coord.participant_id(),
        )
        .await
    }
}
