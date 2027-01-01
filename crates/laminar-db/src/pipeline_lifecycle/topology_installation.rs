//! Install the previously decoded root through the ordinary source/sink/runtime handoff.

use std::collections::HashMap;

use laminar_core::cluster::control::{
    CatalogObjectKind, TopologyError, TopologyRecoveryInput, TopologyRestoreInput,
};
use laminar_core::shuffle::ShuffleTopologyFence;

use super::{
    channel_progress_frontier, checked_pipeline_deadline, Arc, DbError, FxHashMap, LaminarDB,
    PipelineRecoveryState, RecoveredInputChannelProgress, TrackedSourceRegistration,
    SINGLETON_WATERMARK_CHANNEL,
};
use crate::db::TopologyRuntimeMetadata;

pub(super) struct TopologyStartup {
    pub(super) image: crate::db::PreparedTopologyRestore,
    pub(super) deadline: tokio::time::Instant,
}

impl LaminarDB {
    pub(super) async fn prepare_cluster_sources(
        &self,
        sources: &mut [TrackedSourceRegistration],
        registrations: &HashMap<String, crate::connector_manager::SourceRegistration>,
        topology: Option<&TopologyRuntimeMetadata>,
    ) -> Result<(), DbError> {
        for source in sources.iter_mut() {
            if let Some(registration) = registrations.get(&source.name) {
                self.bind_native_schema(
                    &registration.name,
                    registration.catalog_generation,
                    &mut source.config,
                )
                .await?;
            }
        }
        let Some(metadata) = topology else {
            return Ok(());
        };
        if sources.len() != metadata.sources.len() {
            return Err(TopologyError::Fenced.into());
        }
        for source in sources {
            source.position = metadata
                .sources
                .get(&source.name)
                .ok_or(TopologyError::Fenced)?
                .startup_position();
            if matches!(
                source.position,
                laminar_connectors::connector::SourcePosition::Initialized { .. }
            ) && !source.connector.supports_initialized_start()
            {
                return Err(TopologyError::Unsupported(format!(
                    "source '{}' has no atomic sealed-position startup contract",
                    source.name,
                ))
                .into());
            }
            // Validate requests for every source before any target sink is opened.
            drop(laminar_connectors::connector::SourceStart::new(
                source.config.clone(),
                source.position.clone(),
                self.config.delivery_guarantee,
            )?);
        }
        Ok(())
    }

    pub(super) async fn install_topology_runtime_state(
        &self,
        mut graph: crate::operator_graph::OperatorGraph,
        metadata: &TopologyRuntimeMetadata,
    ) -> Result<PipelineRecoveryState, DbError> {
        self.validate_topology_runtime_metadata(metadata).await?;
        if !self.connector_manager.lock().tables().is_empty() {
            return Err(TopologyError::Unsupported(
                "migration runtime has no reference-table initialization mapping".into(),
            )
            .into());
        }
        let target = ShuffleTopologyFence::from_manifest(
            metadata.input.descriptor().target_version,
            &metadata.input.plan().target_manifest,
        )
        .map_err(|error| TopologyError::Invalid(error.to_string()))?;
        graph.bind_cluster_topology_fence(target)?;
        graph.set_pending_vnode_transition_handle(Arc::clone(&self.pending_vnode_transition));
        graph.set_installed_vnode_state_handle(Arc::clone(&self.installed_vnode_state));
        graph.set_rotation_execution_fence(Arc::clone(&self.rotation_execution_fence));
        graph.bind_view_store(&self.mv_store);
        if let Some(metrics) = self.engine_metrics.lock().clone() {
            graph.set_metrics(metrics);
        }
        {
            let mut coordinator = self.coordinator.lock().await;
            let coordinator = coordinator.as_mut().ok_or(TopologyError::Fenced)?;
            if let Some(recovery) = &metadata.recovery {
                coordinator
                    .install_topology_recovery_metadata(
                        &recovery.selection,
                        &recovery.start.round,
                        &metadata.recovered,
                        tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                    )
                    .await?;
            } else {
                coordinator.install_topology_root_metadata(&metadata.input, &metadata.recovered)?;
            }
        }
        *self.last_recovery_epoch.lock() = Some(metadata.recovered.epoch());
        let inherit_progress = |name: &str| {
            metadata.sources.get(name).is_some_and(|source| {
                matches!(
                    source,
                    crate::db::PreparedTopologySourcePosition::Preserved { .. }
                )
            })
        };
        let channels = metadata
            .recovered
            .channel_progress()
            .iter()
            .filter(|channel| inherit_progress(&channel.source_name))
            .cloned()
            .collect::<Vec<_>>();
        let mut progress: FxHashMap<String, FxHashMap<Box<[u8]>, RecoveredInputChannelProgress>> =
            FxHashMap::default();
        for channel in &channels {
            if channel.input_channel == SINGLETON_WATERMARK_CHANNEL
                && channel.participant_id != metadata.input.process().participant.node_id
            {
                continue;
            }
            progress
                .entry(channel.source_name.clone())
                .or_default()
                .insert(
                    channel.input_channel.clone().into_boxed_slice(),
                    RecoveredInputChannelProgress {
                        watermark: channel.watermark,
                        idle: channel.idle,
                    },
                );
        }
        let inventories = metadata
            .recovered
            .source_offsets()
            .iter()
            .filter(|(name, _)| inherit_progress(name))
            .filter_map(|(name, checkpoint)| {
                checkpoint
                    .input_channels
                    .as_ref()
                    .map(|channels| (name.clone(), Arc::from(channels.clone())))
            })
            .collect();
        let recovered_mv_store = self.topology_view_store_image(&mut graph, metadata)?;
        Ok(PipelineRecoveryState {
            graph,
            recovered_mv_store,
            recovered_channel_progress: progress,
            recovered_input_channels: inventories,
            recovered_source_watermarks: metadata
                .recovered
                .committed
                .effective_source_watermarks()
                .map_err(DbError::Checkpoint)?
                .into_iter()
                .filter(|(name, _)| inherit_progress(name))
                .collect(),
            recovered_checkpoint_index_version: Some(metadata.recovered.committed.version),
            recovered_watermark_frontier: channel_progress_frontier(&channels)
                .map_err(DbError::Checkpoint)?,
            restored_reference_tables: Vec::new(),
        })
    }

    /// The view store at the selected cut. At a migration root only the views the migration
    /// preserves take their logs from the parent's manifest.
    fn topology_view_store_image(
        &self,
        graph: &mut crate::operator_graph::OperatorGraph,
        metadata: &TopologyRuntimeMetadata,
    ) -> Result<crate::mv_store::MvStore, DbError> {
        let participant_id = metadata.input.process().participant.node_id;
        let local_manifest = metadata
            .recovered
            .manifests
            .iter()
            .find(|manifest| manifest.participant_id == participant_id);
        let restored_views = graph.take_restored_views();
        let store = self.mv_store.read();
        if metadata.recovered.committed.pipeline_identity
            != metadata.input.descriptor().parent_pipeline
        {
            return store.recovery_image(restored_views, local_manifest, &[]);
        }
        let preserved: Vec<&str> = metadata
            .input
            .root()
            .preserved_objects
            .iter()
            .filter(|object| object.kind == CatalogObjectKind::MaterializedView)
            .map(|object| object.name.as_str())
            .collect();
        store.migration_root_image(restored_views, local_manifest, &preserved)
    }

    pub(crate) async fn ensure_topology_runtime_ready(
        &self,
        input: &TopologyRestoreInput,
    ) -> Result<(), DbError> {
        self.ensure_topology_runtime_live(input, None).await?;
        self.ensure_topology_runtime_held()
    }

    /// [`Self::ensure_topology_runtime_live`] for a runtime that has only just been launched. A sink
    /// is ready once its task has run, and a busy node may take a moment to run it.
    pub(crate) async fn ensure_launched_topology_runtime_live(
        &self,
        input: &TopologyRestoreInput,
        recovery: Option<&TopologyRecoveryInput>,
        timeout: std::time::Duration,
    ) -> Result<(), DbError> {
        let deadline = checked_pipeline_deadline(timeout, "topology sink readiness")?;
        self.sync_topology_sinks(deadline).await?;
        self.ensure_topology_runtime_live(input, recovery).await
    }

    /// Wait until every sink task has handled the commands that it was sent.
    pub(crate) async fn sync_topology_sinks(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), DbError> {
        let sinks = self.owned_sink_handles.lock().clone();
        for sink in &sinks {
            sink.sync_until(deadline).await.map_err(|error| {
                DbError::Connector(format!(
                    "topology readiness for sink '{}': {error}",
                    sink.name()
                ))
            })?;
        }
        Ok(())
    }

    pub(crate) async fn ensure_topology_runtime_live(
        &self,
        input: &TopologyRestoreInput,
        recovery: Option<&TopologyRecoveryInput>,
    ) -> Result<(), DbError> {
        let selected_outcome = match recovery {
            Some(selection) if selection.migration().same_installed_generation(input) => {
                selection.outcome()
            }
            Some(_) => return Err(TopologyError::Fenced.into()),
            None => input.outcome(),
        };
        let selected_ref = selected_outcome
            .committed_checkpoint
            .as_ref()
            .ok_or(TopologyError::Fenced)?;
        let coordinator_matches = {
            let coordinator = self.coordinator.lock().await;
            let coordinator = coordinator.as_ref().ok_or(TopologyError::Fenced)?;
            coordinator.bound_pipeline_identity()? == input.descriptor().target_pipeline
                && (coordinator.last_committed_ref() == Some(selected_ref)
                    || (input.is_committed()
                        && coordinator
                            .last_committed_manifest()
                            .is_some_and(|manifest| {
                                manifest.pipeline_identity == input.descriptor().target_pipeline
                                    && manifest.assignment_fence.as_ref()
                                        == Some(input.assignment())
                                    && manifest.epoch > selected_ref.epoch
                                    && coordinator.last_committed_ref().is_some_and(|reference| {
                                        reference.epoch == manifest.epoch
                                            && reference.checkpoint_id == manifest.checkpoint_id
                                    })
                            })))
        };
        let graph_matches = self
            .installed_vnode_state
            .lock()
            .as_ref()
            .is_some_and(|binding| {
                binding.matches(input.assignment(), &input.descriptor().target_pipeline)
            });
        let watcher_running = self
            .runtime_handle
            .lock()
            .await
            .as_ref()
            .is_some_and(|watcher| !watcher.is_finished());
        let expected_sources = input
            .target()
            .entries
            .iter()
            .filter(|entry| entry.kind == laminar_core::catalog::CatalogObjectKind::Source)
            .count();
        let expected_sinks = input
            .target()
            .entries
            .iter()
            .filter(|entry| entry.kind == laminar_core::catalog::CatalogObjectKind::Sink)
            .count();
        let sources_ready = {
            let sources = self.owned_source_tasks.lock();
            sources.len() == expected_sources
                && sources
                    .iter()
                    .all(crate::pipeline::streaming_coordinator::SourceTaskLease::is_running)
        };
        let sinks_ready = {
            let sinks = self.owned_sink_handles.lock();
            sinks.len() == expected_sinks
                && sinks.iter().all(crate::sink_task::SinkTaskHandle::is_ready)
        };
        if !coordinator_matches
            || !graph_matches
            || !watcher_running
            || !sources_ready
            || !sinks_ready
            || self.runtime_shutdown.read().is_cancelled()
        {
            return Err(TopologyError::Fenced.into());
        }
        Ok(())
    }
}
