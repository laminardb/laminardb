use crate::operator_graph::OperatorGraph;

use super::{
    channel_progress_frontier, validate_source_recovery_assignment, Arc, DbError, FxHashMap,
    LaminarDB, PipelineRecoveryState, RecoveredInputChannelProgress, RuntimeMode,
    TrackedSourceRegistration, SINGLETON_WATERMARK_CHANNEL,
};

impl LaminarDB {
    /// Restore the reference tables that continue from the recovered cut, and return them. A
    /// table a local topology migration adds there loads its snapshot instead, and the image of
    /// one it removes is ignored.
    pub(super) fn restore_reference_table_checkpoint(
        &self,
        recovered: &crate::recovery_manager::RecoveredState,
        checkpoint: Option<&bytes::Bytes>,
    ) -> Result<Vec<String>, DbError> {
        let mut store = self.table_store.write();
        let restores_at_cut = |table: &str| recovered.restores_at_cut(table);
        match checkpoint {
            Some(state) => store.restore_checkpoint(state, restores_at_cut),
            None if store
                .table_names()
                .iter()
                .any(|table| restores_at_cut(table)) =>
            {
                Err(DbError::Checkpoint(format!(
                    "recovered checkpoint {} has no atomic reference-table state",
                    recovered.epoch()
                )))
            }
            None => Ok(Vec::new()),
        }
    }

    pub(super) fn restore_recovered_state_frames(
        &self,
        graph: OperatorGraph,
        recovered: &crate::recovery_manager::RecoveredState,
        participant_id: u64,
    ) -> Result<(OperatorGraph, crate::mv_store::MvStore, Vec<String>), DbError> {
        use laminar_core::checkpoint::StateFrameKey;

        let mut graph_whole = Vec::new();
        let mut graph_vnodes = Vec::new();
        #[cfg(feature = "cluster")]
        let mut reassigned_graph = Vec::new();
        let mut reference_tables = None;

        for frame in &recovered.state_frames {
            match &frame.key {
                StateFrameKey::OperatorWhole { operator_id } => {
                    if let Some(name) = operator_id.strip_prefix("graph:") {
                        #[cfg(feature = "cluster")]
                        if recovered.reassigned {
                            reassigned_graph.push(frame.clone());
                            continue;
                        }
                        if frame.participant_id != participant_id {
                            return Err(DbError::Checkpoint(
                                "checkpoint selected remote graph state without reassignment"
                                    .into(),
                            ));
                        }
                        graph_whole.push((name.to_owned(), frame.payload.clone()));
                    } else if operator_id == crate::table_store::REFERENCE_TABLE_CHECKPOINT_KEY {
                        if frame.participant_id != participant_id {
                            return Err(DbError::Checkpoint(
                                "checkpoint selected a remote reference-table image".into(),
                            ));
                        }
                        if reference_tables.replace(frame.payload.clone()).is_some() {
                            return Err(DbError::Checkpoint(
                                "checkpoint repeats reference-table state".into(),
                            ));
                        }
                    } else {
                        return Err(DbError::Checkpoint(format!(
                            "checkpoint contains unknown state frame '{operator_id}'"
                        )));
                    }
                }
                StateFrameKey::Vnode { operator_id, vnode } => {
                    let name = operator_id.strip_prefix("graph:").ok_or_else(|| {
                        DbError::Checkpoint(format!(
                            "checkpoint contains unknown vnode state frame '{operator_id}'"
                        ))
                    })?;
                    #[cfg(feature = "cluster")]
                    if recovered.reassigned {
                        reassigned_graph.push(frame.clone());
                        continue;
                    }
                    if frame.participant_id != participant_id {
                        return Err(DbError::Checkpoint(
                            "checkpoint selected remote vnode state without reassignment".into(),
                        ));
                    }
                    graph_vnodes.push((name.to_owned(), u32::from(*vnode), frame.payload.clone()));
                }
            }
        }

        graph_whole.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        graph_vnodes.sort_unstable_by(|left, right| {
            left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1))
        });
        #[cfg(feature = "cluster")]
        if recovered.reassigned
            && recovered.target_vnodes.is_empty()
            && !reassigned_graph.is_empty()
        {
            return Err(DbError::Checkpoint(
                "zero-owner recovery selected graph state".into(),
            ));
        }
        #[cfg(feature = "cluster")]
        let (mut graph, restored_graph_frames, adopted_view_logs) = if recovered.reassigned
            && !recovered.target_vnodes.is_empty()
        {
            let registry = self.vnode_registry.lock().clone().ok_or_else(|| {
                DbError::Checkpoint(
                    "reassigned checkpoint restore has no active vnode registry".into(),
                )
            })?;
            let assignment = registry.versioned_snapshot();
            let controller = self.cluster_controller.lock().clone().ok_or_else(|| {
                DbError::Checkpoint(
                    "reassigned checkpoint restore has no cluster controller".into(),
                )
            })?;
            let target = controller
                .checkpoint_assignment_fence(assignment.version())
                .ok_or_else(|| {
                    DbError::Checkpoint(format!(
                        "reassigned checkpoint restore has no certified assignment {}",
                        assignment.version()
                    ))
                })?;
            let current_owned = assignment
                .owners()
                .iter()
                .enumerate()
                .filter_map(|(vnode, owner)| {
                    (*owner == laminar_core::state::NodeId(participant_id))
                        .then_some(u32::try_from(vnode).expect("vnode count fits u32"))
                })
                .collect::<Vec<_>>();
            if current_owned != recovered.target_vnodes {
                return Err(DbError::Checkpoint(
                    "reassigned checkpoint target vnode roster changed before graph restore".into(),
                ));
            }
            let predecessor = recovered
                .committed
                .assignment_fence
                .as_ref()
                .ok_or_else(|| {
                    DbError::Checkpoint(
                        "reassigned checkpoint restore has no predecessor assignment".into(),
                    )
                })?;
            // A survivor adopts the append-view logs of participants the target lacks.
            let adopted = laminar_core::checkpoint::adopted_view_logs(
                &recovered.manifests,
                &target,
                participant_id,
            )
            .map_err(DbError::Checkpoint)?;
            let (graph, frames) = graph.restore_reassigned_vnode_state(
                predecessor,
                &recovered.predecessor_owners,
                &target,
                &reassigned_graph,
            )?;
            (graph, frames, adopted)
        } else {
            let (graph, frames) = graph.restore_recovered_frames(
                &graph_whole,
                &graph_vnodes,
                recovered,
                self.config.seed_can_fail_the_first_cycle(),
            )?;
            (graph, frames, Vec::new())
        };
        #[cfg(not(feature = "cluster"))]
        let (mut graph, restored_graph_frames, adopted_view_logs) = {
            let (graph, frames) = graph.restore_recovered_frames(
                &graph_whole,
                &graph_vnodes,
                recovered,
                self.config.seed_can_fail_the_first_cycle(),
            )?;
            (graph, frames, Vec::new())
        };
        let local_manifest = recovered
            .manifests
            .iter()
            .find(|manifest| manifest.participant_id == participant_id);
        let recovered_mv_store = self.mv_store.read().recovery_image_restoring(
            graph.take_restored_views(),
            local_manifest,
            &adopted_view_logs,
            |view| recovered.restores_at_cut(view),
        )?;
        let restored_reference_tables =
            self.restore_reference_table_checkpoint(recovered, reference_tables.as_ref())?;
        tracing::info!(
            checkpoint_id = recovered.committed.checkpoint_id,
            graph_frames = restored_graph_frames,
            view_logs = local_manifest.map_or(0, |manifest| manifest.view_logs.len()),
            "restored checkpoint state frames"
        );
        Ok((graph, recovered_mv_store, restored_reference_tables))
    }

    #[cfg(feature = "cluster")]
    async fn recover_cluster_cut(
        db: &Self,
        coord: &mut crate::checkpoint_coordinator::CheckpointCoordinator,
        runtime_mode: RuntimeMode,
        recover_target: Option<u64>,
    ) -> (
        Result<Option<crate::recovery_manager::RecoveredState>, DbError>,
        Option<IdleClusterStart>,
    ) {
        if runtime_mode == RuntimeMode::Cluster && recover_target.is_none() {
            match coord.certified_idle_process() {
                Ok(true) => {
                    return match db.idle_cluster_start(coord).await {
                        Ok(start) => (Ok(None), Some(start)),
                        Err(error) => (Err(error), None),
                    };
                }
                Ok(false) => {}
                Err(error) => return (Err(error), None),
            }
        }
        let recovery = match recover_target {
            Some(target) => coord.recover_to_epoch(target).await,
            None => coord.recover().await,
        };
        (recovery, None)
    }

    /// An ownerless process restores no state. After a committed topology migration it still
    /// starts sources from the committed cut: a migration-created source's genesis policy (such
    /// as `latest`) was replaced by the migration's sealed cursor and is not recoverable alone.
    #[cfg(feature = "cluster")]
    async fn idle_cluster_start(
        &self,
        coord: &crate::checkpoint_coordinator::CheckpointCoordinator,
    ) -> Result<IdleClusterStart, DbError> {
        let catalog = self.catalog_manifest_store.lock().clone();
        let migrated = match catalog {
            Some(catalog) => matches!(
                catalog.topology_state().await?,
                laminar_core::cluster::control::TopologyCatalogState::Versioned {
                    committed: Some(_),
                    ..
                }
            ),
            None => false,
        };
        let committed_cut = if migrated {
            coord.committed_source_cut().await?
        } else {
            None
        };
        Ok(IdleClusterStart { committed_cut })
    }

    #[cfg(feature = "cluster")]
    fn report_empty_cluster_recovery(
        &self,
        runtime_mode: RuntimeMode,
        idle_start: Option<IdleClusterStart>,
        sources: &mut [TrackedSourceRegistration],
    ) -> Result<(), DbError> {
        if runtime_mode == RuntimeMode::Cluster {
            self.validate_fresh_cluster_vnode_start()?;
        }
        let Some(idle_start) = idle_start else {
            tracing::info!("No checkpoint found, starting fresh");
            return Ok(());
        };
        let Some(cut) = idle_start.committed_cut else {
            tracing::info!("certified ownerless cluster process skipped checkpoint recovery");
            return Ok(());
        };
        let assignment = cut
            .assignment_fence
            .as_ref()
            .and_then(|fence| std::num::NonZeroU64::new(fence.assignment_version));
        let attempt = laminar_core::checkpoint::CheckpointAttempt::canonical(cut.epoch);
        for src in sources
            .iter_mut()
            .filter(|src| src.contract().supports_replay())
        {
            let checkpoint = cut.source_offsets.get(&src.name).ok_or_else(|| {
                DbError::Checkpoint(format!(
                    "committed cut {} has no offset for replayable source '{}'",
                    cut.epoch, src.name
                ))
            })?;
            validate_source_recovery_assignment(
                &src.name,
                src.assignment_scoped,
                Some(checkpoint),
                assignment,
            )?;
            src.position = laminar_connectors::connector::SourcePosition::Resume {
                attempt,
                checkpoint: crate::checkpoint_coordinator::connector_to_source_checkpoint(
                    checkpoint,
                ),
            };
        }
        tracing::info!(
            epoch = cut.epoch,
            "certified ownerless cluster process starts sources from the committed cut"
        );
        Ok(())
    }

    /// Recover, then seal a checkpointed local database's definitions once its recovery has
    /// validated the latest checkpoint or found none.
    pub(super) async fn recover_pipeline_state_and_seal_catalog(
        &self,
        graph: OperatorGraph,
        sources: &mut [TrackedSourceRegistration],
        runtime_mode: RuntimeMode,
        vnode_state_report_timeout: std::time::Duration,
    ) -> Result<PipelineRecoveryState, DbError> {
        let recovery = self
            .recover_pipeline_state(graph, sources, runtime_mode, vnode_state_report_timeout)
            .await?;
        self.seal_local_catalog().await?;
        Ok(recovery)
    }

    async fn recover_pipeline_state(
        &self,
        mut graph: OperatorGraph,
        sources: &mut [TrackedSourceRegistration],
        runtime_mode: RuntimeMode,
        vnode_state_report_timeout: std::time::Duration,
    ) -> Result<PipelineRecoveryState, DbError> {
        #[cfg(not(feature = "cluster"))]
        let _ = vnode_state_report_timeout;
        #[cfg(feature = "cluster")]
        if runtime_mode == RuntimeMode::Cluster {
            // A new graph generation has no installed vnode state until fresh initialization or
            // exact-cut callbacks complete. A stopped/faulted graph must never lend its marker to
            // the replacement generation. Startup holds assignment_adoption_lock, so publish the
            // durable withdrawal before clearing the marker; otherwise a remote rotation could
            // consume a stale true report during recovery preparation.
            let registry = self.vnode_registry.lock().clone().ok_or_else(|| {
                DbError::Checkpoint(
                    "cluster pipeline recovery has no vnode registry for readiness withdrawal"
                        .into(),
                )
            })?;
            let assignment = registry.versioned_snapshot();
            if assignment.version() != 0 {
                let controller = self.cluster_controller.lock().clone().ok_or_else(|| {
                    DbError::Checkpoint(
                        "cluster pipeline recovery has no controller for readiness withdrawal"
                            .into(),
                    )
                })?;
                let deadline = tokio::time::Instant::now() + vnode_state_report_timeout;
                tokio::time::timeout_at(
                    deadline,
                    self.publish_local_vnode_state_report(&controller, &assignment, false),
                )
                .await
                .map_err(|_| {
                    DbError::Checkpoint(format!(
                        "assignment {} vnode-state readiness withdrawal timed out before pipeline recovery",
                        assignment.version()
                    ))
                })??;
            }
            self.installed_vnode_state.lock().take();
        }
        // Must run BEFORE begin_initial_epoch so the epoch reflects the recovered state.
        // Hoist watermarks now so generators are seeded before watermark-state construction;
        // without this, generators restart at i64::MIN while offsets resume mid-stream.
        let mut recovered_mv_store = self.mv_store.read().fresh_image()?;
        let mut recovered_channel_progress: FxHashMap<
            String,
            FxHashMap<Box<[u8]>, RecoveredInputChannelProgress>,
        > = FxHashMap::default();
        let mut recovered_input_channels: FxHashMap<String, Arc<[Vec<u8>]>> = FxHashMap::default();
        let mut recovered_source_watermarks: FxHashMap<String, i64> = FxHashMap::default();
        let mut recovered_checkpoint_index_version = None;
        let mut recovered_watermark_frontier = None;
        let mut restored_reference_tables = Vec::new();
        {
            let mut guard = self.coordinator.lock().await;
            #[cfg(feature = "cluster")]
            if runtime_mode == RuntimeMode::Cluster && guard.is_none() {
                // A checkpoint-free cluster start cannot acquire state owned by another node.
                self.validate_fresh_cluster_vnode_start()?;
            }
            if let Some(ref mut coord) = *guard {
                #[cfg(feature = "cluster")]
                coord.set_recovery_graph_payload_limit(
                    self.config
                        .pipeline_max_managed_state_bytes
                        .expect("managed-state budget is resolved at database construction"),
                );
                // Restore to the cluster-agreed epoch if one was armed, else the local
                // latest. Take it owned first so the guard isn't held across the await.
                #[cfg(feature = "cluster")]
                let recover_target = self.recover_target_epoch.lock().take();
                #[cfg(feature = "cluster")]
                let (recovery, idle_start) =
                    Self::recover_cluster_cut(self, coord, runtime_mode, recover_target).await;
                #[cfg(not(feature = "cluster"))]
                let recovery = coord.recover().await;
                // Resolve any interrupted sink epoch before opening its successor.
                if runtime_mode == RuntimeMode::Local && recovery.is_ok() {
                    coord.reconcile_sink_open_witness().await?;
                }
                #[cfg(feature = "cluster")]
                {
                    *self.last_recovery_epoch.lock() = match &recovery {
                        Ok(Some(recovered)) => Some(recovered.epoch()),
                        _ => None,
                    };
                    // A genesis rewind has no durable engine cursor. Keep every source's atomic
                    // startup request at Initial; the connector applies its configured initial
                    // policy as part of start rather than becoming active and then rewinding.
                    if recover_target == Some(0) && matches!(&recovery, Ok(None)) {
                        for src in sources.iter_mut() {
                            src.position = laminar_connectors::connector::SourcePosition::Initial;
                        }
                        tracing::info!("genesis rewind: sources will start at initial position");
                    }
                }
                match recovery {
                    Ok(Some(recovered)) => {
                        recovered_checkpoint_index_version = Some(recovered.committed.version);
                        recovered_source_watermarks = recovered
                            .committed
                            .effective_source_watermarks()
                            .map_err(DbError::Checkpoint)?
                            .into_iter()
                            .collect();
                        #[cfg(feature = "cluster")]
                        let recovered_assignment = if runtime_mode == RuntimeMode::Cluster {
                            Some(
                                std::num::NonZeroU64::new(
                                    recovered
                                        .committed
                                        .assignment_fence
                                        .as_ref()
                                        .ok_or_else(|| {
                                            DbError::Checkpoint(
                                                "cluster checkpoint has no assignment fence".into(),
                                            )
                                        })?
                                        .assignment_version,
                                )
                                .ok_or_else(|| {
                                    DbError::Checkpoint(
                                        "recovered cluster assignment fence is zero".into(),
                                    )
                                })?,
                            )
                        } else {
                            None
                        };
                        #[cfg(not(feature = "cluster"))]
                        let recovered_assignment = None;

                        for source in sources.iter() {
                            validate_source_recovery_assignment(
                                &source.name,
                                source.assignment_scoped,
                                recovered.source_offsets().get(&source.name),
                                recovered_assignment,
                            )?;
                        }

                        recovered_watermark_frontier =
                            channel_progress_frontier(recovered.channel_progress())
                                .map_err(DbError::Checkpoint)?;
                        let participant_id = coord.store().participant_id();
                        for channel in recovered.channel_progress() {
                            // Physical channels may move on rescale; logical singleton state does not.
                            if channel.input_channel == SINGLETON_WATERMARK_CHANNEL
                                && channel.participant_id != participant_id
                            {
                                continue;
                            }
                            recovered_channel_progress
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
                        for (source_name, checkpoint) in recovered.source_offsets() {
                            if let Some(input_channels) = checkpoint.input_channels.as_ref() {
                                recovered_input_channels
                                    .insert(source_name.clone(), Arc::from(input_channels.clone()));
                            }
                        }

                        resume_recovered_sources(sources, &recovered)?;

                        let (restored_graph, restored_mvs, restored_tables) =
                            self.restore_recovered_state_frames(graph, &recovered, participant_id)?;
                        graph = restored_graph;
                        recovered_mv_store = restored_mvs;
                        restored_reference_tables = restored_tables;

                        tracing::info!(
                            checkpoint_id = recovered.committed.checkpoint_id,
                            epoch = recovered.epoch(),
                            "recovered committed checkpoint"
                        );
                    }
                    Ok(None) => {
                        #[cfg(feature = "cluster")]
                        self.report_empty_cluster_recovery(runtime_mode, idle_start, sources)?;
                        #[cfg(not(feature = "cluster"))]
                        tracing::info!("No checkpoint found, starting fresh");
                    }
                    Err(e) => {
                        return Err(e);
                    }
                }
            }
        }

        let graph_metrics = self.engine_metrics.lock().clone();
        if let Some(prom) = graph_metrics {
            graph.set_metrics(prom);
        }

        Ok(PipelineRecoveryState {
            graph,
            recovered_mv_store,
            recovered_channel_progress,
            recovered_input_channels,
            recovered_source_watermarks,
            recovered_checkpoint_index_version,
            recovered_watermark_frontier,
            restored_reference_tables,
        })
    }
}

/// Resume every replayable source from the recovered cut. A source a local topology migration
/// added after the cut has no offset in it and starts from its initial position.
fn resume_recovered_sources(
    sources: &mut [TrackedSourceRegistration],
    recovered: &crate::recovery_manager::RecoveredState,
) -> Result<(), DbError> {
    let attempt = laminar_core::checkpoint::CheckpointAttempt::canonical(recovered.epoch());
    for src in sources.iter_mut() {
        if !src.contract().supports_replay() || recovered.added_at_cut.contains(&src.name) {
            continue;
        }
        let checkpoint = recovered.source_offsets().get(&src.name).ok_or_else(|| {
            DbError::Checkpoint(format!(
                "recovered checkpoint {} has no offset for replayable source '{}'",
                recovered.epoch(),
                src.name
            ))
        })?;
        src.position = laminar_connectors::connector::SourcePosition::Resume {
            attempt,
            checkpoint: crate::checkpoint_coordinator::connector_to_source_checkpoint(checkpoint),
        };
    }
    Ok(())
}

/// Start positions for a process that owns no vnodes and therefore restores no state.
#[cfg(feature = "cluster")]
struct IdleClusterStart {
    committed_cut: Option<laminar_core::checkpoint::CommittedCheckpointIndex>,
}
