use laminar_connectors::connector::{ReplayRequirement, SinkTopology};

use super::{
    admit_sink, open_prepared_sinks, Arc, CheckpointStorageScope, ConnectorTaskFenceRegistration,
    DbError, DeliveryGuarantee, HashMap, LaminarDB, PipelineSink, PipelineSinkSetup, PreparedSink,
    RuntimeMode, SinkAdmissionContext, SinkContract, TrackedSourceRegistration,
};

impl LaminarDB {
    pub(super) async fn prepare_pipeline_sinks(
        &self,
        sources: &[TrackedSourceRegistration],
        sink_regs: &HashMap<String, crate::connector_manager::SinkRegistration>,
        resolved: &super::ResolvedStreamOutputs,
        direct_mutation_sources: &rustc_hash::FxHashSet<String>,
        runtime_mode: RuntimeMode,
        checkpointing_enabled: bool,
        pipeline_checkpoint_timeout: std::time::Duration,
        prom_registry: Option<&Arc<prometheus::Registry>>,
    ) -> Result<PipelineSinkSetup, DbError> {
        let (sink_event_tx, sink_event_rx) =
            laminar_core::streaming::channel::channel::<crate::sink_task::SinkEvent>(
                crate::sink_task::SINK_EVENT_CHANNEL_CAPACITY,
            );

        let mut prepared_sinks = Vec::new();
        for (name, reg) in sink_regs {
            if reg.connector_type.is_none() {
                continue;
            }
            let direct_source = direct_mutation_sources
                .contains(&reg.input)
                .then(|| self.catalog.get_source(&reg.input))
                .flatten();
            let config =
                pipeline_sink_config(self, reg, &resolved.schemas, direct_source.as_ref())?;
            let mut sink = self
                .connector_registry
                .create_sink(&config, prom_registry)
                .map_err(|e| {
                    DbError::Connector(format!(
                        "Cannot create sink '{}' (type '{}'): {e}",
                        name,
                        config.connector_type()
                    ))
                })?;
            let task_fence = ConnectorTaskFenceRegistration::capture_registered(
                Arc::<str>::from(format!("sink:{name}")),
                sink.terminal_task_tracker(),
                &self.owned_connector_task_fences,
            );

            // Key-only deletes need a sink that represents deletes faithfully, though the batches
            // carry `_op` rather than a weighted changelog.
            let carries_changelog =
                direct_source.is_some() || resolved.changelog_carrying.contains(&reg.input);
            let checkpoint_storage_scope = sink_checkpoint_storage_scope(self);
            let (contract, configured_timeout) = admit_and_bind_sink(
                self,
                sink.as_mut(),
                SinkAdmissionContext {
                    config: &config,
                    name,
                    input: &reg.input,
                    delivery: self.config.delivery_guarantee,
                    runtime: runtime_mode,
                    carries_changelog,
                    input_placement: &resolved
                        .input_placement(&reg.input, &|input| is_placed_singleton(sources, input)),
                    mutation_key: direct_source
                        .as_ref()
                        .map(|entry| entry.primary_key.as_slice()),
                    checkpointing_enabled,
                    checkpoint_storage_scope,
                },
            )
            .await?;
            let (write_timeout, flush_interval) =
                sink_write_timing(sink.as_ref(), name, configured_timeout)?;
            prepared_sinks.push(PreparedSink {
                name: name.clone(),
                connector: sink,
                config,
                filter_expr: reg.filter_expr.clone(),
                input: reg.input.clone(),
                contract,
                expects_changelog: resolved.changelog_carrying.contains(&reg.input),
                write_timeout,
                flush_interval,
                requires_recovery_on_error: contract.is_checkpoint_committable()
                    || self.config.delivery_guarantee != DeliveryGuarantee::BestEffort
                    || runtime_mode == RuntimeMode::Cluster,
                task_fence,
            });
        }

        #[cfg(feature = "cluster")]
        let callback_controller = self.cluster_controller.lock().clone();
        #[cfg(feature = "cluster")]
        let sink_process_authority = if runtime_mode == RuntimeMode::Cluster {
            let controller = callback_controller.clone().ok_or_else(|| {
                DbError::Config(
                    "cluster sink runtime requires a cluster controller with process lease authority"
                        .into(),
                )
            })?;
            if controller.process_lease_deadline().is_none() {
                return Err(DbError::Config(
                    "cluster sink runtime requires one shared process lease deadline before open"
                        .into(),
                ));
            }
            Some(controller)
        } else {
            None
        };

        // Opening is one atomic startup stage: a slow connector consumes the remaining shared
        // checkpoint-derived budget rather than receiving a fresh timeout of its own. Cluster
        // opens use the exact authority later installed in the actor and callback.
        open_prepared_sinks(
            &mut prepared_sinks,
            pipeline_checkpoint_timeout,
            #[cfg(feature = "cluster")]
            sink_process_authority.as_deref(),
        )
        .await?;

        let mut sinks: Vec<(
            String,
            crate::sink_task::SinkTaskHandle,
            Option<String>,
            String, // input stream name (FROM clause target)
            SinkContract,
            bool, // admitted input is a changelog and must carry canonical weight
        )> = Vec::with_capacity(prepared_sinks.len());
        let mut coordinator_sinks = Vec::with_capacity(prepared_sinks.len());
        for prepared in prepared_sinks {
            let PreparedSink {
                name,
                connector,
                filter_expr,
                input,
                contract,
                expects_changelog,
                write_timeout,
                flush_interval,
                requires_recovery_on_error,
                task_fence,
                config: _,
            } = prepared;
            let abort_cleaner = connector.coordinated_abort_cleaner();
            let terminal_tasks = task_fence.tracker();
            let sink_id: std::sync::Arc<str> = std::sync::Arc::from(name.as_str());
            let handle =
                crate::sink_task::SinkTaskHandle::spawn(crate::sink_task::SinkTaskConfig {
                    name: name.clone(),
                    sink_id,
                    connector,
                    contract,
                    requires_recovery_on_error,
                    channel_capacity: crate::sink_task::DEFAULT_CHANNEL_CAPACITY,
                    flush_interval,
                    write_timeout,
                    event_tx: sink_event_tx.clone(),
                    terminal_tasks,
                    #[cfg(feature = "cluster")]
                    process_authority: sink_process_authority.clone(),
                })
                .with_epoch_gate_stall_timeout(epoch_gate_stall_timeout(&self.config));
            if let Some(metrics) = self.engine_metrics() {
                handle.install_flow_metrics(metrics.flow.sink(&name));
            }
            {
                let mut owned = self.owned_sink_handles.lock();
                debug_assert!(!owned.iter().any(|known| known.same_actor(&handle)));
                owned.push(handle.clone());
            }
            coordinator_sinks.push((name.clone(), handle.clone(), abort_cleaner));
            sinks.push((
                name,
                handle,
                filter_expr,
                input,
                contract,
                expects_changelog,
            ));
            task_fence.handoff();
        }
        drop(sink_event_tx);

        {
            let mut guard = self.coordinator.lock().await;
            if let Some(coord) = guard.as_mut() {
                coord.set_assignment_scoped_sources(
                    sources
                        .iter()
                        .filter(|source| source.assignment_scoped)
                        .map(|source| source.name.clone()),
                );
                for (name, handle, abort_cleaner) in coordinator_sinks {
                    coord.register_sink_with_abort_cleaner(name, handle, abort_cleaner);
                }
            }
        }

        #[cfg(feature = "cluster")]
        {
            let mut guard = self.coordinator.lock().await;
            if let Some(ref mut coord) = *guard {
                // Resolve any interrupted sink epoch before coordinated recovery opens connectors.
                if runtime_mode == RuntimeMode::Cluster {
                    coord.reconcile_sink_open_witness().await?;
                }
            }
        }

        Ok(PipelineSinkSetup {
            sinks,
            direct_sinks: self.direct_sink_inputs(sink_regs, direct_mutation_sources),
            sink_event_rx,
            #[cfg(feature = "cluster")]
            callback_controller,
        })
    }
}

fn epoch_gate_stall_timeout(config: &crate::config::LaminarConfig) -> Option<std::time::Duration> {
    config
        .checkpoint
        .as_ref()?
        .sink_epoch_gate_stall_timeout_ms
        .map(std::time::Duration::from_millis)
}

/// Validated write deadline and periodic flush interval of one sink.
fn sink_write_timing(
    sink: &dyn laminar_connectors::connector::SinkConnector,
    name: &str,
    configured_timeout: Option<u64>,
) -> Result<(std::time::Duration, std::time::Duration), DbError> {
    let write_timeout = configured_timeout.map_or(
        sink.suggested_write_timeout(),
        std::time::Duration::from_millis,
    );
    if write_timeout.is_zero() {
        return Err(DbError::Connector(format!(
            "sink '{name}': write_timeout must be > 0 \
             (check 'sink.write.timeout.ms' or the sink's \
             suggested_write_timeout)"
        )));
    }
    let flush_interval = sink.flush_interval();
    if flush_interval.is_zero() {
        return Err(DbError::Connector(format!(
            "sink '{name}': flush_interval must be > 0"
        )));
    }
    Ok((write_timeout, flush_interval))
}

fn pipeline_sink_config(
    database: &LaminarDB,
    reg: &crate::connector_manager::SinkRegistration,
    stream_output_schemas: &HashMap<String, arrow_schema::SchemaRef>,
    direct_source: Option<&Arc<crate::catalog::SourceEntry>>,
) -> Result<laminar_connectors::config::ConnectorConfig, DbError> {
    use crate::connector_manager::build_sink_config;
    let mut config = build_sink_config(reg, database.config.delivery_guarantee)?;
    let upstream_schema = stream_output_schemas
        .get(&reg.input)
        .cloned()
        .or_else(|| {
            direct_source.map(|entry| crate::direct_mutation::sink_input_schema(&entry.schema))
        })
        .or_else(|| {
            database
                .catalog
                .get_source(&reg.input)
                .map(|e| e.schema.clone())
        })
        .or_else(|| {
            reg.schema_binding
                .as_ref()
                .map(|binding| Arc::new(binding.logical.clone()))
        });
    if let Some(schema) = upstream_schema {
        let schema_str = crate::pipeline_callback::encode_arrow_schema(&schema);
        config.set("_arrow_schema".to_string(), schema_str);
    }
    Ok(config)
}

fn sink_checkpoint_storage_scope(database: &LaminarDB) -> CheckpointStorageScope {
    #[cfg(feature = "cluster")]
    let injected_shared_store = database.cluster_checkpoint_object_store().is_some();
    #[cfg(not(feature = "cluster"))]
    let injected_shared_store = false;
    if database.config.checkpoint.is_none() {
        CheckpointStorageScope::Volatile
    } else if injected_shared_store {
        CheckpointStorageScope::ClusterShared
    } else {
        database.config.object_store_url.as_deref().map_or(
            CheckpointStorageScope::NodeDurable,
            CheckpointStorageScope::for_url,
        )
    }
}

/// This process's writer of sink `name`, named by its node and boot incarnation.
fn destination_writer(
    database: &LaminarDB,
    name: &str,
) -> Result<laminar_connectors::connector::DestinationWriter, DbError> {
    #[cfg(feature = "cluster")]
    if let Some(controller) = database.cluster_controller.lock().as_ref() {
        return Ok(laminar_connectors::connector::DestinationWriter {
            sink_id: name.to_string(),
            process: laminar_core::checkpoint::CheckpointParticipant {
                node_id: controller.instance_id().0,
                boot_incarnation: controller.recovery_incarnation(),
            },
        });
    }
    #[cfg(not(feature = "cluster"))]
    let _ = database;
    Err(DbError::Config(format!(
        "[LDB-5035] sink '{name}' is written by key from several cluster nodes, which needs this \
         node's cluster controller"
    )))
}

/// Tell a cluster's sink whether other nodes write other keys of its destination. A
/// checkpoint-committable sink has one designated committer, never a writer per process.
pub(crate) fn share_keyed_destination(
    database: &LaminarDB,
    sink: &mut dyn laminar_connectors::connector::SinkConnector,
    name: &str,
    contract: SinkContract,
) -> Result<(), DbError> {
    if contract.topology == SinkTopology::KeyPartitioned && !contract.is_checkpoint_committable() {
        sink.share_destination_by_key(destination_writer(database, name)?);
    }
    Ok(())
}

async fn admit_and_bind_sink(
    database: &LaminarDB,
    sink: &mut dyn laminar_connectors::connector::SinkConnector,
    context: SinkAdmissionContext<'_>,
) -> Result<(SinkContract, Option<u64>), DbError> {
    let (name, runtime) = (context.name, context.runtime);
    let admitted = admit_sink(sink, context)?;
    let (contract, _) = admitted;
    if runtime == RuntimeMode::Cluster {
        share_keyed_destination(database, sink, name, contract)?;
    }
    if !contract.is_checkpoint_committable() {
        return Ok(admitted);
    }
    let runtime_context = {
        let coordinator = database.coordinator.lock().await;
        let coordinator = coordinator.as_ref().ok_or_else(|| {
            DbError::Connector(format!(
                "sink '{name}' requires checkpoint coordination but no coordinator exists"
            ))
        })?;
        laminar_connectors::connector::SinkRuntimeContext {
            deployment_id: coordinator.bound_deployment_id()?.to_owned(),
            sink_id: name.to_string(),
            participant_id: coordinator.participant_id(),
        }
    };
    sink.bind_runtime_context(runtime_context)
        .map_err(|error| {
            DbError::Connector(format!(
                "Cannot bind checkpoint identity for sink '{name}': {error}"
            ))
        })?;
    Ok(admitted)
}

/// Whether `name` is a source placed on one node at a time.
fn is_placed_singleton(sources: &[TrackedSourceRegistration], name: &str) -> bool {
    sources
        .iter()
        .any(|source| source.name == name && super::runs_on_one_node(source.contract()))
}

/// Set each source's [`ReplayRequirement`]: only a source upstream of an at-least-once sink that
/// applies changes by key must repeat its output. When a stream's inputs are unknown, every
/// source keeps the requirement.
pub(super) fn set_replay_requirements(
    sources: &mut [TrackedSourceRegistration],
    sinks: &[PipelineSink],
    sink_regs: &HashMap<String, crate::connector_manager::SinkRegistration>,
    stream_regs: &HashMap<String, crate::connector_manager::StreamRegistration>,
) {
    let Some(upstream) = keyed_sink_upstream(
        sinks
            .iter()
            .map(|(name, .., contract, _)| (name.as_str(), *contract)),
        sink_regs,
        stream_regs,
    ) else {
        return;
    };
    for source in sources {
        if !upstream.contains(&source.name) {
            source.set_replay_requirement(ReplayRequirement::FromCheckpoint);
        }
    }
}

/// Every stream and source upstream of an at-least-once sink that applies changes by key, or
/// `None` when a stream on the way reads nothing its SQL names, which means it did not parse. A
/// sink without a connector delivers to the application, which may apply changes by key.
pub(super) fn keyed_sink_upstream<'a>(
    sinks: impl IntoIterator<Item = (&'a str, SinkContract)>,
    sink_regs: &HashMap<String, crate::connector_manager::SinkRegistration>,
    stream_regs: &HashMap<String, crate::connector_manager::StreamRegistration>,
) -> Option<rustc_hash::FxHashSet<String>> {
    let keyed = sinks
        .into_iter()
        .filter(|(_, contract)| {
            !contract.is_checkpoint_committable() && contract.applies_changes_by_key()
        })
        .filter_map(|(name, _)| sink_regs.get(name));
    let application = sink_regs
        .values()
        .filter(|sink| sink.connector_type.is_none());
    let mut pending: Vec<String> = keyed
        .chain(application)
        .flat_map(|sink| std::iter::once(&sink.input).chain(&sink.query_inputs))
        .cloned()
        .collect();
    let mut upstream = rustc_hash::FxHashSet::default();
    while let Some(name) = pending.pop() {
        if !upstream.insert(name.clone()) {
            continue;
        }
        if let Some(stream) = stream_regs.get(&name) {
            let inputs = stream.input_names();
            if inputs.is_empty() {
                return None;
            }
            pending.extend(inputs);
        }
    }
    Some(upstream)
}
