use super::{
    DbError, FxHashMap, HashMap, LaminarDB, OrderedIntervalAdmissions, ResolvedStreamOutputs,
    RuntimeMode, TemporalSourceRole,
};

impl LaminarDB {
    pub(crate) fn build_registered_source_config(
        &self,
        source_name: &str,
        registration: &crate::connector_manager::SourceRegistration,
    ) -> Result<laminar_connectors::config::ConnectorConfig, DbError> {
        let mut config = crate::connector_manager::build_source_config(registration)?;
        if let Some(entry) = self.catalog.get_source(source_name) {
            config.set(
                "_arrow_schema".to_string(),
                crate::pipeline_callback::encode_arrow_schema(&entry.schema),
            );
            crate::ddl::schema_resolution::set_primary_key_columns(&mut config, &entry.primary_key);
        }
        Ok(config)
    }

    pub(super) async fn start_inner(
        &self,
        #[cfg(feature = "cluster")] mut topology: Option<crate::db::PreparedTopologyRestore>,
    ) -> Result<(), DbError> {
        let runtime_shutdown = tokio_util::sync::CancellationToken::new();
        *self.runtime_shutdown.write() = runtime_shutdown.clone();
        #[cfg(feature = "cluster")]
        self.installed_topology_runtime.lock().take();
        if self.is_closed() {
            runtime_shutdown.cancel();
            return Err(DbError::Shutdown);
        }
        #[cfg(feature = "cluster")]
        if let Some(image) = topology.as_mut() {
            self.validate_topology_runtime_image(image).await?;
        }

        let startup_runtime = self.runtime_mode();
        let pipeline = self.admit_registered_pipeline(startup_runtime).await?;
        let injected_cluster_checkpoint_store =
            self.validate_startup_durability(startup_runtime)?;
        // Identity binds each stream's exchange plan, so resolve the plan before identity.
        self.revalidate_persisted_cluster_query_shapes(&pipeline.streams)
            .await?;
        let resolved_stream_outputs = self.resolve_registered_outputs(&pipeline).await?;

        // Freeze assignment publication before checkpoint initialization snapshots the registry.
        // The previous, narrower guard in `start_connector_pipeline` left a window where a watcher
        // could advance the registry after the coordinator captured its version but before runtime
        // launch, binding the new graph to the stale assignment.
        #[cfg(feature = "cluster")]
        let startup_assignment_guard = if startup_runtime == RuntimeMode::Cluster {
            Some(self.assignment_adoption_lock.lock().await)
        } else {
            None
        };

        let pipeline_identity = self
            .initialize_checkpointing(
                pipeline.identity_registrations(),
                &resolved_stream_outputs.exchange_plan,
                startup_runtime,
                injected_cluster_checkpoint_store,
                {
                    #[cfg(feature = "cluster")]
                    {
                        topology
                            .as_ref()
                            .map(|image| image.input.descriptor().deployment_id.as_str())
                    }
                    #[cfg(not(feature = "cluster"))]
                    {
                        None
                    }
                },
            )
            .await?;
        let install_runtime = pipeline.installs_runtime();
        let RegisteredPipeline {
            sources: source_regs,
            sinks: sink_regs,
            streams: stream_regs,
            tables: table_regs,
            has_external,
            process_functions: _,
            temporal_source_roles,
            ordered_interval_admissions,
            mutation_routes,
        } = pipeline;
        #[cfg(feature = "cluster")]
        let (mut stream_regs, mut sink_regs) = (stream_regs, sink_regs);

        #[cfg(feature = "cluster")]
        if startup_runtime == RuntimeMode::Cluster {
            self.bind_startup_subscriptions(
                &mut stream_regs,
                pipeline_identity.as_ref(),
                topology.as_ref(),
            )
            .await?;
            self.bind_startup_sink_schemas(&mut sink_regs, topology.as_ref())
                .await?;
        }

        // Every cluster catalog change is a topology migration admitted through the live
        // checkpoint coordinator, so an empty cluster still needs one to accept its first object.
        #[cfg(feature = "cluster")]
        let install_runtime = install_runtime || startup_runtime == RuntimeMode::Cluster;
        if install_runtime {
            tracing::info!(
                sources = source_regs.len(),
                sinks = sink_regs.len(),
                streams = stream_regs.len(),
                tables = table_regs.len(),
                has_external,
                "Starting pipeline"
            );
            Box::pin(self.start_connector_pipeline(
                source_regs,
                sink_regs,
                stream_regs,
                table_regs,
                has_external,
                pipeline_identity,
                temporal_source_roles,
                ordered_interval_admissions,
                mutation_routes,
                resolved_stream_outputs,
                runtime_shutdown,
                #[cfg(feature = "cluster")]
                topology,
            ))
            .await?;
        } else {
            tracing::info!(
                sources = source_regs.len(),
                sinks = sink_regs.len(),
                "Starting in embedded (in-memory) mode — no streams"
            );
            self.seal_local_catalog_without_recovery().await?;
        }

        #[cfg(feature = "cluster")]
        drop(startup_assignment_guard);

        Ok(())
    }

    /// Read the registered catalog and validate its admissions in the order a start does.
    pub(crate) async fn admit_registered_pipeline(
        &self,
        runtime: RuntimeMode,
    ) -> Result<RegisteredPipeline, DbError> {
        let (sources, sinks, streams, tables, has_external, process_functions) = {
            let mgr = self.connector_manager.lock();
            (
                mgr.sources().clone(),
                mgr.sinks().clone(),
                mgr.streams().clone(),
                mgr.tables().clone(),
                mgr.has_external_connectors(),
                mgr.process_functions()
                    .values()
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        };
        for (name, reg) in &sources {
            tracing::debug!(source = %name, connector_type = ?reg.connector_type, "Registered source");
        }
        for (name, reg) in &sinks {
            tracing::debug!(sink = %name, connector_type = ?reg.connector_type, "Registered sink");
        }
        self.admit_registered_process_functions()?;
        let temporal_source_roles =
            self.validate_persisted_temporal_source_contracts(&sources, &sinks, &streams, runtime)?;
        let ordered_interval_admissions = self
            .validate_persisted_interval_source_contracts(&sources, &sinks, &streams, runtime)
            .await?;
        let mutation_routes = self.validate_mutation_source_routes(
            (&sources, &sinks, &streams),
            &temporal_source_roles,
            &ordered_interval_admissions,
            runtime,
        )?;
        Ok(RegisteredPipeline {
            sources,
            sinks,
            streams,
            tables,
            has_external,
            process_functions,
            temporal_source_roles,
            ordered_interval_admissions,
            mutation_routes,
        })
    }

    /// Compatibility identities of the registered catalog, derived exactly as a local start
    /// derives its checkpoint identity.
    pub(crate) async fn local_compatibility_identities(
        &self,
    ) -> Result<crate::pipeline_identity::PipelineCompatibilityIdentities, DbError> {
        let pipeline = self.admit_registered_pipeline(RuntimeMode::Local).await?;
        let outputs = self.resolve_registered_outputs(&pipeline).await?;
        self.compatibility_identities_of(&pipeline, &outputs)
    }

    /// The registered catalog compiled as a local start compiles it, without starting anything.
    pub(crate) async fn compile_local_topology(&self) -> Result<CompiledLocalTopology, DbError> {
        let pipeline = self.admit_registered_pipeline(RuntimeMode::Local).await?;
        let outputs = self.resolve_registered_outputs(&pipeline).await?;
        let identities = self.compatibility_identities_of(&pipeline, &outputs)?;
        let graph = self.build_connector_operator_graph(
            &pipeline.streams,
            &pipeline.tables,
            &outputs,
            &pipeline.ordered_interval_admissions.joins,
            Some(&identities.pipeline),
        )?;
        Ok(CompiledLocalTopology {
            identities,
            pipeline,
            outputs,
            graph,
        })
    }

    fn compatibility_identities_of(
        &self,
        pipeline: &RegisteredPipeline,
        outputs: &ResolvedStreamOutputs,
    ) -> Result<crate::pipeline_identity::PipelineCompatibilityIdentities, DbError> {
        crate::pipeline_identity::compatibility_identities(
            &crate::pipeline_identity::PipelineIdentityContext::new(
                &self.config,
                &self.catalog,
                &self.connector_registry,
                pipeline.identity_registrations(),
                &outputs.exchange_plan,
                self.checkpoint_key_groups().get(),
            ),
        )
    }

    /// Resolve every registered stream's output schema and exchange plan.
    pub(crate) async fn resolve_registered_outputs(
        &self,
        pipeline: &RegisteredPipeline,
    ) -> Result<ResolvedStreamOutputs, DbError> {
        super::resolve_stream_output_schemas(
            &self.ctx,
            &pipeline.streams,
            &self.static_table_names(),
            &pipeline.ordered_interval_admissions.joins,
            &pipeline.mutation_routes.changelog,
            &self.declared_event_times(),
        )
        .await
    }

    #[cfg(feature = "cluster")]
    async fn bind_startup_subscriptions(
        &self,
        stream_regs: &mut HashMap<String, crate::connector_manager::StreamRegistration>,
        pipeline_identity: Option<&laminar_core::checkpoint::PipelineIdentity>,
        topology: Option<&crate::db::PreparedTopologyRestore>,
    ) -> Result<(), DbError> {
        if let Some(identity) = pipeline_identity {
            self.bind_shuffle_pipeline_identity(identity)?;
        }
        if let Some(image) = topology {
            // The restored graph already binds the preserved incarnations and sequences.
            // Fresh definition binding would overwrite their public catalog certificates.
            stream_regs.clone_from(image.candidate.connector_manager.lock().streams());
        } else {
            self.bind_replayed_topology_fence()?;
            self.bind_subscription_output_certificates(stream_regs, pipeline_identity)
                .await?;
        }
        self.connector_manager
            .lock()
            .install_stream_subscription_certificates(stream_regs)?;
        let certified_streams = stream_regs
            .values()
            .filter(|stream| stream.subscription_certificate.is_some())
            .count();
        tracing::debug!(
            certified_streams,
            "Bound cluster subscription output distributions"
        );
        Ok(())
    }

    #[cfg(feature = "cluster")]
    pub(crate) async fn bind_subscription_output_certificates(
        &self,
        stream_regs: &mut HashMap<String, crate::connector_manager::StreamRegistration>,
        pipeline_identity: Option<&laminar_core::checkpoint::PipelineIdentity>,
    ) -> Result<(), DbError> {
        use laminar_core::checkpoint::ChangelogMode;

        if !stream_regs
            .values()
            .any(|registration| registration.subscription_output.is_some())
        {
            return Ok(());
        }
        let pipeline_identity = pipeline_identity.cloned().ok_or_else(|| {
            DbError::Checkpoint("cluster subscription output has no bound pipeline identity".into())
        })?;
        let deployment_id = {
            let coordinator = self.coordinator.lock().await;
            let coordinator = coordinator.as_ref().ok_or_else(|| {
                DbError::Checkpoint(
                    "cluster subscription output requires checkpoint coordination".into(),
                )
            })?;
            coordinator.bound_deployment_id()?.to_owned()
        };
        let deployment_id = uuid::Uuid::parse_str(&deployment_id).map_err(|error| {
            DbError::Checkpoint(format!(
                "cluster subscription deployment identity is invalid: {error}"
            ))
        })?;

        let catalog = self.catalog_manifest_store.lock().clone();
        let preserved = match catalog {
            Some(catalog) => catalog.committed_topology_subscriptions().await?,
            None => Vec::new(),
        };

        let mut names = stream_regs.keys().cloned().collect::<Vec<_>>();
        names.sort_unstable();
        for name in names {
            let registration = stream_regs.get_mut(&name).ok_or_else(|| {
                DbError::InvalidOperation(format!(
                    "stream registration '{name}' disappeared during subscription certificate binding"
                ))
            })?;
            let Some(output) = registration.subscription_output.as_ref() else {
                continue;
            };
            let schema =
                crate::pipeline_lifecycle::plan_output_schema(&self.ctx, &registration.query_sql)
                    .await
                    .ok_or_else(|| {
                        DbError::InvalidOperation(format!(
                    "cluster subscription output schema for stream '{name}' could not be resolved"
                ))
                    })?;
            let schema = if output.changelog_mode() == ChangelogMode::WeightedRetractInsert {
                let mut fields = schema
                    .fields()
                    .iter()
                    .map(|field| field.as_ref().clone())
                    .collect::<Vec<_>>();
                fields.push(arrow_schema::Field::new(
                    laminar_core::changelog::WEIGHT_COLUMN,
                    arrow_schema::DataType::Int64,
                    false,
                ));
                arrow_schema::Schema::new(fields)
            } else {
                schema.as_ref().clone()
            };
            let schema_fingerprint =
                crate::pipeline_identity::subscription_schema_fingerprint(&schema)?;
            let derived = output.bind(
                deployment_id,
                registration.catalog_generation,
                &name,
                schema_fingerprint,
                registration.subscription_retention_bytes,
                pipeline_identity.clone(),
                self.checkpoint_key_groups(),
            )?;
            registration.subscription_certificate =
                Some(preserved_subscription_certificate(&preserved, derived)?);
        }
        Ok(())
    }

    pub(crate) async fn revalidate_persisted_cluster_query_shapes(
        &self,
        stream_regs: &HashMap<String, crate::connector_manager::StreamRegistration>,
    ) -> Result<bool, DbError> {
        let mut streams: Vec<_> = stream_regs.values().collect();
        streams.sort_by(|left, right| left.name.cmp(&right.name));
        let mut has_ownership_partitioned_state = false;
        for stream in streams {
            let plan = crate::ddl::PlannedStreamingQuery {
                emit_clause: stream.emit_clause.clone(),
                window_config: stream.window_config.clone(),
                order_config: stream.order_config.clone(),
                join_config: stream.join_config.clone(),
                has_analytic: stream.has_analytic,
                has_frame: stream.has_frame,
                subscription_output: stream.subscription_output.clone(),
            };
            self.validate_interval_join_schema(&stream.name, &stream.query_sql, &plan)
                .await?;
            if let Some(message) = self
                .unwatermarked_window_message(&stream.name, &stream.query_sql, &plan)
                .await
            {
                tracing::warn!("{message}");
            }
            has_ownership_partitioned_state |= self
                .validate_cluster_query_shape(
                    "persisted stream",
                    &stream.name,
                    &stream.query_sql,
                    &plan,
                )
                .await?;
        }
        Ok(has_ownership_partitioned_state)
    }
}

/// A stream preserved by the committed migration keeps its root generation; every other field
/// must equal the fresh derivation, or the restored catalog is not the certified incarnation.
#[cfg(feature = "cluster")]
fn preserved_subscription_certificate(
    preserved: &[laminar_core::checkpoint::OutputDistributionCertificate],
    derived: laminar_core::checkpoint::OutputDistributionCertificate,
) -> Result<laminar_core::checkpoint::OutputDistributionCertificate, DbError> {
    let Some(target) = preserved
        .iter()
        .find(|certificate| certificate.stream_id == derived.stream_id)
    else {
        return Ok(derived);
    };
    let expected = laminar_core::checkpoint::OutputDistributionCertificate {
        stream_generation: target.stream_generation,
        ..derived
    };
    if &expected != target {
        return Err(laminar_core::cluster::control::TopologyError::Conflict(format!(
            "stream '{}' differs from the subscription incarnation preserved by its committed topology",
            target.stream_id
        ))
        .into());
    }
    Ok(expected)
}

/// The registered catalog and the admissions a start derives from it before it binds a
/// checkpoint identity.
pub(crate) struct RegisteredPipeline {
    pub(crate) sources: HashMap<String, crate::connector_manager::SourceRegistration>,
    pub(crate) sinks: HashMap<String, crate::connector_manager::SinkRegistration>,
    pub(crate) streams: HashMap<String, crate::connector_manager::StreamRegistration>,
    pub(crate) tables: HashMap<String, crate::connector_manager::TableRegistration>,
    pub(crate) has_external: bool,
    pub(crate) process_functions: Vec<crate::process_function::ProcessFunctionRegistration>,
    pub(crate) temporal_source_roles: FxHashMap<String, TemporalSourceRole>,
    pub(crate) ordered_interval_admissions: OrderedIntervalAdmissions,
    pub(crate) mutation_routes: super::direct_mutation_routes::MutationRoutes,
}

impl RegisteredPipeline {
    /// Whether a start runs the connector pipeline: without external connectors, streams or
    /// process functions there is nothing to run and no checkpoint to take.
    pub(crate) fn installs_runtime(&self) -> bool {
        self.has_external || !self.streams.is_empty() || !self.process_functions.is_empty()
    }

    /// The registrations the checkpoint identity binds.
    pub(crate) fn identity_registrations(
        &self,
    ) -> crate::pipeline_identity::PipelineRegistrations<'_> {
        crate::pipeline_identity::PipelineRegistrations::new(
            self.sources.values(),
            self.sinks.values(),
            self.streams.values(),
            self.tables.values(),
        )
        .with_process_functions(self.process_functions.iter())
    }
}

/// A registered catalog compiled as a local start compiles it.
pub(crate) struct CompiledLocalTopology {
    pub(crate) identities: crate::pipeline_identity::PipelineCompatibilityIdentities,
    pub(crate) pipeline: RegisteredPipeline,
    pub(crate) outputs: ResolvedStreamOutputs,
    pub(crate) graph: crate::operator_graph::OperatorGraph,
}
