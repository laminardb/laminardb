#[cfg(feature = "cluster")]
use super::RuntimeMode;
use super::{DbError, HashMap, LaminarDB};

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

        let (source_regs, sink_regs, stream_regs, table_regs, has_external, process_regs) = {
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

        #[cfg(feature = "cluster")]
        let mut stream_regs = stream_regs;

        for (name, reg) in &source_regs {
            tracing::debug!(source = %name, connector_type = ?reg.connector_type, "Registered source");
        }
        for (name, reg) in &sink_regs {
            tracing::debug!(sink = %name, connector_type = ?reg.connector_type, "Registered sink");
        }

        let startup_runtime = self.runtime_mode();
        self.validate_process_source_orders(&process_regs, &source_regs)?;

        let temporal_source_roles = self.validate_persisted_temporal_source_contracts(
            &source_regs,
            &sink_regs,
            &stream_regs,
            startup_runtime,
        )?;
        let ordered_interval_admissions = self
            .validate_persisted_interval_source_contracts(
                &source_regs,
                &sink_regs,
                &stream_regs,
                startup_runtime,
            )
            .await?;
        let mutation_routes = self.validate_mutation_source_routes(
            (&source_regs, &sink_regs, &stream_regs),
            &temporal_source_roles,
            &ordered_interval_admissions,
            startup_runtime,
        )?;

        let injected_cluster_checkpoint_store =
            self.validate_startup_durability(startup_runtime)?;

        // Identity binds each stream's exchange plan, so resolve the plan before identity.
        self.revalidate_persisted_cluster_query_shapes(&stream_regs)
            .await?;
        let resolved_stream_outputs = super::resolve_stream_output_schemas(
            &self.ctx,
            &stream_regs,
            &self.static_table_names(),
            &ordered_interval_admissions.joins,
            &mutation_routes.changelog,
            &crate::exchange_plan::source_event_times(&self.catalog),
        )
        .await?;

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
                crate::pipeline_identity::PipelineRegistrations::new(
                    source_regs.values(),
                    sink_regs.values(),
                    stream_regs.values(),
                    table_regs.values(),
                )
                .with_process_functions(process_regs.iter()),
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

        #[cfg(feature = "cluster")]
        if startup_runtime == RuntimeMode::Cluster {
            self.bind_startup_subscriptions(
                &mut stream_regs,
                pipeline_identity.as_ref(),
                topology.as_ref(),
            )
            .await?;
        }

        let install_runtime = has_external || !stream_regs.is_empty() || !process_regs.is_empty();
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
