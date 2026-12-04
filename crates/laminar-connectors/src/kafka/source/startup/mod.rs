//! Validated source startup, assignment, and schema-registry prefetch.

use super::{
    assignment_seek_tpl, build_vnode_assignment_tpl, consumer_creation_error,
    decode_partition_baselines, deterministic_initial_offset, fetch_explicit_topic_metadata,
    fetch_partition_low_watermarks, fetch_partition_watermarks, info,
    kafka_bootstrap_is_unassigned, kafka_input_channels, kafka_partition_routes,
    kafka_partition_set, lock_or_recover, resolve_timestamp_offsets, select_deserializer,
    startup_default_offset, validate_kafka_assignment, validate_kafka_partition_results,
    validate_partition_baselines, validate_positions_not_expired, validate_resume_input_channels,
    Arc, AvroDeserializer, ClientConfig, ConnectorError, ConnectorState, Consumer,
    DeliveryGuarantee, Format, KafkaAssignmentPublication, KafkaPartitionBaselines,
    KafkaPartitionRoutes, KafkaPartitionSet, KafkaRotationBaselines, KafkaSource,
    KafkaSourceConfig, KafkaStartPlan, LaminarConsumerContext, OffsetTracker, Ordering,
    SourcePosition, SourceStart, StartupMode, StreamConsumer, TopicPartitionList,
    TopicSubscription,
};

mod modes;
mod validation;
mod vnode;

use validation::VnodeStartInventory;

/// What to do with a topic when the broker does not answer its configuration lookup.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum UnansweredLookup {
    /// A running source must not stop for a slow broker.
    Accept,
    /// A source being added can be retried. Accepting it could fail its start after the migration
    /// commits.
    Refuse,
}

/// A guaranteed append source replays its exact history from a checkpoint, which compaction may
/// remove inside the replay range. A Debezium source applies keyed upserts, whose current state
/// converges on a compacted topic. A topic whose configuration cannot be read for lack of
/// `DescribeConfigs` permission is accepted with a warning, so the check never blocks a deployment
/// that worked before it.
pub(super) async fn validate_retention_contract(
    config: &KafkaSourceConfig,
    client: &ClientConfig,
    unanswered: UnansweredLookup,
) -> Result<(), ConnectorError> {
    if config.format == Format::Debezium {
        return Ok(());
    }
    let TopicSubscription::Topics(topics) = &config.subscription else {
        return Ok(());
    };
    let connection = crate::kafka::librdkafka::connection_subset(client);
    for topic in topics {
        let settings = match crate::kafka::topic_config::describe_topic(
            &connection,
            topic,
            std::time::Duration::from_secs(5),
        )
        .await
        {
            Ok(settings) => settings,
            Err(error @ ConnectorError::ConnectionFailed(_))
                if unanswered == UnansweredLookup::Refuse =>
            {
                return Err(error);
            }
            Err(error) => {
                tracing::warn!(
                    topic = %topic,
                    %error,
                    "cannot verify the Kafka topic's cleanup.policy; a compacted topic can lose \
                     records inside a recovery replay range"
                );
                continue;
            }
        };
        if crate::kafka::topic_config::compacts(&settings) {
            return Err(ConnectorError::ConfigurationError(format!(
                "Kafka topic '{topic}' is compacted: compaction can remove records inside a \
                 recovery replay range, so an append source cannot guarantee delivery from it. \
                 Use cleanup.policy=delete or best-effort delivery"
            )));
        }
    }
    Ok(())
}

impl KafkaSource {
    pub(super) async fn start_with_contract(
        &mut self,
        request: SourceStart,
    ) -> Result<(), ConnectorError> {
        let (mut config, position, delivery) = request.into_parts();
        let metadata = crate::kafka::schema_configuration::source(&config, &self.config);
        if config.schema_binding().is_none() {
            if metadata
                .get("format")
                .is_some_and(|format| format.eq_ignore_ascii_case("avro"))
                && !matches!(position, SourcePosition::Initial)
            {
                return Err(ConnectorError::SchemaMismatch("Kafka recovery requires its committed native reader contract; migrate legacy catalog records without rediscovering latest".into()));
            }
            let explicit = config
                .arrow_schema()
                .or_else(|| (!self.schema.fields().is_empty()).then(|| Arc::clone(&self.schema)));
            let binding = match crate::kafka::schema_resolution::resolve_source_with_registry(
                &metadata,
                explicit,
                self.schema_registry.as_deref(),
            )
            .await
            {
                Ok(binding) => binding,
                Err(error) => {
                    if self.config.format == Format::Avro {
                        self.fail_startup();
                    }
                    return Err(error);
                }
            };
            config.set_schema_binding(binding)?;
        }
        #[cfg(feature = "fpml")]
        if metadata
            .get("format")
            .is_some_and(|format| format.eq_ignore_ascii_case("fpml"))
        {
            self.start_fpml(&metadata, config.schema_binding()).await?;
        }
        self.start_inner(SourceStart::new(config, position, delivery)?)
            .await
    }

    pub(super) async fn start_inner(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        if self.state != ConnectorState::Created {
            return Err(ConnectorError::InvalidState {
                expected: ConnectorState::Created.to_string(),
                actual: self.state.to_string(),
            });
        }
        if let Some((config, checkpoint)) = request.initialized_checkpoint() {
            // Read-only full inventory/retention validation precedes active consumer creation.
            // Reuse the sealed numeric vector; never resolve latest, subscribe, poll or commit.
            self.inspect_initial_position_inner(config, Some(checkpoint))
                .await?;
        }
        let KafkaStartPlan {
            config: kafka_config,
            delivery,
            has_saved_position,
            resume_input_channels,
            resume_baselines,
        } = self.prepare_start(request)?;
        self.progress = self
            .metrics_registry
            .as_ref()
            .filter(|_| !self.source_name.is_empty())
            .map(|registry| super::KafkaProgress::register(registry, &self.source_name))
            .transpose()?;
        let mut rdkafka_config: ClientConfig = kafka_config.to_rdkafka_config();
        if delivery != DeliveryGuarantee::BestEffort
            || matches!(
                &kafka_config.startup_mode,
                StartupMode::SpecificOffsets(_) | StartupMode::Timestamp(_)
            )
        {
            // Once the engine owns the cursor, retention must surface as a fault. Allowing
            // librdkafka to auto-reset would silently cross the sealed checkpoint cut after the
            // preflight watermark validation (including a retention race while paused).
            rdkafka_config.set("auto.offset.reset", "error");
        }
        if has_saved_position {
            rdkafka_config.set("allow.auto.create.topics", "false");
        }
        info!(
            source = %self.source_name,
            settings = ?crate::kafka::librdkafka::redacted_settings(&rdkafka_config),
            "Kafka consumer effective configuration"
        );
        let context = LaminarConsumerContext::new(
            Arc::clone(&self.rebalance_state),
            Arc::clone(&self.rebalance_counter),
            Arc::clone(&self.revoke_generation),
            Arc::clone(&self.assign_generation),
            // IntCounter::clone is an Arc bump; these are shared with the
            // metrics struct and bumped from librdkafka's background thread
            // inside `commit_callback`.
            self.metrics.commits.clone(),
            self.metrics.commit_failures.clone(),
        );
        let consumer: StreamConsumer<LaminarConsumerContext> = rdkafka_config
            .create_with_context(context)
            .map_err(|error| consumer_creation_error(&error))?;
        // Install ownership before any fallible activation work. If metadata, assignment, or
        // subscription fails, the source task's cleanup path can move the final consumer drop to
        // the bounded blocking reaper instead of running librdkafka Drop on a Tokio worker.
        let consumer = Arc::new(consumer);
        self.consumer = Some(Arc::clone(&consumer));
        if delivery != DeliveryGuarantee::BestEffort {
            validate_retention_contract(&kafka_config, &rdkafka_config, UnansweredLookup::Accept)
                .await?;
        }

        let vnode_assigned = self
            .assign_vnode_partitions(
                &consumer,
                &kafka_config,
                delivery,
                has_saved_position,
                &resume_baselines,
            )
            .await?;
        let local_guaranteed_assignment = self
            .assign_local_guaranteed_partitions(
                &consumer,
                &kafka_config,
                delivery,
                vnode_assigned,
                has_saved_position,
                resume_input_channels.as_deref(),
                &resume_baselines,
            )
            .await?;
        self.activate_remaining_assignment(
            &consumer,
            &kafka_config,
            vnode_assigned,
            local_guaranteed_assignment,
            has_saved_position,
            resume_input_channels.as_deref(),
            &resume_baselines,
        )
        .await?;

        // Reader startup stays deferred until the first poll. Group
        // assignments are paused by the callback and explicitly seeked from
        // the position installed above before any record can enter the channel.

        self.state = ConnectorState::Running;
        self.start_progress();
        info!("Kafka source connector started successfully");
        Ok(())
    }
}
