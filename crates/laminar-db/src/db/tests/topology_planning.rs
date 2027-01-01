//! Public embedded validation over real durable catalog authority and the production planner.

use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use futures::TryStreamExt;
use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::{ConnectorConfig, ConnectorInfo};
use laminar_connectors::connector::{
    DeliveryGuarantee, SinkConnector, SinkConsistency, SinkContract, SinkInputMode, SinkTopology,
    SourceBatch, SourceConnector, SourceConsistency, SourceContract, SourceInputMode,
    SourceRowPositionCapability, SourceStart, SourceTopology, WriteResult,
};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::schema::resolution::{SchemaCapabilities, SchemaPreparation};
use laminar_core::cluster::control::{CheckpointDecisionStore, TopologyError, TopologyVersion};
use laminar_core::state::{NodeId, VnodeRegistry};
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::{ClusterTopologyObjectTransition, TopologyInitialization, TopologyValidationScope};

async fn bootstrap(candidate: &LaminarDB, sql: &str) -> Result<ExecuteResult, DbError> {
    CATALOG_BOOTSTRAP
        .scope((), candidate.execute_single_already_gated(sql))
        .await
}

fn process_source(name: &str) -> String {
    use crate::process_function::cluster_recovery_tests::source::SOURCE;

    format!(
        "CREATE SOURCE {name} (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM \"{SOURCE}\""
    )
}

#[tokio::test]
async fn a_catalog_that_lacks_a_process_output_is_not_sealed() {
    use crate::process_function::cluster_recovery_tests::source::{register, SourceProbe};
    use crate::process_function::named_output_tests::{triage_descriptor, Triage};

    let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let authority = test_catalog_authority(objects).await;
    let db = LaminarDB::builder()
        .cluster_controller(Arc::clone(&authority.controller))
        .cluster_checkpoint_object_store(Arc::clone(&authority.checkpoint_store))
        .catalog_manifest_store(Arc::clone(&authority.manifest_store))
        .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
        .register_connector(register(
            Arc::new(SourceProbe::default()),
            Vec::new().into(),
        ))
        .build()
        .await
        .unwrap();
    db.register_native_process_function(
        "activity",
        "events",
        triage_descriptor(),
        Arc::new(Triage),
    )
    .await
    .unwrap();
    let source = [process_source("events")];
    let mut complete = source.to_vec();
    complete.extend(db.process_function_bootstrap_sql("activity").unwrap());
    let alerts = complete
        .iter()
        .position(|statement| statement.contains("STREAM activity_alerts"))
        .unwrap();
    let mut omitted = complete.clone();
    omitted.remove(alerts);
    let mut taken = complete.clone();
    taken[alerts] = process_source("activity_alerts");
    for incomplete in [omitted, taken] {
        let error = db
            .execute_cluster_bootstrap_batch(&incomplete)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("lacks output 'activity_alerts'"), "{error}");
        assert!(authority.manifest_store.load().await.unwrap().is_none());
    }
    let mut removed_later = complete.clone();
    removed_later.push(complete[alerts].replace("activity_alerts", "activity_removed"));
    let refused = db.execute_cluster_bootstrap_batch(&removed_later).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("names 'activity_removed'"), "{error}");
    let other_source = [process_source("other")];
    let refused = db.execute_cluster_bootstrap_batch(&other_source).await;
    let error = refused.unwrap_err().to_string();
    assert!(
        error.contains("'activity' reads 'events', which the catalog"),
        "{error}"
    );
    assert!(authority.manifest_store.load().await.unwrap().is_none());
    db.execute_cluster_bootstrap_batch(&source).await.unwrap();
    let sealed = authority.manifest_store.load().await.unwrap().unwrap();
    let definitions = sealed.entries.iter().map(|entry| entry.ddl.as_str());
    assert_eq!(definitions.collect::<Vec<_>>(), complete);
    for unchanged in [&complete[..], &source] {
        db.execute_cluster_bootstrap_batch(unchanged).await.unwrap();
    }
    db.shutdown().await.unwrap();
}

#[cfg(all(feature = "kafka", feature = "cluster"))]
#[tokio::test]
async fn isolated_catalog_resolves_installed_process_outputs_for_sink_admission() {
    use crate::process_function::cluster_recovery_tests::source::{register, SourceProbe};
    use crate::process_function::named_output_tests::{triage_descriptor, Triage};

    let base = LaminarDB::builder()
        .delivery_guarantee(laminar_connectors::connector::DeliveryGuarantee::AtLeastOnce)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .register_connector(register(
            Arc::new(SourceProbe::default()),
            Vec::new().into(),
        ))
        .build()
        .await
        .unwrap();
    let candidate = base.isolated_topology_catalog().unwrap();
    candidate
        .register_native_process_function(
            "activity",
            "events",
            triage_descriptor(),
            Arc::new(Triage),
        )
        .await
        .unwrap();
    bootstrap(&candidate, &process_source("events"))
        .await
        .unwrap();
    let streams = ["activity", "activity_alerts", "activity_dead_letter"];
    let definitions = candidate
        .process_function_bootstrap_sql("activity")
        .unwrap();
    assert_eq!(definitions.len(), streams.len());
    for (stream, definition) in streams.into_iter().zip(definitions) {
        // Without its main output, the function is only offered.
        if stream != "activity" {
            let admitted = candidate
                .admit_registered_pipeline(crate::db::RuntimeMode::Cluster)
                .await;
            let error = admitted.err().map(|error| error.to_string()).unwrap();
            assert!(
                error.contains("the catalog of the cluster lacks output"),
                "without {stream}: {error}"
            );
        }
        bootstrap(&candidate, &definition).await.unwrap();
        let sink = format!(
            "CREATE SINK {stream}_sink FROM {stream} INTO KAFKA \
             ('bootstrap.servers' = '127.0.0.1:1', 'topic' = '{stream}') FORMAT JSON"
        );
        bootstrap(&candidate, &sink).await.unwrap();
    }
    let plan = candidate.plan_topology_graph().await.unwrap();
    let descriptor = triage_descriptor();
    let mut schemas = vec![Arc::clone(&descriptor.output_schema)];
    schemas.extend(
        descriptor
            .side_outputs("activity")
            .map(|output| output.schema),
    );
    for (stream, schema) in streams.into_iter().zip(schemas) {
        assert_eq!(plan.schemas[stream], schema);
        assert!(plan.connectors.contains_key(&format!("{stream}_sink")));
        assert!(plan.operators.contains_key(stream));
    }
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn cluster_admits_a_process_function_over_kafka_before_broker_io() {
    use crate::process_function::tests::{descriptor, AccountActivity, KAFKA_SOURCE};

    let base = LaminarDB::builder()
        .delivery_guarantee(laminar_connectors::connector::DeliveryGuarantee::AtLeastOnce)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
        .build()
        .await
        .unwrap();
    let candidate = base.isolated_topology_catalog().unwrap();
    assert!(candidate.is_cluster_runtime());
    candidate
        .register_native_process_function(
            "activity",
            "events",
            descriptor(),
            Arc::new(AccountActivity),
        )
        .await
        .unwrap();
    let [binding] = candidate
        .process_function_bootstrap_sql("activity")
        .unwrap()
        .try_into()
        .unwrap();
    bootstrap(&candidate, KAFKA_SOURCE).await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        bootstrap(&candidate, &binding),
    )
    .await
    .expect("admission must precede broker I/O")
    .unwrap();
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

/// A cluster catalog with the sources `events`, `other_events` and `versions`, whose watermarks trail
/// by a second.
async fn catalog_for_process_functions() -> (Arc<LaminarDB>, LaminarDB) {
    use crate::process_function::cluster_recovery_tests::source::{register, SourceProbe, SOURCE};

    let base = LaminarDB::builder()
        .delivery_guarantee(laminar_connectors::connector::DeliveryGuarantee::AtLeastOnce)
        .temporal_join_idle_history_retention(std::time::Duration::from_secs(60))
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
        .register_connector(register(
            Arc::new(SourceProbe::default()),
            Vec::new().into(),
        ))
        .build()
        .await
        .unwrap();
    let mut candidate = base.isolated_topology_catalog().unwrap();
    candidate.topology_planning_ownership_scope = Some(true);
    let source = |name: &str| {
        format!(
            "CREATE SOURCE {name} (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) \
             FROM \"{SOURCE}\""
        )
    };
    for sql in [
        source("events"),
        source("other_events"),
        source("versions").replace("WATERMARK", "PRIMARY KEY (account), WATERMARK"),
    ] {
        bootstrap(&candidate, &sql).await.unwrap();
    }
    (base, candidate)
}

/// Enter the outputs of a registered function in the catalog.
async fn bootstrap_function(candidate: &LaminarDB, output: &str) -> Result<(), DbError> {
    for sql in candidate.process_function_bootstrap_sql(output).unwrap() {
        bootstrap(candidate, &sql).await?;
    }
    Ok(())
}

fn per_minute(input: &str) -> String {
    format!(
        "SELECT account, COUNT(*) AS rows FROM {input} \
         GROUP BY account, TUMBLE(ts, INTERVAL '1' MINUTE) EMIT ON WINDOW CLOSE"
    )
}

#[tokio::test]
async fn cluster_queries_order_by_the_event_time_of_process_output() {
    use crate::process_function::named_output_tests::{triage_descriptor, Triage};

    let (base, candidate) = catalog_for_process_functions().await;
    let handler = Arc::new(Triage);
    candidate
        .register_native_process_function("activity", "events", triage_descriptor(), handler)
        .await
        .unwrap();
    bootstrap_function(&candidate, "activity").await.unwrap();
    let forwarded = "CREATE STREAM forwarded AS SELECT account, ts FROM activity";
    bootstrap(&candidate, forwarded).await.unwrap();
    for input in [
        "other_events",
        "activity",
        "activity_alerts",
        "forwarded",
        "activity_dead_letter",
    ] {
        let is_dead_letter = input == "activity_dead_letter";
        let event_time = candidate.input_event_time(input).await.unwrap();
        let bound = event_time.map(|event_time| event_time.max_out_of_orderness);
        let of_events = Some(std::time::Duration::from_secs(1));
        assert_eq!(bound, (!is_dead_letter).then_some(of_events), "{input}");
        for (kind, query, is_admitted) in [
            ("window", per_minute(input), !is_dead_letter),
            (
                "interval_join",
                format!(
                    "SELECT e.account AS account, e.ts AS ts, i.ts AS other_ts \
                     FROM events e JOIN {input} i ON e.account = i.account \
                     AND i.ts BETWEEN e.ts AND e.ts + INTERVAL '1' MINUTE"
                ),
                !is_dead_letter,
            ),
            (
                "temporal_join",
                format!(
                    "SELECT i.account AS account, i.ts AS ts, v.amount AS amount \
                     FROM {input} i JOIN versions FOR SYSTEM_TIME AS OF i.ts AS v \
                     ON i.account = v.account"
                ),
                input == "other_events",
            ),
        ] {
            let sql = format!("CREATE STREAM {kind}_{input} AS {query}");
            let created = bootstrap(&candidate, &sql).await;
            if is_admitted {
                created.unwrap_or_else(|error| panic!("{kind} over {input}: {error}"));
                continue;
            }
            let error = created.err().map(|error| error.to_string());
            assert!(
                error
                    .as_ref()
                    .is_some_and(|error| error.contains("event-time")),
                "{kind} over {input}: {error:?}"
            );
        }
        let sql = format!(
            "CREATE MATERIALIZED VIEW latest_{input} AS SELECT account, ts FROM {input} \
             WITH (retention = '1 minute')"
        );
        let created = bootstrap(&candidate, &sql).await;
        assert_eq!(created.is_ok(), !is_dead_letter, "{input}: {created:?}");
    }
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

enum TestStream {
    FunctionOver(&'static str),
    Query(String),
}

#[tokio::test]
async fn cluster_functions_read_streams_and_share_a_source() {
    use TestStream::{FunctionOver, Query};

    use crate::process_function::stream_input_tests::register_running_total;

    let (base, candidate) = catalog_for_process_functions().await;
    let columns = "SELECT account, amount, ts FROM";
    for (stream, definition) in [
        ("totals", FunctionOver("events")),
        ("other_totals", FunctionOver("events")),
        ("of_totals", FunctionOver("totals")),
        ("large", Query(format!("{columns} totals WHERE amount > 9"))),
        ("of_large", FunctionOver("large")),
        (
            "all_totals",
            Query(format!("{columns} totals UNION ALL {columns} other_totals")),
        ),
        ("of_all_totals", FunctionOver("all_totals")),
        ("totals_per_minute", Query(per_minute("all_totals"))),
    ] {
        let created = match definition {
            FunctionOver(input) => {
                register_running_total(&candidate, stream, input, 0)
                    .await
                    .unwrap();
                bootstrap_function(&candidate, stream).await
            }
            Query(query) => {
                let sql = format!("CREATE STREAM {stream} AS {query}");
                bootstrap(&candidate, &sql).await.map(|_| ())
            }
        };
        created.unwrap_or_else(|error| panic!("{stream}: {error}"));
    }
    let mixed = format!("CREATE STREAM mixed AS {columns} totals UNION ALL {columns} events");
    let error = bootstrap(&candidate, &mixed).await.unwrap_err().to_string();
    assert!(error.contains("a UNION ALL whose every branch"), "{error}");
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

/// The first function reads a source, which does not count.
#[tokio::test]
async fn a_cluster_function_over_a_stream_counts_as_a_remote_exchange() {
    use crate::process_function::stream_input_tests::register_running_total;

    let (base, candidate) = catalog_for_process_functions().await;
    let chain = ["events", "first", "second", "third", "fourth", "fifth"];
    let mut refused = None;
    for pair in chain.windows(2) {
        register_running_total(&candidate, pair[1], pair[0], 0)
            .await
            .unwrap();
        if let Err(error) = bootstrap_function(&candidate, pair[1]).await {
            refused = Some((pair[1], error.to_string()));
        }
    }
    let (function, error) = refused.unwrap();
    assert_eq!(function, "fifth");
    assert!(error.contains("crosses 4 remote exchanges"), "{error}");
    let counts = "CREATE STREAM counts AS SELECT account, COUNT(*) AS n FROM fourth \
                  GROUP BY account EMIT CHANGES";
    let error = bootstrap(&candidate, counts).await.unwrap_err().to_string();
    assert!(error.contains("crosses 4 remote exchanges"), "{error}");
    let counts = counts.replace("fourth", "third");
    bootstrap(&candidate, &counts).await.unwrap();
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

fn changelog_schema() -> arrow_schema::SchemaRef {
    let mut fields = crate::temporal_test_source::schema().fields().to_vec();
    fields.push(Arc::new(arrow_schema::Field::new(
        laminar_core::changelog::WEIGHT_COLUMN,
        arrow_schema::DataType::Int64,
        false,
    )));
    Arc::new(arrow_schema::Schema::new(fields))
}

/// The guarantee of the harness's pipelines, which every added source must be told.
const HARNESS_DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;

#[derive(Default)]
struct RestoreValidationControl {
    block: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    runtime: parking_lot::Mutex<Option<Arc<runtime_probe::InstallationProbe>>>,
    schema_discoveries: AtomicUsize,
    /// Tables of the `planning-table` sinks, in the order of their creation.
    tables: parking_lot::Mutex<Vec<String>>,
    /// Destinations that a sink can use.
    topics: parking_lot::Mutex<Vec<String>>,
}

#[path = "topology_installation_probe.rs"]
mod runtime_probe;

struct PlanningSource(
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<RestoreValidationControl>,
    Option<runtime_probe::RuntimeSource>,
    arrow_schema::SchemaRef,
);

#[path = "topology_restore.rs"]
mod restore;

#[path = "topology_added_sinks.rs"]
mod added_sinks;
#[path = "topology_withdrawal.rs"]
mod withdrawal;

fn forbidden_effect(effects: &AtomicUsize) -> ConnectorError {
    effects.fetch_add(1, Ordering::SeqCst);
    ConnectorError::ConfigurationError("validation invoked a connector lifecycle effect".into())
}

#[async_trait]
impl SourceConnector for PlanningSource {
    fn supports_initialized_start(&self) -> bool {
        self.3
            .as_ref()
            .is_some_and(|runtime| !runtime.probe.reject_initialized.load(Ordering::Acquire))
    }

    fn set_vnode_assignment(
        &mut self,
        name: &str,
        registry: Arc<VnodeRegistry>,
        _: NodeId,
    ) -> Result<(), ConnectorError> {
        let runtime = self.3.as_mut().ok_or_else(|| forbidden_effect(&self.0))?;
        runtime.name = name.to_owned();
        runtime.assignment = std::num::NonZeroU64::new(registry.assignment_version());
        Ok(())
    }

    fn drive_control_plane(&mut self) {
        if let Some(runtime) = self.3.as_mut() {
            runtime.probe.controls.fetch_add(1, Ordering::AcqRel);
        }
    }

    async fn notify_epoch_committed(
        &mut self,
        epoch: u64,
        _: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.3.as_ref() {
            runtime
                .probe
                .acknowledgements
                .lock()
                .push((runtime.name.clone(), epoch));
        }
        Ok(())
    }
    async fn validate_initial_position(
        &mut self,
        config: &ConnectorConfig,
        delivery: DeliveryGuarantee,
        checkpoint: &SourceCheckpoint,
    ) -> Result<(), ConnectorError> {
        assert_eq!(delivery, HARNESS_DELIVERY);
        if config.get("topic") == Some("new")
            && config.get("start") == Some("latest")
            && checkpoint
                .offsets()
                .get("partition-0-next")
                .and_then(|next| next.parse::<u64>().ok())
                .is_some_and(|next| next >= 91)
            && checkpoint.assignment_version().is_none()
        {
            self.2.entered.notify_one();
            if self.2.block.load(Ordering::Acquire) {
                self.2.release.notified().await;
            }
            Ok(())
        } else {
            Err(forbidden_effect(&self.0))
        }
    }
    async fn resolve_initial_position(
        &mut self,
        config: &ConnectorConfig,
        delivery: DeliveryGuarantee,
    ) -> Result<SourceCheckpoint, ConnectorError> {
        assert_eq!(delivery, HARNESS_DELIVERY);
        if config.get("topic") != Some("new") || config.get("start") != Some("latest") {
            return Err(forbidden_effect(&self.0));
        }
        let next = 91 + self.1.fetch_add(1, Ordering::SeqCst);
        let mut checkpoint = SourceCheckpoint::with_offsets(HashMap::from([(
            "partition-0-next".into(),
            next.to_string(),
        )]));
        checkpoint.set_metadata("connector", "planning-source");
        checkpoint.set_input_channels(vec![vec![1]])?;
        Ok(checkpoint)
    }

    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::clone(&self.4)
    }

    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        let placement = config.get("placement");
        let topology = if matches!(placement, Some("singleton" | "placed")) {
            SourceTopology::Singleton
        } else {
            SourceTopology::Splittable
        };
        let consistency = if config.get("durability") == Some("ephemeral") {
            SourceConsistency::Ephemeral
        } else {
            SourceConsistency::Replayable
        };
        let input = if config.get("input") == Some("changelog") {
            SourceInputMode::FullChangelog
        } else {
            SourceInputMode::AppendOnly
        };
        let contract = SourceContract::new(consistency, topology, input);
        if placement == Some("placed") {
            // Like a broker queue: one node at a time may consume it, and rows carry no positions.
            return Ok(laminar_connectors::testing::with_cluster_singleton_placement(contract));
        }
        Ok(contract.with_row_positions(SourceRowPositionCapability::OrderedDeterministic))
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.3.as_mut() {
            return runtime.start(request).await;
        }
        Err(forbidden_effect(&self.0))
    }
    async fn poll_batch(&mut self, _: usize) -> Result<Option<SourceBatch>, ConnectorError> {
        if let Some(runtime) = self.3.as_mut() {
            return runtime.poll();
        }
        Err(forbidden_effect(&self.0))
    }
    fn checkpoint(&self) -> SourceCheckpoint {
        if let Some(runtime) = self.3.as_ref() {
            return runtime.checkpoint.clone();
        }
        self.0.fetch_add(1, Ordering::SeqCst);
        SourceCheckpoint::new()
    }
    async fn close(&mut self) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.3.as_ref() {
            runtime.probe.source_closes.fetch_add(1, Ordering::AcqRel);
            return Ok(());
        }
        Err(forbidden_effect(&self.0))
    }
    async fn discover_schema(
        &mut self,
        properties: &HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        if properties.get("schema").map(String::as_str) != Some("metadata") {
            return Err(forbidden_effect(&self.0));
        }
        self.2.schema_discoveries.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct PlanningSink(
    Arc<AtomicUsize>,
    Option<runtime_probe::RuntimeSink>,
    Arc<RestoreValidationControl>,
);

impl PlanningSink {
    /// The binding of the sink's table, if it has one that is there.
    fn existing_table(
        &self,
        config: &ConnectorConfig,
    ) -> Option<laminar_connectors::schema::resolution::NativeSchema> {
        let tables = self.2.tables.lock();
        let table = tables
            .iter()
            .find(|name| config.get("table") == Some(name))?;
        Some(laminar_connectors::schema::resolution::NativeSchema {
            format: "planning-table".into(),
            definition: serde_json::json!({}),
            references: Vec::new(),
            identity: [("table".into(), table.clone())].into(),
        })
    }
}

#[async_trait]
impl SinkConnector for PlanningSink {
    fn schema(&self) -> arrow_schema::SchemaRef {
        Arc::new(arrow_schema::Schema::empty())
    }
    fn contract(&self, config: &ConnectorConfig) -> Result<SinkContract, ConnectorError> {
        let topology = match config.get("placement") {
            Some("singleton") => SinkTopology::Singleton,
            Some("key") => SinkTopology::KeyPartitioned,
            _ => SinkTopology::MultiWriter,
        };
        let consistency = if config.get("durability") == Some("ephemeral") {
            SinkConsistency::Ephemeral
        } else {
            SinkConsistency::DurableAtLeastOnce
        };
        let input = if config.get("input") == Some("append") {
            SinkInputMode::AppendOnly
        } else {
            SinkInputMode::FullChangelog
        };
        Ok(SinkContract::new(consistency, topology, input))
    }
    fn destination_key(
        &self,
        config: &ConnectorConfig,
    ) -> Result<Option<Vec<String>>, ConnectorError> {
        Ok(config
            .get("key")
            .map(|key| key.split(',').map(str::to_owned).collect()))
    }
    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        input: arrow_schema::SchemaRef,
    ) -> Result<laminar_connectors::schema::resolution::SchemaBinding, ConnectorError> {
        use laminar_connectors::schema::resolution::{
            logical_binding, SchemaDirection, SchemaOrigin,
        };
        if let Some(column) = config.get("subject.column") {
            input
                .index_of(column)
                .map_err(|error| ConnectorError::SchemaMismatch(error.to_string()))?;
        }
        let mut binding =
            logical_binding(config, SchemaDirection::Sink, SchemaOrigin::Query, &input)?;
        binding.value = self.existing_table(config);
        if let Some(table) = config.get("table") {
            if binding.value.is_none() && config.get("auto.create") != Some("true") {
                return Err(ConnectorError::ConfigurationError(format!(
                    "table '{table}' does not exist"
                )));
            }
        }
        Ok(binding)
    }
    async fn prepare_schema(
        &mut self,
        config: &ConnectorConfig,
        binding: &mut laminar_connectors::schema::resolution::SchemaBinding,
    ) -> Result<(), ConnectorError> {
        if let Some(table) = config.get("table").filter(|_| binding.value.is_none()) {
            if config.get("account") == Some("reader") {
                return Err(ConnectorError::ConfigurationError(format!(
                    "no permission to create table '{table}'"
                )));
            }
            self.2.tables.lock().push(table.into());
            binding.value = self.existing_table(config);
            if self.2.block.load(Ordering::Acquire) {
                self.2.release.notified().await;
            }
        }
        Ok(())
    }
    async fn check_destination(&mut self, config: &ConnectorConfig) -> Result<(), ConnectorError> {
        let bound = config
            .schema_binding()
            .and_then(|bound| bound.value.clone());
        assert_eq!(bound, self.existing_table(config));
        match config.get("destination") {
            None => Ok(()),
            Some("silent-topic") => std::future::pending().await,
            Some(topic) if self.2.topics.lock().iter().any(|name| name == topic) => Ok(()),
            Some(missing) => Err(ConnectorError::ConfigurationError(missing.into())),
        }
    }
    async fn open(&mut self, config: &ConnectorConfig) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.1.as_mut() {
            return runtime.open(config);
        }
        Err(forbidden_effect(&self.0))
    }
    async fn write_batch(&mut self, batch: &RecordBatch) -> Result<WriteResult, ConnectorError> {
        if let Some(runtime) = self.1.as_ref() {
            return runtime.write(batch);
        }
        Err(forbidden_effect(&self.0))
    }
    async fn begin_epoch(&mut self, _: u64) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.1.as_ref() {
            runtime.probe.sink_epochs.fetch_add(1, Ordering::AcqRel);
            return Ok(());
        }
        Err(forbidden_effect(&self.0))
    }
    async fn close(&mut self) -> Result<(), ConnectorError> {
        if let Some(runtime) = self.1.as_ref() {
            runtime.probe.sink_closes.fetch_add(1, Ordering::AcqRel);
            return Ok(());
        }
        Err(forbidden_effect(&self.0))
    }
    fn suggested_write_timeout(&self) -> Duration {
        Duration::from_secs(1)
    }
}

struct Fixture {
    db: Arc<LaminarDB>,
    authority: TestCatalogAuthority,
    effects: Arc<AtomicUsize>,
    resolutions: Arc<AtomicUsize>,
    restore_validation: Arc<RestoreValidationControl>,
    process_lease: Option<laminar_core::cluster::control::ProcessLease>,
}

impl Fixture {
    async fn new() -> Self {
        let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        Self::with_objects(objects).await
    }

    async fn with_objects(objects: Arc<dyn ObjectStore>) -> Self {
        let authority = test_catalog_authority_with_ttl(objects, 60_000).await;
        Self::with_authority(authority).await
    }

    async fn with_authority(authority: TestCatalogAuthority) -> Self {
        Self::with_authority_and_generation(authority, 1).await
    }

    async fn with_authority_and_generation(
        authority: TestCatalogAuthority,
        stream_generation: u64,
    ) -> Self {
        Self::with_bootstrap(authority, stream_generation, Vec::new()).await
    }

    async fn with_bootstrap(
        authority: TestCatalogAuthority,
        stream_generation: u64,
        extra: Vec<String>,
    ) -> Self {
        let mut bootstrap = vec![
            source_ddl("trades", "'topic' = 'old'"),
            "CREATE STREAM totals AS SELECT id, SUM(value) AS total FROM trades GROUP BY id EMIT CHANGES WITH ('retain_history' = '4mb')".into(),
            "CREATE SINK existing_sink FROM totals INTO \"planning-sink\" ('topic' = 'old-output')".into(),
        ];
        if stream_generation != 1 {
            use laminar_core::cluster::control::{
                CatalogManifest, CatalogManifestEntry, CatalogObjectKind,
            };
            let entries = bootstrap
                .iter()
                .cloned()
                .zip([
                    ("trades", CatalogObjectKind::Source, 1),
                    ("totals", CatalogObjectKind::Stream, stream_generation),
                    ("existing_sink", CatalogObjectKind::Sink, 1),
                ])
                .map(
                    |(ddl, (name, kind, catalog_generation))| CatalogManifestEntry {
                        schema_binding: None,
                        canonical_name: name.into(),
                        kind,
                        catalog_generation,
                        ddl,
                    },
                )
                .collect();
            authority
                .manifest_store
                .seal(
                    &CatalogManifest::new(entries).unwrap(),
                    &authority.lease.proof(),
                )
                .await
                .unwrap();
        }
        bootstrap.extend(extra);
        Self::with_exact_bootstrap(authority, HARNESS_DELIVERY, bootstrap).await
    }

    async fn with_exact_bootstrap(
        authority: TestCatalogAuthority,
        delivery: DeliveryGuarantee,
        bootstrap: Vec<String>,
    ) -> Self {
        let fixture = Self::unsealed(authority, delivery).await;
        fixture
            .db
            .execute_cluster_bootstrap_batch(&bootstrap)
            .await
            .unwrap();
        fixture
    }

    /// A node that has not bootstrapped its catalog yet.
    async fn unsealed(authority: TestCatalogAuthority, delivery: DeliveryGuarantee) -> Self {
        let effects = Arc::new(AtomicUsize::new(0));
        let factory_effects = Arc::clone(&effects);
        let resolutions = Arc::new(AtomicUsize::new(0));
        let factory_resolutions = Arc::clone(&resolutions);
        let restore_validation = Arc::new(RestoreValidationControl::default());
        let factory_validation = Arc::clone(&restore_validation);
        let process = authority.controller.recovery_incarnation();
        let receiver = Arc::new(
            laminar_core::shuffle::ShuffleReceiver::bind(
                1,
                "127.0.0.1:0".parse().unwrap(),
                process,
            )
            .await
            .unwrap(),
        );
        let db = LaminarDB::builder()
            .cluster_controller(Arc::clone(&authority.controller))
            .cluster_checkpoint_object_store(Arc::clone(&authority.checkpoint_store))
            .catalog_manifest_store(Arc::clone(&authority.manifest_store))
            .shuffle_sender(Arc::new(laminar_core::shuffle::ShuffleSender::new(
                1, process,
            )))
            .shuffle_receiver(receiver)
            .vnode_registry(Arc::new(VnodeRegistry::single_owner(8, NodeId(1))))
            .delivery_guarantee(delivery)
            .temporal_join_idle_history_retention(Duration::from_secs(60))
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
                interval_ms: None,
                ..Default::default()
            })
            .register_connector(move |registry| {
                let schema = crate::temporal_test_source::schema();
                for (name, schema, schema_capabilities) in [
                    (
                        "planning-source",
                        Arc::clone(&schema),
                        SchemaCapabilities::declared(false),
                    ),
                    (
                        "planning-changelog",
                        changelog_schema(),
                        SchemaCapabilities::declared(false),
                    ),
                    (
                        "planning-accounts",
                        crate::process_function::tests::descriptor().input_schema,
                        SchemaCapabilities::declared(false),
                    ),
                    (
                        "planning-metadata",
                        schema,
                        SchemaCapabilities::metadata(&[], false, SchemaPreparation::None),
                    ),
                ] {
                    let source_effects = Arc::clone(&factory_effects);
                    let source_resolutions = Arc::clone(&factory_resolutions);
                    let source_validation = Arc::clone(&factory_validation);
                    registry.register_source(
                        name,
                        ConnectorInfo {
                            schema_capabilities,
                            name: name.into(),
                            display_name: name.into(),
                            version: "1".into(),
                            is_source: true,
                            is_sink: false,
                            config_keys: vec![],
                        },
                        Arc::new(move |_| {
                            Ok(Box::new(PlanningSource(
                                Arc::clone(&source_effects),
                                Arc::clone(&source_resolutions),
                                Arc::clone(&source_validation),
                                source_validation.runtime.lock().as_ref().map(|probe| {
                                    runtime_probe::RuntimeSource::new(Arc::clone(probe))
                                }),
                                Arc::clone(&schema),
                            )))
                        }),
                    )?;
                }
                for (name, schema_capabilities) in [
                    ("planning-sink", SchemaCapabilities::declared(true)),
                    (
                        "planning-table",
                        SchemaCapabilities::metadata(
                            &[],
                            true,
                            SchemaPreparation::ExplicitTableCreation,
                        ),
                    ),
                ] {
                    let sink_effects = Arc::clone(&factory_effects);
                    let sink_validation = Arc::clone(&factory_validation);
                    registry.register_sink(
                        name,
                        ConnectorInfo {
                            schema_capabilities,
                            name: name.into(),
                            display_name: name.into(),
                            version: "1".into(),
                            is_source: false,
                            is_sink: true,
                            config_keys: vec![],
                        },
                        Arc::new(move |_, _| {
                            Ok(Box::new(PlanningSink(
                                Arc::clone(&sink_effects),
                                sink_validation.runtime.lock().as_ref().map(|probe| {
                                    runtime_probe::RuntimeSink::new(Arc::clone(probe))
                                }),
                                Arc::clone(&sink_validation),
                            )))
                        }),
                    )?;
                }
                Ok(())
            })
            .build()
            .await
            .unwrap();
        Self {
            db,
            authority,
            effects,
            resolutions,
            restore_validation,
            process_lease: None,
        }
    }

    async fn validate(
        &self,
        statements: &[String],
    ) -> Result<crate::ClusterTopologyValidation, DbError> {
        self.db
            .validate_cluster_topology_change(TopologyVersion::BASELINE, statements)
            .await
    }

    fn assert_no_effects(&self) {
        assert_eq!(self.effects.load(Ordering::SeqCst), 0);
        assert!(self.db.owned_source_tasks.lock().is_empty());
        assert!(self.db.owned_sink_handles.lock().is_empty());
        assert!(self.db.owned_connector_task_fences.lock().is_empty());
        assert!(self.db.coordinator.try_lock().unwrap().is_none());
        assert!(self.db.runtime_handle.try_lock().unwrap().is_none());
        assert!(self.db.force_ckpt_tx.lock().is_none());
        assert!(self.db.source_gate.load(Ordering::Acquire));
        assert!(!self.db.topology_cut_hold.load(Ordering::Acquire));
        assert_eq!(DbState::load(&self.db.state), DbState::Created);
    }
}

async fn preparation_fixture() -> (
    Fixture,
    laminar_core::cluster::control::AssignmentSnapshotStore,
) {
    preparation_fixture_with_generation(1).await
}

async fn preparation_fixture_with_generation(
    stream_generation: u64,
) -> (
    Fixture,
    laminar_core::cluster::control::AssignmentSnapshotStore,
) {
    preparation_fixture_with_bootstrap(stream_generation, Vec::new()).await
}

async fn preparation_fixture_with_bootstrap(
    stream_generation: u64,
    extra: Vec<String>,
) -> (
    Fixture,
    laminar_core::cluster::control::AssignmentSnapshotStore,
) {
    let (authority, process, objects) = preparation_authority().await;
    let mut fixture = Fixture::with_bootstrap(authority, stream_generation, extra).await;
    fixture.process_lease = Some(process);
    (
        fixture,
        laminar_core::cluster::control::AssignmentSnapshotStore::new(objects),
    )
}

/// A durable leader whose sealed startup catalog has no objects.
async fn empty_preparation_fixture() -> Fixture {
    let (authority, process, _) = preparation_authority().await;
    let mut fixture = Fixture::with_exact_bootstrap(authority, HARNESS_DELIVERY, Vec::new()).await;
    fixture.process_lease = Some(process);
    fixture
}

async fn preparation_authority() -> (
    TestCatalogAuthority,
    laminar_core::cluster::control::ProcessLease,
    Arc<dyn ObjectStore>,
) {
    use laminar_core::cluster::control::{
        AssignmentSnapshot, AssignmentSnapshotStore, ClusterController, ClusterKv, InMemoryKv,
        LeaseDeadline, ProcessLeaseAuthority, ProcessLeaseOutcome,
    };
    use laminar_core::cluster::discovery::NodeId as ClusterNodeId;
    let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let mut authority = test_catalog_authority_with_ttl(Arc::clone(&objects), 60_000).await;
    let owner = authority.lease.owner.clone();
    let assignments = Arc::new(AssignmentSnapshotStore::new(Arc::clone(&objects)));
    let control: Arc<dyn ClusterKv> = Arc::new(InMemoryKv::new(owner.node));
    let (_, members_rx) = tokio::sync::watch::channel(Vec::new());
    let controller = Arc::new(ClusterController::new_with_recovery_incarnation(
        owner.node,
        Arc::clone(&control),
        control,
        Some(Arc::clone(&assignments)),
        members_rx,
        owner.boot,
    ));
    controller
        .set_process_lease_deadline(Arc::new(LeaseDeadline::live_for(Duration::from_secs(60))))
        .unwrap();
    // Deliberately separate process storage: the controller must supply this configured authority.
    let processes = Arc::new(
        ProcessLeaseAuthority::new(
            Arc::new(object_store::memory::InMemory::new()),
            Duration::from_secs(60),
        )
        .unwrap(),
    );
    let ProcessLeaseOutcome::Acquired(process) = processes
        .store_for(owner.node)
        .try_acquire(owner.boot, 0)
        .await
        .unwrap()
    else {
        panic!("fixture process must acquire its term");
    };
    controller.set_process_lease_authority(processes).unwrap();
    controller
        .publish_leased_recovery_incarnation(&process)
        .await
        .unwrap();
    let (lease_tx, lease_rx) = tokio::sync::watch::channel(Some(authority.lease.clone()));
    controller
        .set_leader_lease_watch(
            lease_rx,
            owner.clone(),
            Arc::new(LeaseDeadline::live_for(Duration::from_secs(60))),
        )
        .unwrap();
    controller.set_leader_lease_store(Arc::clone(&authority.lease_store));
    controller.install_local_leader_proof_provider();
    controller.set_active(true);
    let snapshot = AssignmentSnapshot::empty()
        .next_for_participants(
            AssignmentSnapshot::vnodes_from_vec(&[ClusterNodeId(1); 8]),
            vec![laminar_core::checkpoint::CheckpointParticipant {
                node_id: owner.node.0,
                boot_incarnation: owner.boot,
            }],
        )
        .unwrap();
    assignments.save_if_absent(&snapshot).await.unwrap();
    let fence = snapshot.assignment_fence().unwrap();
    controller.publish_checkpoint_assignment_fence(Some(fence.clone()));
    controller
        .announce_adopted_assignment(&laminar_core::checkpoint::CheckpointAssignmentAdoption {
            participant: fence.participants[0],
            assignment_version: fence.assignment_version,
            partitioning_abi_version: fence.partitioning_abi_version,
            vnode_count: fence.vnode_count,
            assignment_digest: fence.assignment_digest,
            vnode_state_ready: true,
        })
        .await
        .unwrap();
    authority.controller = controller;
    authority.lease_tx = lease_tx;
    (authority, process, objects)
}

async fn admit_preparation_candidate(
    fixture: &Fixture,
    assignments: &laminar_core::cluster::control::AssignmentSnapshotStore,
) -> laminar_core::cluster::control::TopologyAdmissionStatus {
    admit_preparation_entries(
        fixture,
        assignments,
        vec![laminar_core::cluster::control::CatalogManifestEntry {
            schema_binding: None,
            canonical_name: "future".into(),
            kind: laminar_core::cluster::control::CatalogObjectKind::Stream,
            catalog_generation: 1,
            ddl: "CREATE STREAM future AS SELECT * FROM totals".into(),
        }],
    )
    .await
}

async fn admit_preparation_entries(
    fixture: &Fixture,
    assignments: &laminar_core::cluster::control::AssignmentSnapshotStore,
    entries: Vec<laminar_core::cluster::control::CatalogManifestEntry>,
) -> laminar_core::cluster::control::TopologyAdmissionStatus {
    let statements = entries
        .iter()
        .map(|entry| entry.ddl.clone())
        .collect::<Vec<_>>();
    admit_preparation_statements(fixture, assignments, statements).await
}

async fn admit_preparation_statements(
    fixture: &Fixture,
    assignments: &laminar_core::cluster::control::AssignmentSnapshotStore,
    statements: Vec<String>,
) -> laminar_core::cluster::control::TopologyAdmissionStatus {
    let compiled = fixture
        .db
        .compile_cluster_topology_change(TopologyVersion::BASELINE, &statements, None)
        .await
        .unwrap();
    admit_preparation_descriptor(fixture, assignments, compiled.validation, compiled.target).await
}

async fn admit_preparation_descriptor(
    fixture: &Fixture,
    assignments: &laminar_core::cluster::control::AssignmentSnapshotStore,
    descriptor: ClusterTopologyValidation,
    target: laminar_core::cluster::control::CatalogManifest,
) -> laminar_core::cluster::control::TopologyAdmissionStatus {
    use laminar_core::cluster::control::{
        TopologyAdmissionPlan, TOPOLOGY_PREPARATION_PROTOCOL_VERSION,
    };
    let compatibility = fixture
        .authority
        .lease_store
        .stage_topology_compatibility(&descriptor)
        .await
        .unwrap();
    let plan = TopologyAdmissionPlan {
        protocol_version: TOPOLOGY_PREPARATION_PROTOCOL_VERSION,
        operation_id: uuid::Uuid::from_u128(88).try_into().unwrap(),
        expected_parent: descriptor.parent_version,
        parent_manifest: descriptor.parent_manifest.clone(),
        target_manifest: descriptor.target_manifest.clone(),
        assignment: assignments
            .load()
            .await
            .unwrap()
            .unwrap()
            .assignment_fence()
            .unwrap(),
        compatibility: Some(compatibility),
    };
    let admitted = fixture
        .authority
        .lease_store
        .admit_topology_plan(
            &fixture.authority.lease.proof(),
            assignments,
            &plan,
            &target,
        )
        .await
        .unwrap();
    let mut coordinator = crate::checkpoint_coordinator::CheckpointCoordinator::new(
        crate::checkpoint_coordinator::CheckpointConfig::default(),
        test_checkpoint_store(),
    )
    .unwrap();
    coordinator
        .bind_pipeline_identity(descriptor.parent_pipeline)
        .unwrap();
    *fixture.db.coordinator.lock().await = Some(coordinator);
    DbState::Running.store(&fixture.db.state);
    admitted
}

#[tokio::test]
async fn topology_preparation_recompiles_durable_candidate_without_connector_effects() {
    let (fixture, assignments) = preparation_fixture().await;
    let admitted = admit_preparation_candidate(&fixture, &assignments).await;
    let inventory = fixture.db.catalog_manifest_inventory().unwrap();
    let prepared = fixture
        .db
        .prepare_cluster_topology_operation(admitted.operation_id)
        .await
        .unwrap();
    assert_eq!(
        prepared.phase,
        laminar_core::cluster::control::TopologyAdmissionPhase::Preparing
    );
    let preparation = prepared.preparation.as_ref().unwrap();
    assert_eq!(preparation.certificates.len(), 1);
    assert_eq!(
        preparation.complete_sequence,
        Some(prepared.status_sequence)
    );
    assert!(prepared.cut.is_none());
    assert_eq!(
        fixture
            .db
            .prepare_cluster_topology_operation(admitted.operation_id)
            .await
            .unwrap(),
        prepared
    );
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap(), inventory);
    assert_eq!(fixture.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.db.owned_source_tasks.lock().is_empty());
    assert!(fixture.db.owned_sink_handles.lock().is_empty());
    assert!(!fixture.db.topology_cut_hold.load(Ordering::Acquire));
    assert!(fixture.db.source_gate.load(Ordering::Acquire));
    let guard = fixture.db.topology_validation_lock.lock().await;
    assert!(matches!(
        fixture
            .db
            .prepare_cluster_topology_operation(admitted.operation_id)
            .await,
        Err(DbError::Topology(TopologyError::PlanningBusy))
    ));
    drop(guard);
    fixture.db.shutdown.store(true, Ordering::Release);
    assert!(matches!(
        fixture
            .db
            .prepare_cluster_topology_operation(admitted.operation_id)
            .await,
        Err(DbError::Shutdown)
    ));
}

#[tokio::test]
async fn topology_preparation_reuses_the_source_schema_resolved_at_admission() {
    let (fixture, assignments) = preparation_fixture().await;
    let admitted = admit_preparation_statements(
        &fixture,
        &assignments,
        vec![
            "CREATE SOURCE discovered FROM \"planning-metadata\" \
             ('topic' = 'new', 'start' = 'latest', 'schema' = 'metadata')"
                .into(),
            "CREATE STREAM selected AS SELECT id, value FROM discovered WHERE value > 0".into(),
            "CREATE SINK selected_sink FROM selected INTO \"planning-sink\" \
             ('topic' = 'new-output')"
                .into(),
        ],
    )
    .await;
    let discoveries = || {
        fixture
            .restore_validation
            .schema_discoveries
            .load(Ordering::SeqCst)
    };
    assert_eq!(discoveries(), 1);

    let (_, _, target, _) = fixture
        .authority
        .lease_store
        .topology_preparation_input(admitted.operation_id)
        .await
        .unwrap();
    let source = target
        .entries
        .iter()
        .find(|entry| entry.canonical_name == "discovered")
        .unwrap();
    assert_eq!(
        &source.schema_binding.as_ref().unwrap().logical,
        crate::temporal_test_source::schema().as_ref()
    );

    fixture
        .db
        .prepare_cluster_topology_operation(admitted.operation_id)
        .await
        .unwrap();
    assert_eq!(discoveries(), 1);
    assert_eq!(fixture.effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn topology_preparation_rejects_changed_local_config_and_nonrunning_parent() {
    let (fixture, assignments) = preparation_fixture().await;
    let admitted = admit_preparation_candidate(&fixture, &assignments).await;
    DbState::Created.store(&fixture.db.state);
    assert!(matches!(
        fixture
            .db
            .prepare_cluster_topology_operation(admitted.operation_id)
            .await,
        Err(DbError::Topology(TopologyError::Conflict(_)))
    ));
    DbState::Running.store(&fixture.db.state);
    let before = fixture.authority.lease_store.load().await.unwrap();
    let mut changed = fixture.db.connector_manager.lock().sources()["trades"].clone();
    changed
        .connector_options
        .insert("topic".into(), "divergent".into());
    fixture.db.connector_manager.lock().register_source(changed);
    assert!(matches!(
        fixture
            .db
            .prepare_cluster_topology_operation(admitted.operation_id)
            .await,
        Err(DbError::Topology(TopologyError::Conflict(_)))
    ));
    assert_eq!(fixture.authority.lease_store.load().await.unwrap(), before);
    assert_eq!(fixture.effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn topology_root_staging_uses_configured_metadata_and_process_authority_without_actor_effects(
) {
    assert_root_staging(false).await;
}

#[tokio::test]
async fn topology_initialization_db_uses_configured_factory_once_without_actor_effects() {
    assert_root_staging(true).await;
}

async fn assert_root_staging(add_source: bool) {
    use laminar_core::checkpoint::{
        ByteRange, CheckpointAttempt, CheckpointManifest, CheckpointStore,
        CommittedCheckpointIndex, CommittedParticipantRef, ConnectorCheckpoint,
        ObjectStoreCheckpointStore, StateFrame, StateFrameKey,
    };
    use laminar_core::checkpoint_decision::{CheckpointArtifactInventory, CheckpointVerdict};
    use std::collections::BTreeMap;
    // New-source replay must preserve a durable parent incarnation greater than 1.
    let (fixture, assignments) =
        preparation_fixture_with_generation(if add_source { 7 } else { 1 }).await;
    let admitted = if add_source {
        let entries = independent_pipeline()
            .into_iter()
            .zip([
                (
                    "added_source",
                    laminar_core::cluster::control::CatalogObjectKind::Source,
                ),
                (
                    "added_stream",
                    laminar_core::cluster::control::CatalogObjectKind::Stream,
                ),
                (
                    "added_sink",
                    laminar_core::cluster::control::CatalogObjectKind::Sink,
                ),
            ])
            .map(
                |(ddl, (name, kind))| laminar_core::cluster::control::CatalogManifestEntry {
                    schema_binding: None,
                    canonical_name: name.into(),
                    kind,
                    catalog_generation: 1,
                    ddl,
                },
            )
            .collect();
        admit_preparation_entries(&fixture, &assignments, entries).await
    } else {
        admit_preparation_candidate(&fixture, &assignments).await
    };
    fixture
        .db
        .prepare_cluster_topology_operation(admitted.operation_id)
        .await
        .unwrap();
    let (_, plan, _, descriptor) = fixture
        .authority
        .lease_store
        .topology_preparation_input(admitted.operation_id)
        .await
        .unwrap();
    assert!(fixture
        .db
        .stage_cluster_topology_migration_root(admitted.operation_id)
        .await
        .is_err());
    let inventory = CheckpointArtifactInventory {
        deployment_id: descriptor.deployment_id.clone(),
        pipeline_identity: descriptor.parent_pipeline.clone(),
        attempt: CheckpointAttempt::canonical(1),
        assignment_fence: Some(plan.assignment.clone()),
        sink_artifact_intent_protocol: true,
    };
    fixture
        .authority
        .controller
        .begin_topology_checkpoint_cut(
            &fixture.authority.lease.proof(),
            admitted.operation_id,
            &admitted.plan,
            inventory,
        )
        .await
        .unwrap();
    // These are checksummed cut metadata fixtures. Staging must inspect their slots/references
    // without decoding, duplicating or restoring the placeholder state payload.
    let store = ObjectStoreCheckpointStore::new(fixture.authority.checkpoint_store.clone(), "")
        .with_key_group_count(fixture.db.checkpoint_key_groups());
    let mut manifest = CheckpointManifest::new_with_key_group_count(1, 1, store.key_group_count());
    manifest.bind_participant(plan.assignment.participants[0].node_id);
    manifest.assignment_fence = Some(plan.assignment.clone());
    manifest.deployment_id.clone_from(&descriptor.deployment_id);
    manifest
        .pipeline_identity
        .clone_from(&descriptor.parent_pipeline);
    manifest.reassignment_portable = true;
    manifest.source_names = vec!["trades".into()];
    manifest
        .source_offsets
        .insert("trades".into(), ConnectorCheckpoint::new());
    manifest.sink_names = vec!["existing_sink".into()];
    let data = bytes::Bytes::from_static(b"12345678");
    manifest.node_data.object_length = 8;
    manifest.node_data.sha256 = laminar_core::checkpoint::checkpoint_sha256(&data);
    manifest.state_frames = (0..8)
        .map(|vnode| StateFrame {
            key: StateFrameKey::Vnode {
                operator_id: "graph:totals".into(),
                vnode,
            },
            chunk: manifest.node_data.chunk,
            range: ByteRange {
                offset: u64::from(vnode),
                length: 1,
            },
            sha256: laminar_core::checkpoint::checkpoint_sha256(
                &data[usize::from(vnode)..=usize::from(vnode)],
            ),
        })
        .collect();
    let bytes = store.save_checkpoint(&manifest, &[data]).await.unwrap();
    let index = CommittedCheckpointIndex {
        version: laminar_core::checkpoint::COMMITTED_CHECKPOINT_INDEX_VERSION,
        deployment_id: descriptor.deployment_id,
        pipeline_identity: descriptor.parent_pipeline,
        epoch: 1,
        checkpoint_id: 1,
        scope: laminar_core::checkpoint::CheckpointScope::Cluster,
        vnode_count: 8,
        assignment_fence: Some(plan.assignment.clone()),
        reassignment_portable: true,
        predecessor: None,
        participants: vec![CommittedParticipantRef::from_manifest(&manifest, &bytes).unwrap()],
        source_names: manifest.source_names.clone(),
        source_offsets: BTreeMap::from([("trades".into(), ConnectorCheckpoint::new())]),
        channel_progress: Vec::new(),
        source_watermarks: BTreeMap::new(),
        checkpoint_watermark: None,
        view_frontiers: Default::default(),
    };
    let reference = CheckpointDecisionStore::new(fixture.authority.checkpoint_store.clone())
        .create_committed_checkpoint(&index)
        .await
        .unwrap();
    fixture
        .authority
        .lease_store
        .record_cluster_outcome(
            &fixture.authority.lease.proof(),
            1,
            1,
            plan.assignment.clone(),
            CheckpointVerdict::Commit,
            Some(reference),
        )
        .await
        .unwrap();
    fixture
        .authority
        .controller
        .complete_topology_checkpoint_cut(
            &fixture.authority.lease.proof(),
            CheckpointAttempt::canonical(1),
        )
        .await
        .unwrap();
    fixture.db.topology_cut_hold.store(true, Ordering::Release);
    let inventory = fixture.db.catalog_manifest_inventory().unwrap();
    let staged = fixture
        .db
        .stage_cluster_topology_migration_root(admitted.operation_id)
        .await
        .unwrap();
    assert!(staged.migration_root.is_some());
    let root = fixture
        .authority
        .lease_store
        .topology_migration_root(admitted.operation_id)
        .await
        .unwrap()
        .unwrap();
    if add_source {
        assert_eq!(
            root.preserved_objects
                .iter()
                .find(|object| object.name == "totals")
                .unwrap()
                .catalog_generation,
            7,
        );
        assert_eq!(root.format_version, 2);
        assert_eq!(root.source_initializations.len(), 1);
        let source = &root.source_initializations[0];
        assert_eq!(source.name, "added_source");
        assert_eq!(source.checkpoint.offsets["partition-0-next"], "91");
        assert_eq!(source.checkpoint.input_channels, Some(vec![vec![1]]));
        assert_eq!(source.checkpoint.source_assignment_version, None);
    } else {
        assert!(root.source_initializations.is_empty());
    }
    assert_eq!(
        fixture
            .db
            .stage_cluster_topology_migration_root(admitted.operation_id)
            .await
            .unwrap(),
        staged
    );
    assert!(fixture.db.topology_cut_hold.load(Ordering::Acquire));
    assert!(fixture.db.source_gate.load(Ordering::Acquire));
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap(), inventory);
    assert_eq!(fixture.effects.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.resolutions.load(Ordering::SeqCst),
        usize::from(add_source)
    );
    assert!(fixture.db.owned_source_tasks.lock().is_empty());
    assert!(fixture.db.owned_sink_handles.lock().is_empty());
    fixture.db.shutdown.store(true, Ordering::Release);
    assert!(matches!(
        fixture
            .db
            .stage_cluster_topology_migration_root(admitted.operation_id)
            .await,
        Err(DbError::Shutdown)
    ));
}

fn source_ddl(name: &str, options: &str) -> String {
    format!("CREATE SOURCE {name} (id BIGINT NOT NULL, ts TIMESTAMP NOT NULL, value BIGINT NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) FROM \"planning-source\" ({options})")
}

fn independent_pipeline() -> Vec<String> {
    vec![
        source_ddl("added_source", "'topic' = 'new', 'start' = 'latest'").replacen(
            "id BIGINT NOT NULL",
            "id BIGINT PRIMARY KEY",
            1,
        ),
        "CREATE STREAM added_stream AS SELECT id, value FROM added_source WHERE value > 0".into(),
        "CREATE SINK added_sink FROM added_stream INTO \"planning-sink\" ('topic' = 'new-output')"
            .into(),
    ]
}

fn stateful_additions() -> Vec<laminar_core::cluster::control::CatalogManifestEntry> {
    [
        ("new_total", "CREATE STREAM new_total AS SELECT id, SUM(value) AS total FROM trades GROUP BY id EMIT CHANGES WITH ('retain_history' = '4mb')"),
        ("new_global", "CREATE STREAM new_global AS SELECT SUM(value) AS total FROM trades"),
        ("new_tumble", "CREATE STREAM new_tumble AS SELECT id, TUMBLE(ts, INTERVAL '1' SECOND) AS bucket, SUM(value) AS total FROM trades GROUP BY id, TUMBLE(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE"),
        ("new_hop", "CREATE STREAM new_hop AS SELECT id, HOP(ts, INTERVAL '1' SECOND, INTERVAL '2' SECOND) AS bucket, SUM(value) AS total FROM trades GROUP BY id, HOP(ts, INTERVAL '1' SECOND, INTERVAL '2' SECOND) EMIT ON WINDOW CLOSE"),
        ("new_session", "CREATE STREAM new_session AS SELECT id, SESSION(ts, INTERVAL '1' SECOND) AS bucket, SUM(value) AS total FROM trades GROUP BY id, SESSION(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE"),
        ("new_join", "CREATE STREAM new_join AS SELECT l.id AS id, l.value AS left_value, r.value AS right_value FROM trades l JOIN added_source r ON l.id = r.id AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '1' SECOND"),
        ("new_temporal", "CREATE STREAM new_temporal AS SELECT l.id AS id, r.value AS right_value FROM trades l LEFT JOIN added_source FOR SYSTEM_TIME AS OF l.ts AS r ON l.id = r.id"),
    ].into_iter().map(|(name, ddl)| laminar_core::cluster::control::CatalogManifestEntry {
        schema_binding: None,
        canonical_name: name.into(), kind: laminar_core::cluster::control::CatalogObjectKind::Stream,
        catalog_generation: 1, ddl: ddl.into(),
    }).collect()
}

#[tokio::test]
async fn topology_validation_certifies_new_managed_state_at_a_future_only_cut_without_effects() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.extend(stateful_additions().into_iter().map(|entry| entry.ddl));
    let report = fixture.validate(&statements).await.unwrap();
    for (name, codec) in [
        ("new_total", "sql_aggregate_v1"),
        ("new_global", "sql_aggregate_v1"),
        ("new_tumble", "core_window_v1"),
        ("new_hop", "core_window_v1"),
        ("new_session", "core_window_v1"),
        ("new_join", "bounded_interval_join_v3"),
        ("new_temporal", "temporal_join_v1"),
    ] {
        let object = report
            .objects
            .iter()
            .find(|object| object.name == name)
            .unwrap();
        assert_eq!(
            object.transition,
            ClusterTopologyObjectTransition::AddFutureOnly
        );
        assert_eq!(
            object.initialization,
            TopologyInitialization::EmptyManagedStateAtCut
        );
        assert_eq!(object.managed_state_contract.as_deref(), Some(codec));
    }
    assert_eq!(report, fixture.validate(&statements).await.unwrap());
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap().len(), 3);
    fixture.assert_no_effects();
}

/// Embedded and single-node checkpoint any aggregate an unclassified query plans; cluster
/// execution still refuses unclassified queries.
#[tokio::test]
async fn topology_validation_rejects_an_unclassified_aggregate() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.push("CREATE STREAM ids AS SELECT DISTINCT id FROM trades".into());
    let error = fixture.validate(&statements).await.unwrap_err().to_string();
    assert!(
        error.contains("[LDB-6066]") && error.contains("'ids'"),
        "{error}"
    );
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_refuses_a_nested_join_between_streams_of_the_same_batch() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.extend([
        "CREATE STREAM large AS SELECT id, value FROM added_source WHERE value > 100".into(),
        "CREATE STREAM matched AS SELECT id FROM \
         (SELECT a.id AS id FROM added_stream a JOIN large b ON a.id = b.id) AS pairs"
            .into(),
    ]);
    let error = fixture.validate(&statements).await.unwrap_err().to_string();
    assert!(
        error.contains("'added_stream' and 'large' are joined inside a subquery"),
        "{error}"
    );
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_rejects_an_aggregate_over_a_cte() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.push(
        "CREATE STREAM ids AS WITH t AS (SELECT id FROM trades) \
         SELECT id, COUNT(*) AS n FROM t GROUP BY id"
            .into(),
    );
    let error = fixture.validate(&statements).await.unwrap_err().to_string();
    assert!(
        error.contains("[LDB-4007]") && error.contains("'ids'"),
        "{error}"
    );
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_certifies_event_time_consumers_of_unnest_streams() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.extend([
        "CREATE STREAM exploded AS SELECT id, ts, unnest(make_array(value, value * 10)) AS part FROM trades".into(),
        "CREATE STREAM exploded_nested AS SELECT id, at AS ts, part FROM (SELECT id, ts AS at, unnest(make_array(value)) AS part FROM trades) AS legs".into(),
        "CREATE STREAM part_windows AS SELECT id, TUMBLE(ts, INTERVAL '1' SECOND) AS bucket, SUM(part) AS total FROM exploded GROUP BY id, TUMBLE(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE".into(),
        "CREATE STREAM part_join AS SELECT l.id AS id, l.part AS part, r.value AS right_value FROM exploded l JOIN added_source r ON l.id = r.id AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '1' SECOND".into(),
        "CREATE STREAM all_parts AS SELECT id, ts, part FROM exploded UNION ALL SELECT id, ts, part FROM exploded_nested".into(),
    ]);
    let report = fixture.validate(&statements).await.unwrap();
    for (name, codec) in [
        ("exploded", None),
        ("exploded_nested", None),
        ("all_parts", None),
        ("part_windows", Some("core_window_v1")),
        ("part_join", Some("bounded_interval_join_v3")),
    ] {
        let object = report
            .objects
            .iter()
            .find(|object| object.name == name)
            .unwrap();
        assert_eq!(object.managed_state_contract.as_deref(), codec, "{name}");
    }

    let mut aggregate_in_select = independent_pipeline();
    aggregate_in_select.push(
        "CREATE STREAM part_counts AS SELECT unnest(make_array(value, value * 10)) AS part, \
         COUNT(*) AS total FROM trades GROUP BY 1 EMIT CHANGES"
            .into(),
    );
    let refused = fixture
        .validate(&aggregate_in_select)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("an aggregate cannot UNNEST in its own SELECT"),
        "{refused}"
    );
    fixture.assert_no_effects();
}

async fn object_paths(objects: &dyn ObjectStore) -> Vec<String> {
    let mut paths: Vec<_> = objects
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .map(|meta| meta.location.to_string())
        .collect();
    paths.sort_unstable();
    paths
}

#[tokio::test]
async fn topology_validation_additive_plan_is_deterministic_preserves_state_and_has_no_effects() {
    let fixture = Fixture::new().await;
    let before_paths = object_paths(fixture.authority.checkpoint_store.as_ref()).await;
    let before_authority = fixture.authority.lease_store.load().await.unwrap();
    let before_inventory = fixture.db.catalog_manifest_inventory().unwrap();
    let first = fixture.validate(&independent_pipeline()).await.unwrap();
    let second = fixture.validate(&independent_pipeline()).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.scope, TopologyValidationScope::LocalCandidatePlan);
    assert_eq!(first.parent_version.get(), 1);
    assert_eq!(first.target_version.get(), 2);
    assert_ne!(first.parent_pipeline, first.target_pipeline);
    assert_eq!(first.objects.len(), 6);
    assert_eq!(first.required_before_activation.len(), 6);
    assert!(first.requires_processing_pause);
    let preserved = first
        .objects
        .iter()
        .find(|object| object.name == "totals")
        .unwrap();
    assert_eq!(
        preserved.transition,
        ClusterTopologyObjectTransition::Preserve
    );
    assert_eq!(
        preserved.managed_state_contract.as_deref(),
        Some("sql_aggregate_v1")
    );
    assert_eq!(
        preserved.initialization,
        TopologyInitialization::PreserveExactCut
    );
    assert_eq!(preserved.dependencies, ["trades"]);
    let source = first
        .objects
        .iter()
        .find(|object| object.name == "added_source")
        .unwrap();
    assert_eq!(
        source.initialization,
        TopologyInitialization::ResolveSourcePositionsOnce
    );
    let stream = first
        .objects
        .iter()
        .find(|object| object.name == "added_stream")
        .unwrap();
    assert_eq!(
        stream.initialization,
        TopologyInitialization::FutureOnlyAtCut
    );
    assert_eq!(stream.managed_state_contract, None);
    assert_eq!(
        before_inventory,
        fixture.db.catalog_manifest_inventory().unwrap()
    );
    assert_eq!(
        before_paths,
        object_paths(fixture.authority.checkpoint_store.as_ref()).await
    );
    assert_eq!(
        before_authority,
        fixture.authority.lease_store.load().await.unwrap()
    );
    fixture.assert_no_effects();
    let error = fixture
        .db
        .execute(&independent_pipeline()[0])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("LDB-6043"), "{error}");
}

#[tokio::test]
async fn topology_validation_downstream_plan_binds_preserved_incarnation_and_dependency_closure() {
    let fixture = Fixture::new().await;
    // Simulate a durable preexisting stream incarnation through the same replay mechanism.
    // Seal is immutable, so use a second namespace whose original manifest carries generation 7.
    let old = fixture
        .authority
        .manifest_store
        .load()
        .await
        .unwrap()
        .unwrap();
    let mut entries = old.entries.clone();
    entries
        .iter_mut()
        .find(|entry| entry.canonical_name == "totals")
        .unwrap()
        .catalog_generation = 7;
    let authority =
        test_catalog_authority_with_ttl(Arc::new(object_store::memory::InMemory::new()), 60_000)
            .await;
    let manifest = laminar_core::cluster::control::CatalogManifest::new(entries).unwrap();
    authority
        .manifest_store
        .seal(&manifest, &authority.lease.proof())
        .await
        .unwrap();
    *fixture.db.catalog_manifest_store.lock() = Some(Arc::clone(&authority.manifest_store));
    fixture
        .db
        .reconcile_catalog_manifest_inventory(&manifest)
        .unwrap();
    let a = fixture
        .validate(&["CREATE STREAM later AS SELECT id, total FROM totals WHERE total > 10".into()])
        .await
        .unwrap();
    let b = fixture
        .validate(&[
            "CREATE STREAM earlier AS SELECT id, total FROM totals WHERE total > 20".into(),
        ])
        .await
        .unwrap();
    let total_a = a
        .objects
        .iter()
        .find(|object| object.name == "totals")
        .unwrap();
    assert_eq!(total_a.catalog_generation, 7);
    assert_eq!(
        Some(total_a),
        b.objects.iter().find(|object| object.name == "totals")
    );
    let later = a
        .objects
        .iter()
        .find(|object| object.name == "later")
        .unwrap();
    assert_eq!(later.dependencies, ["totals"]);
    assert_ne!(a.target_pipeline, b.target_pipeline);
    assert_ne!(a.compatibility_sha256, b.compatibility_sha256);
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_rejects_conflicting_parent_and_changed_resolved_definition() {
    let fixture = Fixture::new().await;
    let error = fixture
        .db
        .validate_cluster_topology_change(TopologyVersion::new(2).unwrap(), &independent_pipeline())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        DbError::Topology(TopologyError::Conflict(_))
    ));
    let mut changed = fixture.db.connector_manager.lock().sources()["trades"].clone();
    changed
        .connector_options
        .insert("topic".into(), "uncommitted-change".into());
    fixture.db.connector_manager.lock().register_source(changed);
    let error = fixture.validate(&independent_pipeline()).await.unwrap_err();
    assert!(matches!(
        error,
        DbError::Topology(TopologyError::Conflict(_))
    ));
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_rejects_implicit_reset_unsafe_removal_and_unsupported_state_before_live_mutation(
) {
    let fixture = Fixture::new().await;
    let original = fixture.db.catalog_manifest_inventory().unwrap();
    for sql in [
        "CREATE OR REPLACE STREAM totals AS SELECT id, COUNT(*) AS total FROM trades GROUP BY id",
        "CREATE STREAM IF NOT EXISTS totals AS SELECT * FROM trades",
        "DROP STREAM totals",
        "CREATE STREAM new_state AS SELECT id, ROW_NUMBER() OVER (ORDER BY ts) AS n FROM trades",
        "CREATE STREAM unseeded_retractions AS SELECT id, SUM(total) AS total FROM totals GROUP BY id",
        "CREATE OR REPLACE MATERIALIZED VIEW new_mv AS SELECT * FROM trades",
        "DROP MATERIALIZED VIEW absent_view",
        "DROP MATERIALIZED VIEW totals",
        "CREATE SOURCE plain_ingress (id BIGINT)",
        "CREATE STREAM bad_schema AS SELECT missing_column FROM trades",
        "CREATE STREAM bad_dependency AS SELECT * FROM not_created",
        "CREATE SOURCE a (id INT); CREATE SOURCE b (id INT)",
    ] {
        let error = fixture.validate(&[sql.into()]).await.unwrap_err();
        assert!(!error.to_string().is_empty(), "{sql}");
        assert_eq!(original, fixture.db.catalog_manifest_inventory().unwrap());
        fixture.assert_no_effects();
    }
}

#[tokio::test]
async fn topology_explicit_reset_maps_both_incarnations_and_preserves_the_live_parent() {
    let (fixture, _) = preparation_fixture_with_generation(7).await;
    DbState::Created.store(&fixture.db.state);
    let parent = fixture.db.catalog_manifest_inventory().unwrap();
    let before = fixture.authority.lease_store.load().await.unwrap();
    for query in [
        "SELECT id, SUM(value) AS total FROM trades GROUP BY id EMIT CHANGES WITH ('retain_history' = '4mb')",
        "SELECT value, SUM(id) AS total FROM trades GROUP BY value EMIT CHANGES WITH ('retain_history' = '4mb')",
        "SELECT id, SUM(value) AS total FROM trades GROUP BY id, TUMBLE(ts, INTERVAL '2' SECOND) EMIT FINAL",
    ] {
        let statements = vec!["DROP SINK existing_sink".into(), "DROP STREAM totals".into(),
            format!("CREATE STREAM totals AS {query}"),
            "CREATE SINK existing_sink FROM totals INTO \"planning-sink\" ('topic' = 'changed-output')".into()];
        let planned = fixture.db.plan_cluster_topology_change(TopologyVersion::BASELINE, &statements).await.unwrap();
        let (report, target) = (planned.validation, planned.target);
        assert_eq!(report.statements, statements);
        assert_eq!(target.entries[1].catalog_generation, 8);
        assert_eq!(target.entries[2].catalog_generation, 2);
        let mappings = report.objects.iter().filter(|object| object.name == "totals").collect::<Vec<_>>();
        assert_eq!(mappings.len(), 2);
        assert_eq!((mappings[0].catalog_generation, mappings[0].transition), (7, ClusterTopologyObjectTransition::Remove));
        assert_eq!((mappings[1].catalog_generation, mappings[1].transition), (8, ClusterTopologyObjectTransition::AddFutureOnly));
        assert_eq!(mappings[1].initialization, TopologyInitialization::EmptyManagedStateAtCut);
        assert_ne!(report.parent_pipeline, report.target_pipeline);
        report.validate_catalogs(&laminar_core::cluster::control::CatalogManifest::new(parent.clone()).unwrap(), &target).unwrap();
        let mut omitted = report.clone();
        omitted.objects.retain(|object| !(object.name == "totals" && object.transition == ClusterTopologyObjectTransition::Remove));
        omitted.compatibility_sha256 = omitted.descriptor_digest().unwrap();
        assert!(omitted.validate_catalogs(&laminar_core::cluster::control::CatalogManifest::new(parent.clone()).unwrap(), &target).is_err());
    }
    let statements = vec![
        "DROP SINK existing_sink".into(),
        "DROP STREAM totals".into(),
        "DROP SOURCE trades".into(),
        source_ddl("trades", "'topic' = 'new', 'start' = 'latest'").replace(
            "value BIGINT NOT NULL",
            "value BIGINT NOT NULL, extra BIGINT",
        ),
        parent[1].ddl.clone(),
        parent[2].ddl.clone(),
    ];
    let report = fixture.validate(&statements).await.unwrap();
    assert_eq!(
        report
            .objects
            .iter()
            .filter(|object| object.transition == ClusterTopologyObjectTransition::Remove)
            .count(),
        3
    );
    let source = report
        .objects
        .iter()
        .find(|object| {
            object.name == "trades"
                && object.transition == ClusterTopologyObjectTransition::AddFutureOnly
        })
        .unwrap();
    assert_eq!(source.catalog_generation, 2);
    assert_eq!(
        source.initialization,
        TopologyInitialization::ResolveSourcePositionsOnce
    );
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap(), parent);
    assert_eq!(fixture.authority.lease_store.load().await.unwrap(), before);
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_reuses_cluster_source_sink_and_changelog_admission() {
    let fixture = Fixture::new().await;
    for sql in [
        source_ddl("ephemeral", "'durability' = 'ephemeral'"),
        source_ddl("singleton", "'placement' = 'singleton'"),
        "CREATE SINK weak FROM totals INTO \"planning-sink\" ('durability' = 'ephemeral')".into(),
        "CREATE SINK singleton_sink FROM totals INTO \"planning-sink\" ('placement' = 'singleton')".into(),
        "CREATE SINK retracting_to_append FROM totals INTO \"planning-sink\" ('input' = 'append')".into(),
        "CREATE SINK bad_filter FROM totals INTO \"planning-sink\" ('topic' = 'out') WHERE missing_column = 1".into(),
        "CREATE SINK volatile_filter FROM totals INTO \"planning-sink\" ('topic' = 'out') WHERE random() > 0.5".into(),
        "CREATE SINK engine_column_filter FROM totals INTO \"planning-sink\" ('topic' = 'out') WHERE __weight > 0".into(),
    ] {
        let result = fixture.validate(std::slice::from_ref(&sql)).await;
        assert!(result.is_err(), "unsafe candidate was accepted: {sql}");
        fixture.assert_no_effects();
    }
}

/// A sink that applies rows by key runs on every node only when each of its keys is produced on
/// one node at a time.
#[tokio::test]
async fn topology_validation_admits_a_keyed_sink_only_on_input_placed_by_its_key() {
    let fixture = Fixture::new().await;
    for admitted in [
        // `totals` is placed by `id`.
        vec!["CREATE SINK by_id FROM totals INTO \"planning-sink\" ('placement' = 'key', 'key' = 'id')".to_owned()],
        vec!["CREATE SINK by_id_total FROM totals INTO \"planning-sink\" ('placement' = 'key', 'key' = 'total,id')".to_owned()],
        vec![
            "CREATE STREAM grand_total AS SELECT SUM(value) AS total FROM trades".to_owned(),
            "CREATE SINK by_total FROM grand_total INTO \"planning-sink\" ('placement' = 'key', 'key' = 'total')".to_owned(),
        ],
        // One node at a time reads a placed source, and a projection keeps its rows there.
        vec![
            source_ddl("queue", "'placement' = 'placed', 'topic' = 'new', 'start' = 'latest'"),
            "CREATE STREAM queue_rows AS SELECT id, value FROM queue WHERE value > 0".to_owned(),
            "CREATE SINK by_id FROM queue_rows INTO \"planning-sink\" ('placement' = 'key', 'key' = 'id')".to_owned(),
        ],
    ] {
        fixture.validate(&admitted).await.unwrap_or_else(|error| {
            panic!("a keyed sink on input placed by its key was refused: {admitted:?}: {error}")
        });
    }
    for rejected in [
        vec!["CREATE SINK by_total FROM totals INTO \"planning-sink\" ('placement' = 'key', 'key' = 'total')".to_owned()],
        vec![
            "CREATE STREAM per_value AS SELECT id, value, COUNT(*) AS n FROM trades GROUP BY id, value EMIT CHANGES".to_owned(),
            "CREATE SINK by_id FROM per_value INTO \"planning-sink\" ('placement' = 'key', 'key' = 'id')".to_owned(),
        ],
        vec![
            "CREATE STREAM raw AS SELECT id, value FROM trades".to_owned(),
            "CREATE SINK by_id FROM raw INTO \"planning-sink\" ('placement' = 'key', 'key' = 'id')".to_owned(),
        ],
    ] {
        let error = fixture.validate(&rejected).await.expect_err("a keyed sink with several writers per key was admitted");
        assert!(
            error.to_string().contains("can come from several cluster nodes"),
            "{rejected:?}: {error}"
        );
        fixture.assert_no_effects();
    }
}

#[tokio::test]
async fn topology_stateful_rejects_changelog_input_that_could_retract_the_unavailable_prefix() {
    let fixture = Fixture::new().await;
    let statements = vec![
        source_ddl("weighted", "'input' = 'changelog'")
            .replace("\"planning-source\"", "\"planning-changelog\"")
            .replace(
                "value BIGINT NOT NULL, WATERMARK",
                "value BIGINT NOT NULL, __weight BIGINT NOT NULL, WATERMARK",
            ),
        "CREATE STREAM unseeded_join AS SELECT l.id AS id, l.value AS left_value, r.value AS right_value FROM trades l JOIN weighted r ON l.id = r.id AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '1' SECOND".into(),
    ];
    let error = fixture.validate(&statements).await.unwrap_err();
    assert!(
        error.to_string().contains("without a cut baseline"),
        "{error}"
    );
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap().len(), 3);
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_is_read_only_even_when_all_authority_writes_fail() {
    use laminar_core::cluster::testing::{FaultyObjectStore, ObjectStoreFault};
    let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let faulty = Arc::new(FaultyObjectStore::new(inner));
    let fixture = Fixture::with_objects(faulty.clone()).await;
    let before = object_paths(fixture.authority.checkpoint_store.as_ref()).await;
    faulty.set_fault(ObjectStoreFault::FailWrites);
    fixture.validate(&independent_pipeline()).await.unwrap();
    assert_eq!(
        before,
        object_paths(fixture.authority.checkpoint_store.as_ref()).await
    );
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_does_not_invent_missing_live_shuffle_scope() {
    let fixture = Fixture::new().await;
    let original = fixture.db.catalog_manifest_inventory().unwrap();
    let receiver = fixture.db.shuffle_receiver.lock().take().unwrap();
    let result = fixture.validate(&independent_pipeline()).await;
    assert!(
        matches!(result, Err(DbError::InvalidOperation(ref reason)) if reason.contains("no complete distributed shuffle"))
    );
    assert_eq!(fixture.db.catalog_manifest_inventory().unwrap(), original);
    fixture.assert_no_effects();
    *fixture.db.shuffle_receiver.lock() = Some(receiver);
    fixture.validate(&independent_pipeline()).await.unwrap();
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_cancellation_and_concurrency_do_not_leak_candidate_ownership() {
    let fixture = Fixture::new().await;
    let catalog_lock = fixture.db.topology_ddl_lock.write().await;
    let db = Arc::clone(&fixture.db);
    let task = tokio::spawn(async move {
        db.validate_cluster_topology_change(TopologyVersion::BASELINE, &independent_pipeline())
            .await
    });
    tokio::task::yield_now().await;
    assert!(matches!(
        fixture.validate(&independent_pipeline()).await,
        Err(DbError::Topology(TopologyError::PlanningBusy))
    ));
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(catalog_lock);
    fixture.validate(&independent_pipeline()).await.unwrap();
    fixture.assert_no_effects();
}

#[tokio::test(start_paused = true)]
async fn topology_validation_deadline_includes_waiting_for_catalog_snapshot() {
    let fixture = Fixture::new().await;
    let catalog_lock = fixture.db.topology_ddl_lock.write().await;
    let db = Arc::clone(&fixture.db);
    let task = tokio::spawn(async move {
        db.validate_cluster_topology_change(TopologyVersion::BASELINE, &independent_pipeline())
            .await
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(matches!(
        task.await.unwrap(),
        Err(DbError::Topology(TopologyError::PlanningTimedOut))
    ));
    drop(catalog_lock);
    fixture.validate(&independent_pipeline()).await.unwrap();
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_rejects_request_bounds_comments_and_schema_discovery() {
    let fixture = Fixture::new().await;
    for statements in [
        vec![], vec!["CREATE SOURCE large (id INT)".repeat(16_384)],
        vec!["CREATE SOURCE each (id INT)".into(); 65],
        vec!["CREATE SOURCE discover FROM \"planning-source\" ('topic' = 'new')".into()],
        vec!["CREATE STREAM commented AS SELECT * FROM trades -- persisted comment".into()],
        vec!["CREATE SINK secret_sink FROM totals INTO \"planning-sink\" ('password' = 'inline-secret')".into()],
    ] {
        assert!(fixture.validate(&statements).await.is_err());
        fixture.assert_no_effects();
    }
}

#[tokio::test]
async fn topology_validation_missing_parent_blob_fails_closed() {
    let fixture = Fixture::new().await;
    let reference = fixture
        .authority
        .manifest_store
        .load()
        .await
        .unwrap()
        .unwrap()
        .reference()
        .unwrap();
    fixture
        .authority
        .checkpoint_store
        .delete(&object_store::path::Path::from(format!(
            "control/catalog-manifest/v1/{}.json",
            reference.sha256
        )))
        .await
        .unwrap();
    assert!(fixture.validate(&independent_pipeline()).await.is_err());
    fixture.assert_no_effects();
}

mod removal {
    //! Explicit retirement preserves surviving contracts and requires the complete old cut.

    use super::*;

    #[tokio::test]
    async fn topology_pipeline_removal_requires_dependency_order_and_preserves_exact_request() {
        let fixture = Fixture::new().await;
        let inventory = fixture.db.catalog_manifest_inventory().unwrap();
        let before = fixture.authority.lease_store.load().await.unwrap();
        let paths = object_paths(fixture.authority.checkpoint_store.as_ref()).await;
        let mut statements = vec![
            "DROP SINK existing_sink".into(),
            "DROP STREAM totals".into(),
            "DROP SOURCE trades".into(),
        ];
        statements.extend(independent_pipeline());
        let report = fixture.validate(&statements).await.unwrap();
        assert_eq!(report.statements, statements);
        for entry in &inventory {
            let object = report
                .objects
                .iter()
                .find(|object| object.name == entry.canonical_name)
                .unwrap();
            assert_eq!(object.transition, ClusterTopologyObjectTransition::Remove);
            assert_eq!(object.initialization, TopologyInitialization::RetireAtCut);
            assert_eq!(object.catalog_generation, entry.catalog_generation);
        }
        assert_eq!(report.objects.iter().filter(|object| object.transition == ClusterTopologyObjectTransition::AddFutureOnly).count(), 3);
        assert!(report
            .objects
            .iter()
            .find(|object| object.name == "totals")
            .unwrap()
            .managed_state_contract
            .is_some());
        for statements in [
            vec![
                "DROP SOURCE trades".into(),
                "DROP STREAM totals".into(),
                "DROP SINK existing_sink".into(),
            ],
            vec!["DROP SOURCE IF EXISTS missing".into()],
            vec!["DROP STREAM IF EXISTS missing".into()],
            vec!["DROP SOURCE trades CASCADE".into()],
            vec!["DROP STREAM totals CASCADE".into()],
            vec![
                "DROP SINK existing_sink".into(),
                "DROP STREAM totals /* hidden */".into(),
            ],
        ] {
            assert!(
                fixture.validate(&statements).await.is_err(),
                "{statements:?}"
            );
        }
        assert_eq!(fixture.db.catalog_manifest_inventory().unwrap(), inventory);
        assert_eq!(fixture.authority.lease_store.load().await.unwrap(), before);
        assert_eq!(
            object_paths(fixture.authority.checkpoint_store.as_ref()).await,
            paths
        );
        fixture.assert_no_effects();
        fixture.db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn topology_sink_removal_validation_is_effect_free_and_preserves_upstream_contracts() {
        let fixture = Fixture::new().await;
        let parent = fixture
            .authority
            .manifest_store
            .load()
            .await
            .unwrap()
            .unwrap();
        let before = fixture.authority.lease_store.load().await.unwrap();
        let paths = object_paths(fixture.authority.checkpoint_store.as_ref()).await;
        let statements = vec!["DROP SINK IF EXISTS existing_sink".into()];
        let planned = fixture
            .db
            .plan_cluster_topology_change(TopologyVersion::BASELINE, &statements)
            .await
            .unwrap();
        let (report, target) = (planned.validation, planned.target);
        assert_eq!(report.statements, statements);
        assert_eq!(report.objects.len(), 3);
        assert_eq!(target.entries, parent.entries[..2]);
        let removed = report
            .objects
            .iter()
            .find(|object| object.name == "existing_sink")
            .unwrap();
        assert_eq!(removed.transition, ClusterTopologyObjectTransition::Remove);
        assert_eq!(removed.initialization, TopologyInitialization::RetireAtCut);
        assert!(report
            .objects
            .iter()
            .filter(|object| object.name != "existing_sink")
            .all(|object| {
                object.transition == ClusterTopologyObjectTransition::Preserve
                    && object.initialization == TopologyInitialization::PreserveExactCut
            }));
        report.validate_catalogs(&parent, &target).unwrap();
        assert_eq!(fixture.validate(&statements).await.unwrap(), report);
        for statements in [
            vec!["DROP SINK IF EXISTS missing".into()],
            vec!["DROP SINK existing_sink CASCADE".into()],
            vec![
                "DROP SINK existing_sink".into(),
                "DROP SINK existing_sink".into(),
            ],
        ] {
            assert!(matches!(
                fixture.validate(&statements).await,
                Err(DbError::Topology(TopologyError::Unsupported(_)))
            ));
        }
        for sql in ["DROP SOURCE trades", "DROP STREAM totals"] {
            assert!(fixture.validate(&[sql.into()]).await.is_err());
        }
        assert_eq!(
            fixture.db.catalog_manifest_inventory().unwrap(),
            parent.entries
        );
        assert_eq!(fixture.authority.lease_store.load().await.unwrap(), before);
        assert_eq!(
            object_paths(fixture.authority.checkpoint_store.as_ref()).await,
            paths
        );
        fixture.assert_no_effects();
        fixture.db.shutdown().await.unwrap();
    }
}

#[cfg(all(feature = "cluster", feature = "delta-lake"))]
#[tokio::test]
async fn cluster_planning_rejects_a_connector_sink_reading_a_source_directly() {
    let control = crate::temporal_test_source::TemporalTestSourceControl::new();
    let base = LaminarDB::builder()
        .delivery_guarantee(laminar_connectors::connector::DeliveryGuarantee::AtLeastOnce)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .register_connector(move |registry| {
            crate::temporal_test_source::register(registry, &control)
        })
        .build()
        .await
        .unwrap();
    let candidate = base.isolated_topology_catalog().unwrap();
    let lake = tempfile::tempdir().unwrap();
    let location = lake.path().to_string_lossy().replace('\\', "/");
    let connector = crate::temporal_test_source::CONNECTOR_NAME;
    let definitions = [
        format!(
            "CREATE SOURCE events (id BIGINT NOT NULL, ts TIMESTAMP NOT NULL, \
             value BIGINT NOT NULL, WATERMARK FOR ts AS ts) FROM \"{connector}\" ('mode' = 'append')"
        ),
        format!(
            "CREATE SINK events_lake FROM events INTO \"delta-lake\" ('table.path' = '{location}', \
             'auto.create' = 'true')"
        ),
    ];
    for sql in definitions {
        bootstrap(&candidate, &sql).await.unwrap();
    }
    let Err(error) = candidate.plan_topology_graph().await else {
        panic!("cluster planning admitted a sink reading a source directly");
    };
    assert!(
        error.to_string().contains("reads source 'events' directly"),
        "{error}"
    );
    candidate.shutdown().await.unwrap();
    base.shutdown().await.unwrap();
}

#[tokio::test]
async fn topology_validation_maps_split_stream_stages_to_their_owner() {
    let fixture = Fixture::new().await;
    let mut statements = independent_pipeline();
    statements.extend([
        "CREATE STREAM key_counts AS SELECT n, COUNT(*) AS keys FROM \
         (SELECT id, COUNT(*) AS n FROM trades GROUP BY id) GROUP BY n EMIT CHANGES"
            .to_string(),
        "CREATE STREAM joined_total AS SELECT l.id AS id, SUM(r.value) AS total FROM trades l \
         JOIN added_source r ON l.id = r.id AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '1' SECOND \
         GROUP BY l.id EMIT CHANGES"
            .to_string(),
    ]);
    let report = fixture.validate(&statements).await.unwrap();
    for (name, dependencies, codec) in [
        ("key_counts", vec!["trades"], "sql_aggregate_v1"),
        (
            "joined_total",
            vec!["added_source", "trades"],
            "sql_aggregate_v1",
        ),
    ] {
        let object = report
            .objects
            .iter()
            .find(|object| object.name == name)
            .unwrap();
        assert_eq!(object.dependencies, dependencies);
        assert_eq!(
            object.initialization,
            TopologyInitialization::EmptyManagedStateAtCut
        );
        assert_eq!(object.managed_state_contract.as_deref(), Some(codec));
    }
    assert!(report
        .objects
        .iter()
        .all(|object| crate::sql_analysis::stage_owner(&object.name).is_none()));
    assert_eq!(report, fixture.validate(&statements).await.unwrap());
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_preserves_a_split_stream_with_its_stages() {
    let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let authority = test_catalog_authority_with_ttl(objects, 60_000).await;
    let fixture = Fixture::with_bootstrap(
        authority,
        1,
        vec![
            "CREATE STREAM key_counts AS SELECT n, COUNT(*) AS keys FROM \
              (SELECT id, COUNT(*) AS n FROM trades GROUP BY id) GROUP BY n EMIT CHANGES"
                .into(),
        ],
    )
    .await;
    let report = fixture.validate(&independent_pipeline()).await.unwrap();
    let object = report
        .objects
        .iter()
        .find(|object| object.name == "key_counts")
        .unwrap();
    assert_eq!(object.transition, ClusterTopologyObjectTransition::Preserve);
    assert_eq!(
        object.initialization,
        TopologyInitialization::PreserveExactCut
    );
    assert_eq!(object.dependencies, ["trades"]);
    assert!(report
        .objects
        .iter()
        .all(|object| crate::sql_analysis::stage_owner(&object.name).is_none()));
    fixture.assert_no_effects();
}

#[tokio::test]
async fn topology_validation_preserves_a_materialized_view_with_its_result_node() {
    let objects: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let authority = test_catalog_authority_with_ttl(objects, 60_000).await;
    let fixture = Fixture::with_bootstrap(
        authority,
        1,
        vec![
            "CREATE MATERIALIZED VIEW counts AS SELECT id, COUNT(*) AS n FROM trades GROUP BY id"
                .into(),
        ],
    )
    .await;
    let report = fixture.validate(&independent_pipeline()).await.unwrap();
    let view = report
        .objects
        .iter()
        .find(|object| object.name == "counts")
        .unwrap();
    assert_eq!(view.kind, CatalogObjectKind::MaterializedView);
    assert_eq!(view.transition, ClusterTopologyObjectTransition::Preserve);
    assert_eq!(
        view.initialization,
        TopologyInitialization::PreserveExactCut
    );
    assert_eq!(view.dependencies, ["trades"]);
    fixture.assert_no_effects();
}
