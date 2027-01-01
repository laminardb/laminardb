//! Sinks that a change adds are resolved and checked before the change can commit.

use super::*;

pub(super) fn added_sink(options: &str) -> Vec<String> {
    vec![format!(
        "CREATE SINK added_sink FROM totals INTO \"planning-sink\" ('topic' = 'new-output'{options})"
    )]
}

fn added_table(options: &str) -> String {
    format!(
        "CREATE SINK added_sink FROM totals INTO \"planning-table\" ('table' = 'totals', \
         'topic' = 'new-output'{options})"
    )
}

fn assert_refused_by_destination(error: &DbError) {
    assert!(
        matches!(error, DbError::Topology(TopologyError::Unsupported(message))
            if message.contains("'added_sink' cannot start") && message.contains("missing-topic")),
        "{error}"
    );
}

#[tokio::test]
async fn planning_refuses_an_added_sink_that_cannot_write_its_input() {
    let fixture = Fixture::new().await;
    let error = fixture
        .validate(&added_sink(", 'subject.column' = 'venue'"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("venue"), "{error}");
    fixture.assert_no_effects();
}

#[tokio::test]
async fn planning_creates_no_table_and_refuses_a_missing_one_without_auto_create() {
    let fixture = Fixture::new().await;
    let error = fixture.validate(&[added_table("")]).await.unwrap_err();
    assert!(
        matches!(&error, DbError::Topology(TopologyError::Unsupported(message))
            if message.contains("table 'totals' does not exist")),
        "{error}"
    );
    let auto_create = [added_table(", 'auto.create' = 'true'")];
    fixture.validate(&auto_create).await.unwrap();
    let refused = [added_table(
        ", 'auto.create' = 'true', 'destination' = 'missing-topic'",
    )];
    let error = fixture.validate(&refused).await.unwrap_err();
    assert_refused_by_destination(&error);
    let tables = &fixture.restore_validation.tables;
    assert!(tables.lock().is_empty());

    tables.lock().push("totals".into());
    fixture.validate(&[added_table("")]).await.unwrap();
    let error = fixture.validate(&refused).await.unwrap_err();
    assert_refused_by_destination(&error);
    fixture.assert_no_effects();
}

#[tokio::test]
async fn planning_checks_the_destinations_of_added_sinks_only() {
    let fixture = Fixture::new().await;
    fixture.validate(&added_sink("")).await.unwrap();
    let error = fixture
        .validate(&added_sink(", 'destination' = 'missing-topic'"))
        .await
        .unwrap_err();
    assert_refused_by_destination(&error);
    fixture.assert_no_effects();

    let (fixture, _) = preparation_fixture_with_bootstrap(
        1,
        vec![
            "CREATE SINK preserved_sink FROM totals INTO \"planning-sink\" \
             ('topic' = 'other-output', 'destination' = 'missing-topic')"
                .into(),
        ],
    )
    .await;
    fixture.validate(&added_sink("")).await.unwrap();
}

#[tokio::test]
async fn a_node_whose_destination_check_fails_does_not_certify_the_change() {
    let (fixture, assignments) = preparation_fixture().await;
    let statements = added_sink(", 'destination' = 'missing-topic'");
    let admitted = admit_preparation_statements(&fixture, &assignments, statements).await;
    let error = fixture
        .db
        .prepare_cluster_topology_operation(admitted.operation_id)
        .await
        .unwrap_err();
    assert_refused_by_destination(&error);
    let status = fixture
        .db
        .cluster_topology_operation_status(admitted.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert!(status
        .preparation
        .is_none_or(|preparation| preparation.certificates.is_empty()));
    assert_eq!(fixture.effects.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "kafka")]
mod kafka {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    const TRADES: &str = "CREATE SOURCE trades (id BIGINT NOT NULL, value BIGINT NOT NULL) \
         FROM KAFKA ('bootstrap.servers' = 'unused:9092', 'group.id' = 'trades', \
         'topic' = 'trades', 'startup.mode' = 'earliest') FORMAT JSON";
    const TOTALS: &str = "CREATE STREAM totals AS SELECT id, SUM(value) AS total FROM trades \
         GROUP BY id EMIT CHANGES";

    async fn cluster(delivery: DeliveryGuarantee, definitions: &[String]) -> Arc<LaminarDB> {
        let objects = Arc::new(object_store::memory::InMemory::new());
        let authority = test_catalog_authority_with_ttl(objects, 60_000).await;
        Fixture::with_exact_bootstrap(authority, delivery, definitions.to_vec())
            .await
            .db
    }

    /// Compile without the broker lookups of planning.
    async fn compile(
        db: &LaminarDB,
        statements: &[String],
    ) -> Result<laminar_core::cluster::control::CatalogManifest, DbError> {
        let compiled = db
            .compile_cluster_topology_change(TopologyVersion::BASELINE, statements, None)
            .await?;
        Ok(compiled.target)
    }

    #[tokio::test]
    async fn an_exactly_once_sink_is_recreated_under_a_new_name() {
        let sink = |name: &str, topic: &str| {
            format!(
                "CREATE SINK {name} FROM totals INTO KAFKA ('bootstrap.servers' = 'unused:9092', \
                 'topic' = '{topic}', 'envelope' = 'upsert', 'key.column' = 'id', \
                 'partition.count' = '3', 'commit.topic' = 'commits') FORMAT JSON"
            )
        };
        let first = [TRADES.into(), TOTALS.into(), sink("output", "first")];
        let db = cluster(DeliveryGuarantee::ExactlyOnce, &first).await;

        let drop = "DROP SINK output".to_owned();
        let error = compile(&db, &[drop.clone(), sink("output", "second")])
            .await
            .unwrap_err();
        assert!(
            matches!(&error, DbError::Topology(TopologyError::Unsupported(message))
                if message.contains("create it under a new name")),
            "{error}"
        );
        for admitted in [vec![drop.clone(), sink("output_v2", "second")], vec![drop]] {
            compile(&db, &admitted).await.unwrap();
        }
    }

    #[tokio::test]
    async fn an_added_avro_sink_commits_the_schema_it_would_have_at_the_first_start() {
        let registry = MockServer::start().await;
        let writer = r#"{"type":"record","name":"Total","fields":[{"name":"id","type":"long"},{"name":"total","type":["null","long"],"default":null}]}"#;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": 73, "version": 4, "schema": writer, "schemaType": "AVRO"
            })))
            .mount(&registry)
            .await;
        let sink = |options: &str| {
            format!(
                "CREATE SINK output FROM totals INTO KAFKA ('bootstrap.servers' = 'unused:9092', \
                 'topic' = 'totals', 'envelope' = 'upsert', 'key.column' = 'id', \
                 'partition.count' = '3', 'schema.registry.url' = '{}'{options}) FORMAT AVRO",
                registry.uri()
            )
        };
        let delivery = DeliveryGuarantee::AtLeastOnce;
        let running = cluster(delivery, &[TRADES.into(), TOTALS.into()]).await;
        let target = compile(&running, &[sink("")]).await.unwrap();
        let added = target.entries.last().unwrap().schema_binding.as_ref();

        let started = cluster(delivery, &[TRADES.into(), TOTALS.into(), sink("")]).await;
        let sealed = started
            .connector_manager
            .lock()
            .schema_binding("output")
            .cloned();
        assert_eq!(added, sealed.as_ref());
        assert_eq!(added.unwrap().value.as_ref().unwrap().identity["id"], "73");

        let registers = sink(", 'schema.registry.auto.register' = 'true'");
        let target = compile(&running, &[registers]).await.unwrap();
        let planned = target.entries.last().unwrap().schema_binding.as_ref();
        let schema = planned.unwrap().value.as_ref().unwrap();
        assert!(!schema.identity.contains_key("id"), "{schema:?}");
        let requests = registry.received_requests().await.unwrap();
        let registers = |request: &wiremock::Request| {
            request.method == "POST" && request.url.path().ends_with("/versions")
        };
        assert!(!requests.iter().any(registers), "{requests:?}");
    }
}
