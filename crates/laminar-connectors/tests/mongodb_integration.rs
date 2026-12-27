//! Integration tests for MongoDB CDC source and sink connectors.
//!
//! These tests require a running MongoDB instance (via testcontainers).
//! They validate the full lifecycle of the connector: connection, change
//! stream consumption, resume token handling, sink writes, and time series
//! collection support.
//!
//! Run with: `cargo test --test mongodb_integration --features mongodb-cdc`, and with
//! `-- --include-ignored` for the tests on sharded clusters.

#![cfg(feature = "mongodb-cdc")]
#![cfg(not(target_os = "windows"))]

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{BooleanBuilder, ListBuilder};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_cast::display::array_value_to_string;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures_util::{StreamExt, TryStreamExt};
use mongodb::bson::{doc, Bson, Decimal128};
use mongodb::options::{ClientOptions, IndexOptions};
use mongodb::IndexModel;
use testcontainers::runners::AsyncRunner;
use testcontainers::GenericImage;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::{encode_arrow_schema_ipc, ConnectorConfig};
use laminar_connectors::connector::{
    DeliveryGuarantee, SinkConnector, SourceConnector, SourcePosition, SourceStart,
};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::mongodb::lookup::{MongoLookupSource, MongoLookupSourceConfig};
use laminar_connectors::mongodb::{
    CollectionKind, FullDocumentMode, MongoDbCdcSource, MongoDbSink, MongoDbSinkConfig,
    MongoDbSourceConfig, SourceOutputMode, TimeSeriesConfig, TimeSeriesGranularity, WriteMode,
};
use laminar_core::lookup::source::LookupSource;
use testcontainers::core::ExecCommand;
use testcontainers::ImageExt;

fn initial_source_start(config: &ConnectorConfig) -> SourceStart {
    SourceStart::new(
        config.clone(),
        SourcePosition::Initial,
        DeliveryGuarantee::BestEffort,
    )
    .unwrap()
}

async fn collection_uuid(db: &mongodb::Database, collection: &str) -> String {
    let mut collections = db
        .list_collections()
        .filter(doc! { "name": collection })
        .await
        .unwrap();
    let specification = collections.try_next().await.unwrap().unwrap();
    let binary = specification.info.uuid.unwrap();
    Uuid::from_slice(&binary.bytes)
        .unwrap()
        .hyphenated()
        .to_string()
}

fn failpoint_count(response: &mongodb::bson::Document) -> i64 {
    response
        .get_i64("count")
        .or_else(|_| response.get_i32("count").map(i64::from))
        .expect("configureFailPoint response count")
}

async fn block_next_aggregate(admin: &mongodb::Database, block_time_ms: i32) -> i64 {
    let response = admin
        .run_command(doc! {
            "configureFailPoint": "failCommand",
            "mode": { "times": 1 },
            "data": {
                "failCommands": ["aggregate"],
                "blockConnection": true,
                "blockTimeMS": block_time_ms,
            },
        })
        .await
        .expect("enable aggregate failpoint");
    failpoint_count(&response)
}

async fn wait_for_failpoint(admin: &mongodb::Database, previous_count: i64) {
    admin
        .run_command(doc! {
            "waitForFailPoint": "failCommand",
            "timesEntered": previous_count + 1,
            "maxTimeMS": 30_000_i32,
        })
        .await
        .expect("aggregate did not enter failpoint");
}

async fn disable_fail_command(admin: &mongodb::Database) -> i64 {
    let response = admin
        .run_command(doc! {
            "configureFailPoint": "failCommand",
            "mode": "off",
        })
        .await
        .expect("disable aggregate failpoint");
    failpoint_count(&response)
}

/// Creates a testcontainers MongoDB 8.0 instance and returns the connection URI.
async fn start_mongo() -> (testcontainers::ContainerAsync<GenericImage>, String) {
    let container = GenericImage::new("mongo", "8.0")
        .with_wait_for(testcontainers::core::WaitFor::message_on_stdout(
            "Waiting for connections",
        ))
        .with_exposed_port(27017.into())
        // MongoDB 8.0's per-CPU allocator caches break on Linux 6.19 to 7.0.13, where mongod refuses
        // to start; glibc's rseq registration keeps the caches off on every kernel.
        .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
        // Replica set required for change streams.
        .with_cmd([
            "mongod",
            "--replSet",
            "rs0",
            "--setParameter",
            "enableTestCommands=1",
        ])
        .start()
        .await
        .expect("failed to start MongoDB container");

    let host_port = container.get_host_port_ipv4(27017).await.expect("get port");

    let uri = format!("mongodb://127.0.0.1:{host_port}/?directConnection=true&tls=false");

    // Initialize the replica set.
    let client_options = ClientOptions::parse(&uri).await.unwrap();
    let client = mongodb::Client::with_options(client_options).unwrap();
    let admin = client.database("admin");
    admin
        .run_command(doc! { "replSetInitiate": {} })
        .await
        .expect("init replica set");

    // Wait until the node actually accepts writes. With directConnection=true
    // the driver sends writes straight to this node rather than doing its own
    // primary selection, so `stateStr: PRIMARY` from replSetGetStatus is not
    // enough — a freshly elected primary briefly rejects writes with
    // NotWritablePrimary until catch-up completes. `hello.isWritablePrimary`
    // is the authoritative "ready for writes" signal.
    let mut writable = false;
    for _ in 0..40 {
        if let Ok(hello) = admin.run_command(doc! { "hello": 1 }).await {
            if hello.get_bool("isWritablePrimary").unwrap_or(false) {
                writable = true;
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(writable, "replica set did not become writable in time");

    (container, uri)
}

fn sink_test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn make_batch(ids: &[&str], names: &[&str], values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        sink_test_schema(),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .unwrap()
}

async fn collect_insert_sequences_until(source: &mut MongoDbCdcSource, target: i64) -> Vec<i64> {
    let mut sequences = Vec::new();
    loop {
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            let operations = batch
                .records
                .column_by_name("operation")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let documents = batch
                .records
                .column_by_name("full_document")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                if operations.value(row) == "insert" && !documents.is_null(row) {
                    let document: serde_json::Value =
                        serde_json::from_str(documents.value(row)).unwrap();
                    let document = mongodb::bson::Bson::try_from(document).unwrap();
                    if let Some(sequence) = document
                        .as_document()
                        .and_then(|document| document.get("seq"))
                        .and_then(|value| value.as_i32().map(i64::from).or(value.as_i64()))
                    {
                        sequences.push(sequence);
                    }
                }
            }
            if sequences.contains(&target) {
                return sequences;
            }
        }
        sleep(Duration::from_millis(20)).await;
    }
}

fn lookup_config(uri: &str, database: &str, primary_key: &str) -> MongoLookupSourceConfig {
    MongoLookupSourceConfig {
        connection_uri: uri.into(),
        database: database.into(),
        collection: "items".into(),
        primary_key_columns: vec![primary_key.into()],
        schema: Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("lookup_id", DataType::Int64, false),
            Field::new("non_unique", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ])),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_open_requires_a_usable_unique_key_index() {
    let (_container, uri) = start_mongo().await;
    let database = "test_lookup_index_admission";
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let collection = client
        .database(database)
        .collection::<mongodb::bson::Document>("items");
    collection
        .insert_one(doc! {
            "lookup_id": 1_i64,
            "non_unique": 1_i64,
            "value": "one"
        })
        .await
        .unwrap();

    let missing_error = MongoLookupSource::open(lookup_config(&uri, database, "lookup_id"))
        .await
        .err()
        .expect("an unindexed lookup key must be rejected");
    assert!(missing_error.to_string().contains("unique single-field"));

    collection
        .create_index(IndexModel::builder().keys(doc! { "non_unique": 1 }).build())
        .await
        .unwrap();
    let non_unique_error = MongoLookupSource::open(lookup_config(&uri, database, "non_unique"))
        .await
        .err()
        .expect("a non-unique lookup index must be rejected");
    assert!(non_unique_error.to_string().contains("unique single-field"));

    collection
        .create_index(
            IndexModel::builder()
                .keys(doc! { "lookup_id": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build(),
        )
        .await
        .unwrap();
    MongoLookupSource::open(lookup_config(&uri, database, "lookup_id"))
        .await
        .expect("a unique single-field lookup index must be admitted");

    MongoLookupSource::open(lookup_config(&uri, database, "_id"))
        .await
        .expect("MongoDB's implicit _id index must be admitted");
}

/// `$in` finds a document by the value of its key's number, whatever the number's type.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_finds_a_key_stored_as_any_type_of_number() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let decimal = |text: &str| Bson::Decimal128(text.parse().unwrap());
    let above_f64 = 9_007_199_254_740_993_i64;
    for (stored, requested, found) in [
        (
            vec![
                ("int 1", Bson::Int32(1)),
                ("double 2", Bson::Double(2.0)),
                ("decimal 3", decimal("3.0")),
                ("decimal above f64", decimal("9007199254740993")),
                ("array of 5", vec![5_i64, 6].into()),
            ],
            Arc::new(Int64Array::from(vec![1, 2, 3, 3, 4, 5, above_f64])) as arrow_array::ArrayRef,
            vec![
                Some("int 1"),
                Some("double 2"),
                Some("decimal 3"),
                Some("decimal 3"),
                None,
                None,
                Some("decimal above f64"),
            ],
        ),
        (
            vec![
                ("long 0", Bson::Int64(0)),
                ("decimal 0.1", decimal("0.1")),
                ("decimal 0.5", decimal("0.5")),
                ("decimal infinity", decimal("Infinity")),
            ],
            // The double nearest to 0.1 is another number than the decimal.
            Arc::new(Float64Array::from(vec![0.0, -0.0, 0.1, 0.5, f64::INFINITY])),
            vec![
                Some("long 0"),
                Some("long 0"),
                None,
                Some("decimal 0.5"),
                Some("decimal infinity"),
            ],
        ),
    ] {
        let key_type = requested.data_type();
        let mut config = lookup_config(&uri, "test_lookup_number_types", "key");
        config.collection = key_type.to_string();
        config.schema = Arc::new(Schema::new(vec![
            Field::new("key", key_type.clone(), false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let items = client
            .database(&config.database)
            .collection::<mongodb::bson::Document>(&config.collection);
        items
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "key": 1 })
                    .options(IndexOptions::builder().unique(true).build())
                    .build(),
            )
            .await
            .unwrap();
        items
            .insert_many(
                stored
                    .into_iter()
                    .map(|(value, key)| doc! { "key": key, "value": value }),
            )
            .await
            .unwrap();
        let source = MongoLookupSource::open(config).await.unwrap();
        let keys = RowConverter::new(vec![SortField::new(key_type.clone())])
            .unwrap()
            .convert_columns(&[Arc::clone(&requested)])
            .unwrap();
        let keys: Vec<&[u8]> = keys.iter().map(|key| key.data()).collect();
        for projection in [&[][..], &[1]] {
            let rows = source.query(&keys, &[], projection).await.unwrap();
            let values: Vec<_> = rows
                .iter()
                .map(|row| Some(string_column(row.as_ref()?, "value").value(0)))
                .collect();
            assert_eq!(values, found, "{key_type} {projection:?}");
        }
    }
}

// ── Source Tests ──

#[tokio::test(flavor = "multi_thread")]
async fn insert_cdc() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_insert_cdc");
    db.create_collection("events").await.unwrap();
    let coll = db.collection::<mongodb::bson::Document>("events");

    // Open the change stream before inserting.
    let config = MongoDbSourceConfig::new(&uri, "test_insert_cdc", "events");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();

    // Insert 10 documents.
    for i in 0..10 {
        coll.insert_one(doc! { "seq": i, "data": format!("doc_{i}") })
            .await
            .unwrap();
    }

    // Poll for events (with retries).
    let mut total_events = 0;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            total_events += batch.num_rows();
            if total_events >= 10 {
                break;
            }
        }
    }

    assert!(
        total_events >= 10,
        "expected at least 10 insert events, got {total_events}"
    );

    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn fresh_start_does_not_replay_the_final_preexisting_write() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_fresh_cut");
    db.create_collection("events").await.unwrap();
    let coll = db.collection::<mongodb::bson::Document>("events");
    coll.insert_one(doc! { "seq": 1_i32, "phase": "before" })
        .await
        .unwrap();

    let config = MongoDbSourceConfig::new(&uri, "test_fresh_cut", "events");
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    assert!(source.checkpoint().get_offset("resume_token").is_some());

    coll.insert_one(doc! { "seq": 2_i32, "phase": "after" })
        .await
        .unwrap();

    let sequences = timeout(
        Duration::from_secs(30),
        collect_insert_sequences_until(&mut source, 2),
    )
    .await
    .expect("post-admission insert was not emitted");

    assert_eq!(sequences, vec![2]);
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_cut_is_stable_when_a_write_races_stream_open() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_bootstrap_write_race");
    let admin = client.database("admin");
    db.create_collection("events").await.unwrap();
    let coll = db.collection::<mongodb::bson::Document>("events");

    let previous_count = block_next_aggregate(&admin, 3_000).await;
    let config = MongoDbSourceConfig::new(&uri, "test_bootstrap_write_race", "events");
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let start_task = tokio::spawn(async move {
        let mut source = MongoDbCdcSource::new(config, None);
        let result = source.start(initial_source_start(&connector_config)).await;
        (source, result)
    });

    wait_for_failpoint(&admin, previous_count).await;
    coll.insert_one(doc! { "seq": 1_i32, "phase": "before_bootstrap_cut" })
        .await
        .unwrap();

    let (mut source, start_result) = timeout(Duration::from_secs(30), start_task)
        .await
        .expect("source admission timed out")
        .unwrap();
    start_result.unwrap();
    assert!(source.checkpoint().get_offset("resume_token").is_some());

    coll.insert_one(doc! { "seq": 2_i32, "phase": "after_bootstrap_cut" })
        .await
        .unwrap();
    let sequences = timeout(
        Duration::from_secs(30),
        collect_insert_sequences_until(&mut source, 2),
    )
    .await
    .expect("post-bootstrap insert was not emitted");
    assert_eq!(sequences, vec![2]);
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn admission_rejects_drop_recreate_while_bootstrap_aggregate_is_blocked() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_bootstrap_uuid_race");
    let admin = client.database("admin");
    db.create_collection("events").await.unwrap();
    let original_uuid = collection_uuid(&db, "events").await;
    let coll = db.collection::<mongodb::bson::Document>("events");

    let previous_count = block_next_aggregate(&admin, 5_000).await;
    let config = MongoDbSourceConfig::new(&uri, "test_bootstrap_uuid_race", "events");
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let start_task = tokio::spawn(async move {
        let mut source = MongoDbCdcSource::new(config, None);
        let result = source.start(initial_source_start(&connector_config)).await;
        (source, result)
    });

    wait_for_failpoint(&admin, previous_count).await;
    coll.drop().await.unwrap();
    db.create_collection("events").await.unwrap();
    assert_ne!(original_uuid, collection_uuid(&db, "events").await);

    let (_source, result) = timeout(Duration::from_secs(30), start_task)
        .await
        .expect("source admission timed out")
        .unwrap();
    let error = result.unwrap_err();
    assert!(
        error.to_string().contains("collection identity changed"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_resume_covers_empty_anchor_and_exact_emitted_token() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_resume");
    db.create_collection("docs").await.unwrap();
    let coll = db.collection::<mongodb::bson::Document>("docs");
    let expected_collection_uuid = collection_uuid(&db, "docs").await;

    // A checkpoint taken before the first event uses the stream's exact opening PBRT.
    let config = MongoDbSourceConfig::new(&uri, "test_resume", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    let empty_checkpoint = source.checkpoint();
    assert!(empty_checkpoint.get_offset("resume_token").is_some());
    assert_eq!(empty_checkpoint.get_offset("sequence"), Some("0"));
    assert_eq!(empty_checkpoint.offsets().len(), 2);
    assert_eq!(empty_checkpoint.get_metadata("version"), Some("5"));
    assert!(empty_checkpoint
        .get_metadata("deployment_identity")
        .is_some_and(|identity| identity.starts_with("replica-set:")));
    assert_eq!(
        empty_checkpoint.get_metadata("collection_uuid"),
        Some(expected_collection_uuid.as_str())
    );
    source.close().await.unwrap();

    // Writes after the empty checkpoint and before recovery must still be visible.
    for i in 0..5 {
        coll.insert_one(doc! { "seq": i }).await.unwrap();
    }

    let config = MongoDbSourceConfig::new(&uri, "test_resume", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(
            SourceStart::new(
                connector_config.clone(),
                SourcePosition::Resume {
                    attempt: laminar_core::checkpoint::CheckpointAttempt::new(1, 1),
                    checkpoint: empty_checkpoint,
                },
                DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let mut phase1_events = 0;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            phase1_events += batch.num_rows();
            if phase1_events >= 5 {
                break;
            }
        }
    }
    assert_eq!(phase1_events, 5);

    let checkpoint = source.checkpoint();
    assert!(checkpoint.get_offset("resume_token").is_some());
    assert_eq!(checkpoint.offsets().len(), 2);
    source.close().await.unwrap();

    // The emitted token resumes strictly after the fifth event.
    for i in 5..8 {
        coll.insert_one(doc! { "seq": i }).await.unwrap();
    }

    let config2 = MongoDbSourceConfig::new(&uri, "test_resume", "docs");
    let mut source2 = MongoDbCdcSource::new(config2, None);
    source2
        .start(
            SourceStart::new(
                connector_config,
                SourcePosition::Resume {
                    attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(2),
                    checkpoint,
                },
                DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let mut phase2_events = 0;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source2.poll_batch(100).await.unwrap() {
            phase2_events += batch.num_rows();
            if phase2_events >= 3 {
                break;
            }
        }
    }
    assert_eq!(phase2_events, 3);
    source2.close().await.unwrap();
}

/// A cluster moves a source by closing it at the handoff cut and starting it again from that cut,
/// on the same instance when the source comes back to a node. The keys are 64-bit integers, which
/// give every resume token binary `_typeBits`.
#[tokio::test(flavor = "multi_thread")]
async fn one_source_reopens_its_stream_after_a_handoff() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_handoff");
    db.create_collection("docs").await.unwrap();
    let docs = db.collection::<mongodb::bson::Document>("docs");
    let config = ConnectorConfig::new("mongodb-cdc");
    let mut source =
        MongoDbCdcSource::new(MongoDbSourceConfig::new(&uri, "test_handoff", "docs"), None);
    source.start(initial_source_start(&config)).await.unwrap();
    for seq in 0..5_i64 {
        docs.insert_one(doc! { "_id": seq, "seq": seq })
            .await
            .unwrap();
    }
    assert_eq!(
        collect_insert_sequences_until(&mut source, 4).await,
        [0, 1, 2, 3, 4]
    );

    // The cut as the engine commits it: the cursor plus the channel and assignment it binds.
    let mut handoff = source.checkpoint();
    handoff
        .set_input_channels(vec![b"history".to_vec()])
        .unwrap();
    handoff.bind_assignment_version(std::num::NonZeroU64::new(3).unwrap());
    source.notify_epoch_committed(1, &handoff).await.unwrap();
    source.close().await.unwrap();
    for seq in 5..10_i64 {
        docs.insert_one(doc! { "_id": seq, "seq": seq })
            .await
            .unwrap();
    }

    let resume = SourcePosition::Resume {
        attempt: laminar_core::checkpoint::CheckpointAttempt::new(1, 1),
        checkpoint: handoff,
    };
    let start = SourceStart::new(config, resume, DeliveryGuarantee::AtLeastOnce).unwrap();
    source.start(start).await.unwrap();
    assert_eq!(
        collect_insert_sequences_until(&mut source, 9).await,
        [5, 6, 7, 8, 9],
        "the reopened stream resumes exactly after the handoff cut"
    );
    source.close().await.unwrap();
}

/// A source added to a running cluster starts from the position sealed with the topology change,
/// so changes made before its owner opens it are read.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_start_reads_changes_made_after_it_was_resolved() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_sealed");
    db.create_collection("docs").await.unwrap();
    let docs = db.collection::<mongodb::bson::Document>("docs");
    docs.insert_one(doc! { "seq": -1 }).await.unwrap();
    let config = ConnectorConfig::new("mongodb-cdc");
    let source_config = MongoDbSourceConfig::new(&uri, "test_sealed", "docs");

    let mut sealed = MongoDbCdcSource::new(source_config.clone(), None)
        .resolve_initial_position(&config, DeliveryGuarantee::AtLeastOnce)
        .await
        .unwrap();
    for seq in 0..3 {
        docs.insert_one(doc! { "seq": seq }).await.unwrap();
    }
    let mut source = MongoDbCdcSource::new(source_config.clone(), None);
    source
        .validate_initial_position(&config, DeliveryGuarantee::AtLeastOnce, &sealed)
        .await
        .unwrap();
    sealed
        .set_input_channels(vec![b"history".to_vec()])
        .unwrap();
    let start = SourceStart::new(
        config.clone(),
        SourcePosition::Initialized {
            checkpoint: sealed.clone(),
        },
        DeliveryGuarantee::AtLeastOnce,
    )
    .unwrap();
    source.start(start).await.unwrap();
    assert_eq!(
        collect_insert_sequences_until(&mut source, 2).await,
        [0, 1, 2]
    );
    source.close().await.unwrap();

    docs.drop().await.unwrap();
    db.create_collection("docs").await.unwrap();
    let error = MongoDbCdcSource::new(source_config, None)
        .validate_initial_position(&config, DeliveryGuarantee::AtLeastOnce, &sealed)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("UUID"),
        "a recreated collection is a different stream: {error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_resume_rejects_a_tampered_deployment_identity() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_deployment_identity");
    db.create_collection("docs").await.unwrap();

    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let config = MongoDbSourceConfig::new(&uri, "test_deployment_identity", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    let mut checkpoint = source.checkpoint();
    source.close().await.unwrap();

    let live_identity = checkpoint
        .get_metadata("deployment_identity")
        .expect("fresh checkpoint deployment identity");
    let (kind, object_id) = live_identity
        .split_once(':')
        .expect("typed deployment identity");
    let replacement_prefix = if object_id.starts_with('0') { '1' } else { '0' };
    let tampered_identity = format!("{kind}:{replacement_prefix}{}", &object_id[1..]);
    checkpoint.set_metadata("deployment_identity", tampered_identity);

    let config = MongoDbSourceConfig::new(&uri, "test_deployment_identity", "docs");
    let mut resumed = MongoDbCdcSource::new(config, None);
    let error = resumed
        .start(
            SourceStart::new(
                connector_config,
                SourcePosition::Resume {
                    attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(2),
                    checkpoint,
                },
                DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(!error.is_transient());
    assert!(
        error.to_string().contains("deployment identity changed"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invalidate_checkpoint_rejects_recreated_collection() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_invalidate_resume");
    let coll = db.collection::<mongodb::bson::Document>("docs");
    coll.insert_one(doc! { "seed": true }).await.unwrap();

    let config = MongoDbSourceConfig::new(&uri, "test_invalidate_resume", "docs");
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();

    coll.drop().await.unwrap();
    let invalidate_checkpoint = timeout(Duration::from_secs(30), async {
        loop {
            if let Some(batch) = source.poll_batch(100).await.unwrap() {
                let operations = batch
                    .records
                    .column_by_name("operation")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                if operations.iter().flatten().any(|op| op == "invalidate") {
                    break source.checkpoint();
                }
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("invalidate event was not emitted");
    assert!(invalidate_checkpoint
        .get_offset("start_after_token")
        .is_some());
    assert!(invalidate_checkpoint.get_offset("resume_token").is_none());

    let reconnect_error = poll_until_stopped(&mut source).await;
    assert!(
        reconnect_error.to_string().contains("does not exist")
            || reconnect_error
                .to_string()
                .contains("collection identity changed"),
        "{reconnect_error}"
    );
    source.close().await.unwrap();

    coll.insert_one(doc! { "after_recreate": 1_i32 })
        .await
        .unwrap();
    let config = MongoDbSourceConfig::new(&uri, "test_invalidate_resume", "docs");
    let mut resumed = MongoDbCdcSource::new(config, None);
    let error = resumed
        .start(
            SourceStart::new(
                connector_config,
                SourcePosition::Resume {
                    attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(3),
                    checkpoint: invalidate_checkpoint,
                },
                DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("collection identity changed"),
        "{error}"
    );
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no {name} column"))
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
}

/// A history change the source emitted alone, and the checkpoint taken right after it.
struct EmittedChange {
    /// Empty for an event of no document.
    document_key: String,
    event_id: String,
    resume_token: String,
    checkpoint: SourceCheckpoint,
}

/// Emit `count` changes one poll at a time, checkpointing after each.
async fn emit_one_by_one(source: &mut MongoDbCdcSource, count: usize) -> Vec<EmittedChange> {
    timeout(Duration::from_secs(60), async {
        let mut emitted = Vec::with_capacity(count);
        while emitted.len() < count {
            match source.poll_batch(1).await.unwrap() {
                Some(batch) if batch.num_rows() == 1 => emitted.push(EmittedChange {
                    document_key: string_column(&batch.records, "document_key")
                        .value(0)
                        .into(),
                    event_id: string_column(&batch.records, "event_id").value(0).into(),
                    resume_token: string_column(&batch.records, "resume_token")
                        .value(0)
                        .into(),
                    checkpoint: source.checkpoint(),
                }),
                _ => sleep(Duration::from_millis(20)).await,
            }
        }
        emitted
    })
    .await
    .expect("the source did not emit every change")
}

/// Insert document `id`, then emit one change at a time until its insert.
async fn emit_through_insert(
    source: &mut MongoDbCdcSource,
    coll: &mongodb::Collection<mongodb::bson::Document>,
    id: &str,
) -> Vec<EmittedChange> {
    coll.insert_one(doc! { "_id": id }).await.unwrap();
    let key = format!(r#"{{"_id":"{id}"}}"#);
    let mut emitted = Vec::new();
    while emitted
        .last()
        .is_none_or(|change: &EmittedChange| change.document_key != key)
    {
        emitted.extend(emit_one_by_one(source, 1).await);
    }
    emitted
}

/// Start a history source over `docs` exactly-once at `position`.
async fn start_exact_history(
    uri: &str,
    database: &str,
    position: SourcePosition,
) -> Result<MongoDbCdcSource, ConnectorError> {
    start_exact(MongoDbSourceConfig::new(uri, database, "docs"), position).await
}

async fn start_exact(
    config: MongoDbSourceConfig,
    position: SourcePosition,
) -> Result<MongoDbCdcSource, ConnectorError> {
    let mut source = MongoDbCdcSource::new(config, None);
    let start = SourceStart::new(
        ConnectorConfig::new("mongodb-cdc"),
        position,
        DeliveryGuarantee::ExactlyOnce,
    )?;
    source.start(start).await?;
    Ok(source)
}

fn resume_from(checkpoint: SourceCheckpoint) -> SourcePosition {
    SourcePosition::Resume {
        attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(1),
        checkpoint,
    }
}

/// The event ids a history source resumed from `checkpoint` emits until it emits `last`.
async fn event_ids_resumed_through(
    uri: &str,
    database: &str,
    checkpoint: SourceCheckpoint,
    last: &str,
) -> Vec<String> {
    let mut source = start_exact_history(uri, database, resume_from(checkpoint))
        .await
        .unwrap();
    let mut ids = Vec::new();
    poll_ids_through(&mut source, &mut ids, last, |batch| {
        let column = string_column(batch, "event_id");
        (0..batch.num_rows())
            .map(|row| column.value(row).to_string())
            .collect()
    })
    .await;
    source.close().await.unwrap();
    ids
}

/// Every change has its own resume token, and a source resumed from the checkpoint after any
/// change emits exactly the changes after it.
async fn assert_every_cut_resumes_at_the_next_change(
    uri: &str,
    database: &str,
    emitted: &[EmittedChange],
) {
    let tokens: std::collections::BTreeSet<_> =
        emitted.iter().map(|change| &change.resume_token).collect();
    assert_eq!(tokens.len(), emitted.len(), "changes share a resume token");
    let last = &emitted.last().expect("changes").event_id;
    let cuts = emitted.iter().enumerate().take(emitted.len() - 1);
    futures_util::stream::iter(cuts)
        .for_each_concurrent(8, |(cut, change)| async move {
            let after: Vec<_> = emitted[cut + 1..]
                .iter()
                .map(|change| change.event_id.clone())
                .collect();
            assert_eq!(
                event_ids_resumed_through(uri, database, change.checkpoint.clone(), last).await,
                after,
                "resumed after change {cut}"
            );
        })
        .await;
}

/// Three updates of document `a`, an insert of `b`, another update of `a` and a delete of `b`, in one
/// transaction: six changes.
async fn write_transaction(
    client: &mongodb::Client,
    coll: &mongodb::Collection<mongodb::bson::Document>,
    a: &str,
    b: &str,
) -> mongodb::error::Result<()> {
    let mut session = client.start_session().await?;
    session.start_transaction().await?;
    let increment = doc! { "$inc": { "v": 1 } };
    for _ in 0..3 {
        coll.update_one(doc! { "_id": a }, increment.clone())
            .session(&mut session)
            .await?;
    }
    coll.insert_one(doc! { "_id": b, "v": 0 })
        .session(&mut session)
        .await?;
    coll.update_one(doc! { "_id": a }, increment)
        .session(&mut session)
        .await?;
    coll.delete_one(doc! { "_id": b })
        .session(&mut session)
        .await?;
    session.commit_transaction().await
}

/// Several updates to one document, an insert and a delete in one transaction, then a write
/// outside it: every cut between two of these changes resumes at exactly the next one.
#[tokio::test(flavor = "multi_thread")]
async fn every_cut_inside_a_transaction_resumes_at_the_next_change() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_transaction_cuts";
    let coll = client
        .database(database)
        .collection::<mongodb::bson::Document>("docs");
    coll.insert_one(doc! { "_id": "a", "v": 0 }).await.unwrap();
    let config = MongoDbSourceConfig::new(&uri, database, "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(initial_source_start(&ConnectorConfig::new("mongodb-cdc")))
        .await
        .unwrap();

    write_transaction(&client, &coll, "a", "b").await.unwrap();
    coll.insert_one(doc! { "_id": "after" }).await.unwrap();

    let emitted = emit_one_by_one(&mut source, 7).await;
    source.close().await.unwrap();
    assert_every_cut_resumes_at_the_next_change(&uri, database, &emitted).await;
}

/// A transaction larger than one oplog entry is written as several entries; every cut between
/// its changes, those at an entry boundary included, resumes at exactly the next change.
#[tokio::test(flavor = "multi_thread")]
async fn every_cut_inside_a_transaction_of_several_oplog_entries_resumes_at_the_next_change() {
    const DOCUMENTS: i32 = 20;
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_large_transaction_cuts";
    let coll = client
        .database(database)
        .collection::<mongodb::bson::Document>("docs");
    client
        .database(database)
        .create_collection("docs")
        .await
        .unwrap();
    let config = MongoDbSourceConfig::new(&uri, database, "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    source
        .start(initial_source_start(&ConnectorConfig::new("mongodb-cdc")))
        .await
        .unwrap();

    // 20 MiB of inserts: more than one 16 MiB oplog entry holds.
    let payload = "x".repeat(1024 * 1024);
    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    for id in 0..DOCUMENTS {
        coll.insert_one(doc! { "_id": id, "payload": &payload })
            .session(&mut session)
            .await
            .unwrap();
    }
    session.commit_transaction().await.unwrap();
    coll.insert_one(doc! { "_id": "after" }).await.unwrap();
    let session_id = session.id().get("id").expect("session id").clone();
    let entries = client
        .database("local")
        .collection::<mongodb::bson::Document>("oplog.rs")
        .count_documents(doc! { "lsid.id": session_id })
        .await
        .unwrap();
    assert!(entries > 1, "the transaction took {entries} oplog entry");

    let emitted = emit_one_by_one(&mut source, usize::try_from(DOCUMENTS).unwrap() + 1).await;
    source.close().await.unwrap();
    assert_every_cut_resumes_at_the_next_change(&uri, database, &emitted).await;
}

/// The sharded cluster of `tests/docker/mongodb-sharded.sh` on a MongoDB `version`, and the URI of
/// each mongos.
async fn start_sharded_mongo(
    version: &str,
) -> (testcontainers::ContainerAsync<GenericImage>, [String; 2]) {
    const MONGOS_PORTS: [u16; 2] = [27401, 27402];
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/docker/mongodb-sharded.sh");
    let container = GenericImage::new("mongo", version)
        .with_wait_for(testcontainers::core::WaitFor::message_on_stdout(
            "sharded cluster ready",
        ))
        .with_exposed_port(MONGOS_PORTS[0].into())
        .with_exposed_port(MONGOS_PORTS[1].into())
        .with_entrypoint("bash")
        .with_copy_to("/start.sh", script)
        .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
        .with_startup_timeout(Duration::from_secs(120))
        .with_cmd(["/start.sh".to_string(), MONGOS_PORTS[0].to_string()])
        .start()
        .await
        .expect("failed to start the sharded MongoDB container");
    let mut uris = Vec::new();
    for port in MONGOS_PORTS {
        let host_port = container.get_host_port_ipv4(port).await.expect("get port");
        uris.push(format!("mongodb://127.0.0.1:{host_port}/?tls=false"));
    }
    (container, uris.try_into().expect("two mongos"))
}

async fn admin_command(client: &mongodb::Client, command: mongodb::bson::Document) {
    client
        .database("admin")
        .run_command(command.clone())
        .await
        .unwrap_or_else(|error| panic!("{command}: {error}"));
}

/// Move the ids from "m" up of `namespace` to `shard`.
async fn move_upper_ids(client: &mongodb::Client, namespace: &str, shard: &str) {
    admin_command(
        client,
        doc! { "moveChunk": namespace, "find": { "_id": "m" }, "to": shard },
    )
    .await;
}

/// Collection `docs` of `database`, sharded by `_id`: ids below "m" are on sh1, the others on sh2.
async fn sharded_docs(
    client: &mongodb::Client,
    database: &str,
) -> mongodb::Collection<mongodb::bson::Document> {
    let namespace = format!("{database}.docs");
    for command in [
        doc! { "enableSharding": database, "primaryShard": "sh1" },
        doc! { "shardCollection": &namespace, "key": { "_id": 1 } },
        doc! { "split": &namespace, "middle": { "_id": "m" } },
    ] {
        admin_command(client, command).await;
    }
    move_upper_ids(client, &namespace, "sh2").await;
    client.database(database).collection("docs")
}

async fn add_spare_shard(client: &mongodb::Client) {
    admin_command(client, doc! { "addShard": "sh3/127.0.0.1:27041" }).await;
}

/// Run `script` on shard sh1; returns what it printed.
async fn mongosh_on_sh1(
    container: &testcontainers::ContainerAsync<GenericImage>,
    script: &str,
) -> String {
    let mut mongosh = container
        .exec(ExecCommand::new([
            "mongosh",
            "--quiet",
            "mongodb://127.0.0.1:27021,127.0.0.1:27022,127.0.0.1:27023/?replicaSet=sh1",
            "--eval",
            script,
        ]))
        .await
        .expect("run mongosh on sh1");
    let output = String::from_utf8(mongosh.stdout_to_vec().await.unwrap()).unwrap();
    assert_eq!(mongosh.exit_code().await.unwrap(), Some(0), "{output}");
    output
}

/// Make another member of shard sh1 its primary.
async fn step_down_sh1(container: &testcontainers::ContainerAsync<GenericImage>) {
    const STEP_DOWN: &str = r#"
        const before = db.hello().primary;
        db.adminCommand({replSetStepDown: 30, secondaryCatchUpPeriodSecs: 20});
        for (let i = 0; i < 300; i++) {
            const primary = db.hello().primary;
            if (primary && primary !== before) quit(0);
            sleep(100);
        }
        quit(1);"#;
    mongosh_on_sh1(container, STEP_DOWN).await;
}

/// Every cut between the changes of transactions that span two shards resumes, through the other
/// mongos, at exactly the next change, although a shard is added, a chunk moves and a shard elects
/// another primary while the stream is open.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn every_cut_of_a_sharded_change_stream_resumes_at_the_next_change() {
    let (container, [uri, other_uri]) = start_sharded_mongo("8.0").await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_sharded_cuts";
    let coll = sharded_docs(&client, database).await;
    coll.insert_one(doc! { "_id": "a", "v": 0 }).await.unwrap();
    let mut source = start_exact_history(&uri, database, SourcePosition::Initial)
        .await
        .unwrap();
    let opening = source.checkpoint();

    write_transaction(&client, &coll, "a", "x").await.unwrap();
    coll.create_index(IndexModel::builder().keys(doc! { "v": 1 }).build())
        .await
        .unwrap();
    add_spare_shard(&client).await;
    move_upper_ids(&client, &format!("{database}.docs"), "sh3").await;
    write_transaction(&client, &coll, "a", "y").await.unwrap();
    let mut emitted = emit_through_insert(&mut source, &coll, "b").await;

    step_down_sh1(&container).await;
    timeout(Duration::from_secs(60), async {
        while let Err(error) = write_transaction(&client, &coll, "a", "z").await {
            eprintln!("transaction after the election: {error}");
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("sh1 took no transaction after its election");
    emitted.extend(emit_through_insert(&mut source, &coll, "c").await);
    source.close().await.unwrap();
    let document_changes = emitted
        .iter()
        .filter(|change| !change.document_key.is_empty());
    assert_eq!(
        document_changes.count(),
        20,
        "three transactions of six changes and two inserts"
    );
    // Each of the two shards reports the index change, once for both if their times are equal.
    assert!((21..=22).contains(&emitted.len()));

    let status = client
        .database("admin")
        .run_command(doc! { "serverStatus": 1 })
        .await
        .unwrap();
    let two_phase_commits = status
        .get_document("transactions")
        .and_then(|transactions| transactions.get_document("commitTypes"))
        .and_then(|types| types.get_document("twoPhaseCommit"))
        .and_then(|commits| commits.get_i64("successful"))
        .unwrap();
    assert!(
        two_phase_commits >= 3,
        "only {two_phase_commits} transactions spanned two shards"
    );
    assert_every_cut_resumes_at_the_next_change(&other_uri, database, &emitted).await;
    let last = &emitted.last().unwrap().event_id;
    let all: Vec<_> = emitted
        .iter()
        .map(|change| change.event_id.clone())
        .collect();
    assert_eq!(
        event_ids_resumed_through(&other_uri, database, opening, last).await,
        all
    );
}

/// The error that stops `source`.
async fn poll_until_stopped(source: &mut MongoDbCdcSource) -> ConnectorError {
    timeout(Duration::from_secs(120), async {
        loop {
            match source.poll_batch(1).await {
                Ok(_) => sleep(Duration::from_millis(20)).await,
                Err(error) => return error,
            }
        }
    })
    .await
    .expect("the source never stopped")
}

/// A mongos before 8.0 resumes after a shard removal without reporting the changes lost with the
/// shard, so exactly-once is refused there, also before a topology change adds the source.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn exactly_once_is_refused_on_a_sharded_cluster_before_mongodb_8() {
    let (_container, [uri, _]) = start_sharded_mongo("7.0").await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_sharded_version";
    sharded_docs(&client, database).await;
    let config = ConnectorConfig::new("mongodb-cdc");
    let source = || MongoDbCdcSource::new(MongoDbSourceConfig::new(&uri, database, "docs"), None);
    let start =
        |delivery| SourceStart::new(config.clone(), SourcePosition::Initial, delivery).unwrap();

    for error in [
        source()
            .start(start(DeliveryGuarantee::ExactlyOnce))
            .await
            .unwrap_err(),
        source()
            .resolve_initial_position(&config, DeliveryGuarantee::ExactlyOnce)
            .await
            .unwrap_err(),
    ] {
        assert!(error.to_string().contains("needs MongoDB 8.0"), "{error}");
        assert!(!error.is_transient());
    }

    source()
        .resolve_initial_position(&config, DeliveryGuarantee::AtLeastOnce)
        .await
        .unwrap();
    let mut at_least_once = source();
    at_least_once
        .start(start(DeliveryGuarantee::AtLeastOnce))
        .await
        .unwrap();
    at_least_once.close().await.unwrap();
}

/// Resharding gives the collection a new UUID, so the source stops at that event, not at a later
/// restart, even if its own filter does not name the event.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn a_reshard_stops_the_source() {
    let (_container, [uri, _]) = start_sharded_mongo("8.0").await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_reshard";
    let coll = sharded_docs(&client, database).await;
    let mut config = MongoDbSourceConfig::new(&uri, database, "docs");
    config.pipeline = vec![serde_json::json!({ "$match": { "operationType": "insert" } })];
    let mut source = start_exact(config.clone(), SourcePosition::Initial)
        .await
        .unwrap();
    coll.insert_one(doc! { "_id": "a", "v": 0 }).await.unwrap();
    coll.delete_one(doc! { "_id": "a" }).await.unwrap();
    let emitted = emit_through_insert(&mut source, &coll, "b").await;
    assert_eq!(emitted.len(), 2, "the filter hides the delete");

    admin_command(
        &client,
        doc! { "unshardCollection": format!("{database}.docs"), "toShard": "sh1" },
    )
    .await;
    let error = poll_until_stopped(&mut source).await;
    assert!(error.to_string().contains("reshardCollection"), "{error}");
    assert!(!error.is_transient());
    source.close().await.unwrap();

    let position = resume_from(emitted[0].checkpoint.clone());
    let resumed = start_exact(config, position).await;
    let error = resumed.err().expect("a resharded collection");
    assert!(
        error.to_string().contains("collection identity changed"),
        "{error}"
    );
}

/// A stream open while a shard is removed goes on, but a checkpoint from before the removal is
/// refused, since the removed shard may hold changes after it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn a_checkpoint_older_than_a_shard_removal_is_refused() {
    let (_container, [uri, _]) = start_sharded_mongo("8.0").await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_shard_removal";
    let namespace = format!("{database}.docs");
    let coll = sharded_docs(&client, database).await;
    add_spare_shard(&client).await;
    move_upper_ids(&client, &namespace, "sh3").await;
    let mut source = start_exact_history(&uri, database, SourcePosition::Initial)
        .await
        .unwrap();
    coll.insert_many([doc! { "_id": "a" }, doc! { "_id": "x" }])
        .await
        .unwrap();
    let before = emit_one_by_one(&mut source, 2).await;

    move_upper_ids(&client, &namespace, "sh2").await;
    timeout(Duration::from_secs(60), async {
        loop {
            let removal = client
                .database("admin")
                .run_command(doc! { "removeShard": "sh3" })
                .await
                .unwrap();
            if removal.get_str("state") == Ok("completed") {
                break;
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("sh3 was not removed");
    coll.insert_many([doc! { "_id": "b" }, doc! { "_id": "y" }])
        .await
        .unwrap();
    let after = emit_one_by_one(&mut source, 2).await;
    source.close().await.unwrap();

    let position = resume_from(before[1].checkpoint.clone());
    let resumed = start_exact_history(&uri, database, position).await;
    let error = resumed.err().expect("a checkpoint before the removal");
    assert!(error.to_string().contains("shard was removed"), "{error}");
    assert!(!error.is_transient());
    let last = &after[1].event_id;
    assert_eq!(
        event_ids_resumed_through(&uri, database, after[0].checkpoint.clone(), last).await,
        std::slice::from_ref(last)
    );
}

/// A copying source of `mode` over `database.collection`, declaring `v` and `key`, which starts
/// with `_id`.
fn copying_source_config(
    uri: &str,
    database: &str,
    collection: &str,
    mode: SourceOutputMode,
    key: &[(&str, DataType)],
) -> ConnectorConfig {
    let mut config = ConnectorConfig::new("mongodb-cdc");
    for (key, value) in [
        ("connection.uri", uri),
        ("database", database),
        ("collection", collection),
        ("output.mode", &mode.to_string()),
        ("snapshot.mode", "initial"),
    ] {
        config.set(key, value);
    }
    if mode == SourceOutputMode::History {
        return config;
    }
    let is_keyed = mode != SourceOutputMode::Insert;
    let mut fields: Vec<_> = key
        .iter()
        .map(|(name, data_type)| Field::new(*name, data_type.clone(), !is_keyed))
        .collect();
    fields.push(Field::new("v", DataType::Int64, true));
    if mode == SourceOutputMode::Changelog {
        fields.push(Field::new("__weight", DataType::Int64, false));
    }
    if is_keyed {
        let names: Vec<_> = key.iter().map(|(name, _)| *name).collect();
        config.set("full.document.mode", "required");
        config.set("_primary_key_columns", names.join(","));
    }
    config.set(
        "_arrow_schema",
        encode_arrow_schema_ipc(&Schema::new(fields)),
    );
    config
}

/// The `_id` of every row in `batch`, read from the document key of a history row.
fn row_ids(batch: &RecordBatch) -> Vec<String> {
    if batch.column_by_name("document_key").is_none() {
        let ids = string_column(batch, "_id");
        return (0..batch.num_rows())
            .map(|row| ids.value(row).to_string())
            .collect();
    }
    let keys = string_column(batch, "document_key");
    (0..batch.num_rows())
        .map(|row| {
            let key: serde_json::Value = serde_json::from_str(keys.value(row)).unwrap();
            key["_id"].as_str().expect("string _id").to_string()
        })
        .collect()
}

/// Poll `source` into `ids`, read from each batch by `ids_of`, until it emitted `last`.
async fn poll_ids_through(
    source: &mut MongoDbCdcSource,
    ids: &mut Vec<String>,
    last: &str,
    ids_of: fn(&RecordBatch) -> Vec<String>,
) {
    let polled = timeout(Duration::from_secs(60), async {
        while !ids.iter().any(|id| id == last) {
            match source.poll_batch(100).await.unwrap() {
                Some(batch) => ids.extend(ids_of(&batch.records)),
                None => sleep(Duration::from_millis(20)).await,
            }
        }
    })
    .await;
    assert!(polled.is_ok(), "no row of {last} after {ids:?}");
}

/// Creates a collection that keeps the pre-images `changelog` needs.
async fn collection_with_images(
    db: &mongodb::Database,
    name: &str,
) -> mongodb::Collection<mongodb::bson::Document> {
    db.run_command(doc! {
        "create": name,
        "changeStreamPreAndPostImages": { "enabled": true },
    })
    .await
    .unwrap();
    db.collection(name)
}

/// The row ids a copying `mode` source emits when the copy's snapshot time is the commit time
/// of the write before it (`a`), followed by one later write (`b`). Retries on a new collection
/// when another write moved the snapshot time past `a`.
async fn ids_around_a_write_at_the_snapshot_time(
    client: &mongodb::Client,
    uri: &str,
    mode: SourceOutputMode,
) -> Vec<String> {
    let db = client.database("test_snapshot_handoff");
    for attempt in 0..5 {
        let collection = format!("{mode}_{attempt}");
        let coll = collection_with_images(&db, &collection).await;
        let mut session = client.start_session().await.unwrap();
        coll.insert_one(doc! { "_id": "a", "v": 0_i64 })
            .session(&mut session)
            .await
            .unwrap();
        let written_at = session.operation_time().expect("write time");

        let config = copying_source_config(
            uri,
            db.name(),
            &collection,
            mode,
            &[("_id", DataType::Utf8)],
        );
        let mut source = start_copy(
            &config,
            DeliveryGuarantee::BestEffort,
            SourcePosition::Initial,
        )
        .await
        .unwrap();
        let cut = source.checkpoint();
        let written_at = format!("{}.{}", written_at.time, written_at.increment);
        if cut.get_offset("snapshot_at") != Some(written_at.as_str()) {
            source.close().await.unwrap();
            continue;
        }
        source.notify_epoch_committed(1, &cut).await.unwrap();
        let mut ids = Vec::new();
        poll_ids_through(&mut source, &mut ids, "a", row_ids).await;
        coll.insert_one(doc! { "_id": "b", "v": 0_i64 })
            .await
            .unwrap();
        poll_ids_through(&mut source, &mut ids, "b", row_ids).await;
        source.close().await.unwrap();
        return ids;
    }
    panic!("no {mode} snapshot time fell on the write before it");
}

/// The copy at its snapshot time already holds every write committed at that time, so no output
/// mode delivers such a write again from the change stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_at_the_snapshot_time_arrives_once_in_every_output_mode() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    for mode in COPYING_MODES {
        assert_eq!(
            ids_around_a_write_at_the_snapshot_time(&client, &uri, mode).await,
            ["a", "b"],
            "output.mode={mode}"
        );
    }
}

/// MongoDB lets a replacement change an `_id` to an equal number of another type.
#[tokio::test(flavor = "multi_thread")]
async fn a_replacement_that_retypes_the_id_keeps_the_key_of_its_rows() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_retyped_id");
    for (mode, expected) in [
        (
            SourceOutputMode::Document,
            &["+1 3=1", "+1 3=2", "+1 3=3"][..],
        ),
        (
            SourceOutputMode::Changelog,
            &["+1 3=1", "-1 3=1", "+1 3=2", "-1 3=2", "+1 3=3"],
        ),
    ] {
        let collection = mode.to_string();
        let coll = collection_with_images(&db, &collection).await;
        coll.insert_one(doc! { "_id": 3_i32, "v": 1_i64 })
            .await
            .unwrap();
        let key = [("_id", DataType::Int64)];
        let config = copying_source_config(&uri, db.name(), &collection, mode, &key);
        let delivery = DeliveryGuarantee::ExactlyOnce;
        let cut = fresh_cut(&config, delivery).await;

        coll.replace_one(doc! { "_id": 3 }, doc! { "_id": 3_i64, "v": 2_i64 })
            .await
            .unwrap();
        let retyped = coll.find_one(doc! { "_id": 3 }).await.unwrap().unwrap();
        assert_eq!(retyped.get("_id"), Some(&Bson::Int64(3)));
        coll.update_one(doc! { "_id": 3 }, doc! { "$set": { "v": 3_i64 } })
            .await
            .unwrap();

        let mut source = start_copy(&config, delivery, resume_from(cut))
            .await
            .unwrap();
        let emitted = emit_rows_through(&mut source, "+1 3=3").await;
        source.close().await.unwrap();
        assert_eq!(emitted.rows, expected, "output.mode={mode}");
    }
}

/// The snapshot time from which on a snapshot holds the transaction of `session`, read from the
/// oplog of sh1, which took part in it.
async fn commit_timestamp(
    container: &testcontainers::ContainerAsync<GenericImage>,
    session: &mongodb::ClientSession,
) -> String {
    let Some(mongodb::bson::Bson::Binary(id)) = session.id().get("id") else {
        panic!("session id {:?}", session.id());
    };
    let id = id.to_uuid().unwrap();
    let find = format!(
        r#"const oplog = db.getSiblingDB("local").oplog.rs;
        for (let i = 0; i < 200; i++) {{
            const commit = oplog.findOne({{"o.commitTransaction": 1, "lsid.id": UUID("{id}")}});
            if (commit) {{
                const at = commit.o.commitTimestamp;
                print(`${{at.t}}.${{at.i}}`);
                quit(0);
            }}
            sleep(50);
        }}
        quit(1);"#
    );
    mongosh_on_sh1(container, &find).await.trim().to_string()
}

const SHARDED_COPY_DATABASE: &str = "test_sharded_copy";

const COPYING_MODES: [SourceOutputMode; 4] = [
    SourceOutputMode::History,
    SourceOutputMode::Document,
    SourceOutputMode::Changelog,
    SourceOutputMode::Insert,
];

fn simple_collation() -> mongodb::bson::Document {
    doc! { "locale": "simple" }
}

/// A collection of `database` with pre-images, sharded by `r`: values below 500 are on sh1, the
/// others on sh2.
async fn sharded_by_r(
    client: &mongodb::Client,
    database: &str,
    collection: &str,
    collation: mongodb::bson::Document,
) -> mongodb::Collection<mongodb::bson::Document> {
    let namespace = format!("{database}.{collection}");
    let db = client.database(database);
    db.run_command(doc! {
        "create": collection,
        "changeStreamPreAndPostImages": { "enabled": true },
        "collation": collation,
    })
    .await
    .unwrap();
    for command in [
        doc! { "movePrimary": database, "to": "sh1" },
        doc! { "shardCollection": &namespace, "key": { "r": 1 }, "collation": simple_collation() },
        doc! { "split": &namespace, "middle": { "r": 500 } },
        doc! { "moveChunk": &namespace, "find": { "r": 500 }, "to": "sh2" },
    ] {
        admin_command(client, command).await;
    }
    db.collection(collection)
}

/// What a source emits when it is polled one record at a time.
#[derive(Default)]
struct EmittedRows {
    rows: Vec<String>,
    /// Every distinct checkpoint, and how many rows were emitted before it.
    cuts: Vec<(usize, SourceCheckpoint)>,
}

/// `_id`, `v` and the operation or weight of each row, a history row by its document key.
fn describe_rows(batch: &laminar_connectors::connector::SourceBatch) -> Vec<String> {
    let records = &batch.records;
    if records.column_by_name("document_key").is_some() {
        let operations = string_column(records, "operation");
        let keys = string_column(records, "document_key");
        return (0..records.num_rows())
            .map(|row| format!("{} {}", operations.value(row), keys.value(row)))
            .collect();
    }
    let integers = |name| {
        records
            .column_by_name(name)
            .map(|column| column.as_any().downcast_ref::<Int64Array>().unwrap())
    };
    let ids = records.column_by_name("_id").unwrap();
    let versions = integers("v").unwrap();
    let weights = integers("__weight");
    (0..records.num_rows())
        .map(|row| {
            let weight = weights.map_or(1, |weights| weights.value(row));
            let id = array_value_to_string(ids, row).unwrap();
            format!("{weight:+} {id}={}", versions.value(row))
        })
        .collect()
}

async fn emit_rows_through(source: &mut MongoDbCdcSource, last: &str) -> EmittedRows {
    let mut emitted = EmittedRows::default();
    let polled = timeout(Duration::from_secs(60), async {
        while emitted.rows.last().is_none_or(|row| row != last) {
            match source.poll_batch(1).await.unwrap() {
                Some(batch) => emitted.rows.extend(describe_rows(&batch)),
                None => sleep(Duration::from_millis(5)).await,
            }
            let checkpoint = source.checkpoint();
            let is_new = emitted
                .cuts
                .last()
                .is_none_or(|(_, last)| *last != checkpoint);
            if is_new {
                emitted.cuts.push((emitted.rows.len(), checkpoint));
            }
        }
    })
    .await;
    assert!(polled.is_ok(), "no {last} after {:?}", emitted.rows);
    emitted
}

async fn start_copy(
    config: &ConnectorConfig,
    delivery: DeliveryGuarantee,
    position: SourcePosition,
) -> Result<MongoDbCdcSource, ConnectorError> {
    let parsed = MongoDbSourceConfig::from_config(config)?;
    let mut source = MongoDbCdcSource::new(parsed, None);
    source
        .start(SourceStart::new(config.clone(), position, delivery)?)
        .await?;
    Ok(source)
}

/// The checkpoint of a source that chose its snapshot time and copied nothing yet.
async fn fresh_cut(config: &ConnectorConfig, delivery: DeliveryGuarantee) -> SourceCheckpoint {
    let mut source = start_copy(config, delivery, SourcePosition::Initial)
        .await
        .unwrap();
    let cut = source.checkpoint();
    source.close().await.unwrap();
    cut
}

fn history_key(r: i32, id: impl Into<Bson>) -> String {
    Bson::from(doc! { "r": r, "_id": id })
        .into_canonical_extjson()
        .to_string()
}

fn decimal_eight() -> Bson {
    Bson::Decimal128("8.0".parse().unwrap())
}

/// The rows of [`check_copy_beside_a_transaction`]'s copy, which holds the transaction's result.
fn copied_rows(mode: SourceOutputMode) -> Vec<String> {
    let mut rows = Vec::new();
    if mode == SourceOutputMode::History {
        rows.push(format!("snapshot {}", history_key(8, 8)));
    }
    rows.extend(
        [
            ("added", 601, 1),
            ("kept", 2, 0),
            ("moved", 700, 1),
            ("rekeyed", 4, 0),
            ("twice", 600, 2),
        ]
        .map(|(id, r, v)| match mode {
            SourceOutputMode::History => format!("snapshot {}", history_key(r, id)),
            _ => format!("+1 {id}={v}"),
        }),
    );
    rows
}

/// The rows of the changes made after that copy's snapshot time.
fn streamed_rows(mode: SourceOutputMode) -> Vec<String> {
    let rows: &[&str] = match mode {
        SourceOutputMode::History => {
            return [
                ("update", history_key(4, "rekeyed")),
                ("update", history_key(40, "rekeyed")),
                ("replace", history_key(8, 8)),
                ("update", history_key(8, decimal_eight())),
                ("update", history_key(700, "moved")),
                ("insert", history_key(6, "later")),
                ("insert", history_key(602, "later2")),
                ("insert", history_key(7, "z")),
            ]
            .map(|(operation, key)| format!("{operation} {key}"))
            .into();
        }
        SourceOutputMode::Document => &[
            "+1 kept=1",
            "+1 moved=3",
            "+1 later=3",
            "+1 later2=3",
            "+1 z=4",
        ],
        SourceOutputMode::Changelog => &[
            "-1 kept=0",
            "+1 kept=1",
            "-1 moved=1",
            "+1 moved=3",
            "+1 later=3",
            "+1 later2=3",
            "+1 z=4",
        ],
        SourceOutputMode::Insert => &["+1 later=3", "+1 later2=3", "+1 z=4"],
    };
    rows.iter().map(ToString::to_string).collect()
}

/// Copy a collection at the commit timestamp of a transaction that spans both shards. The change
/// stream repeats that transaction after the copy, together with changes made while the copy ran.
async fn check_copy_beside_a_transaction(
    session: &mut mongodb::ClientSession,
    container: &testcontainers::ContainerAsync<GenericImage>,
    uris: &[String; 2],
    mode: SourceOutputMode,
    delivery: DeliveryGuarantee,
) {
    let database = SHARDED_COPY_DATABASE;
    let collection = mode.to_string();
    let coll = session
        .client()
        .database(database)
        .collection::<mongodb::bson::Document>(&collection);
    coll.insert_many([
        doc! { "_id": "deleted", "r": 1, "v": 0_i64 },
        doc! { "_id": "kept", "r": 2, "v": 0_i64 },
        doc! { "_id": "moved", "r": 3, "v": 0_i64 },
        doc! { "_id": "rekeyed", "r": 4, "v": 0_i64 },
        doc! { "_id": "twice", "r": 600, "v": 0_i64 },
    ])
    .await
    .unwrap();
    let is_history = mode == SourceOutputMode::History;
    if is_history {
        coll.insert_one(doc! { "_id": 8, "r": 8, "v": 0_i64 })
            .await
            .unwrap();
    }

    session.start_transaction().await.unwrap();
    coll.insert_one(doc! { "_id": "gone", "r": 5, "v": 1_i64 })
        .session(&mut *session)
        .await
        .unwrap();
    coll.insert_one(doc! { "_id": "added", "r": 601, "v": 1_i64 })
        .session(&mut *session)
        .await
        .unwrap();
    for id in ["gone", "deleted"] {
        coll.delete_one(doc! { "_id": id })
            .session(&mut *session)
            .await
            .unwrap();
    }
    for (id, r, set) in [
        ("moved", 3, doc! { "r": 700, "v": 1_i64 }),
        ("twice", 600, doc! { "v": 1_i64 }),
        ("twice", 600, doc! { "v": 2_i64 }),
    ] {
        coll.update_one(doc! { "_id": id, "r": r }, doc! { "$set": set })
            .session(&mut *session)
            .await
            .unwrap();
    }
    session.commit_transaction().await.unwrap();
    let committed_at = commit_timestamp(container, session).await;

    // The copy at that commit timestamp must not hide these later changes. A changed shard key
    // stops the projected modes.
    if is_history {
        coll.update_one(
            doc! { "_id": "rekeyed", "r": 4 },
            doc! { "$set": { "r": 40 } },
        )
        .await
        .unwrap();
        // The server takes an equal number of another type for the same `_id`.
        coll.replace_one(
            doc! { "_id": 8, "r": 8 },
            doc! { "_id": decimal_eight(), "r": 8, "v": 1_i64 },
        )
        .await
        .unwrap();
    } else if mode != SourceOutputMode::Insert {
        // An equal number of another type is the same shard key too.
        coll.update_one(
            doc! { "_id": "kept", "r": 2 },
            doc! { "$set": { "r": 2_i64, "v": 1_i64 } },
        )
        .await
        .unwrap();
    }
    session.start_transaction().await.unwrap();
    if is_history {
        for (id, r) in [("rekeyed".into(), 40), (decimal_eight(), 8)] {
            coll.update_one(doc! { "_id": id, "r": r }, doc! { "$set": { "v": 3_i64 } })
                .session(&mut *session)
                .await
                .unwrap();
        }
    }
    if mode != SourceOutputMode::Insert {
        coll.update_one(
            doc! { "_id": "moved", "r": 700 },
            doc! { "$set": { "v": 3_i64 } },
        )
        .session(&mut *session)
        .await
        .unwrap();
    }
    coll.insert_one(doc! { "_id": "later", "r": 6, "v": 3_i64 })
        .session(&mut *session)
        .await
        .unwrap();
    coll.insert_one(doc! { "_id": "later2", "r": 602, "v": 3_i64 })
        .session(&mut *session)
        .await
        .unwrap();
    session.commit_transaction().await.unwrap();

    let mut config = copying_source_config(
        &uris[0],
        database,
        &collection,
        mode,
        &[("_id", DataType::Utf8), ("r", DataType::Int64)],
    );
    let mut cut = fresh_cut(&config, delivery).await;
    cut.set_offset("snapshot_at", committed_at);
    coll.insert_one(doc! { "_id": "z", "r": 7, "v": 4_i64 })
        .await
        .unwrap();
    let copied = copied_rows(mode);
    let expected = [copied.clone(), streamed_rows(mode)].concat();
    let last = expected.last().unwrap().clone();

    let mut source = start_copy(&config, delivery, resume_from(cut))
        .await
        .unwrap();
    let emitted = emit_rows_through(&mut source, &last).await;
    source.close().await.unwrap();
    // The shards' parts of one transaction may arrive in either order.
    let sorted = |rows: &[String]| {
        let mut rows = rows.to_vec();
        rows.sort();
        rows
    };
    assert_eq!(emitted.rows[..copied.len()], copied, "{mode}");
    assert_eq!(sorted(&emitted.rows), sorted(&expected), "{mode}");
    let carrying = emitted
        .cuts
        .iter()
        .filter(|(_, cut)| cut.get_offset("copied_transactions").is_some());
    assert!(carrying.count() >= 3, "{mode}");

    config.set("connection.uri", &uris[1]);
    let config = &config;
    let rows = &emitted.rows;
    futures_util::stream::iter(&emitted.cuts[..emitted.cuts.len() - 1])
        .for_each_concurrent(8, |(count, cut)| {
            let last = last.clone();
            async move {
                let mut source = start_copy(config, delivery, resume_from(cut.clone()))
                    .await
                    .unwrap();
                let resumed = emit_rows_through(&mut source, &last).await;
                source.close().await.unwrap();
                assert_eq!(resumed.rows, rows[*count..], "{mode} resumed at {cut:?}");
            }
        })
        .await;
}

async fn check_sharded_copies(version: &str, delivery: DeliveryGuarantee) {
    let (container, uris) = start_sharded_mongo(version).await;
    let client = mongodb::Client::with_uri_str(&uris[0]).await.unwrap();
    let mut sessions = Vec::new();
    for mode in COPYING_MODES {
        sharded_by_r(
            &client,
            SHARDED_COPY_DATABASE,
            &mode.to_string(),
            simple_collation(),
        )
        .await;
        sessions.push((mode, client.start_session().await.unwrap()));
    }
    futures_util::stream::iter(sessions)
        .for_each_concurrent(None, |(mode, mut session)| {
            let (container, uris) = (&container, &uris);
            async move {
                check_copy_beside_a_transaction(&mut session, container, uris, mode, delivery)
                    .await;
            }
        })
        .await;
}

/// The copy of a sharded collection holds a transaction that the change stream delivers after it.
/// No output mode emits its changes twice, from any cut, and none loses a change made after the
/// snapshot time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn a_sharded_copy_and_the_change_stream_deliver_a_transaction_once() {
    check_sharded_copies("8.0", DeliveryGuarantee::ExactlyOnce).await;
}

/// The oldest supported version, where only at-least-once is admitted.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn a_sharded_copy_and_the_change_stream_deliver_a_transaction_once_on_mongodb_6() {
    check_sharded_copies("6.0", DeliveryGuarantee::AtLeastOnce).await;
}

/// A copy that starts from `cut` stops the source for good with an error that says `needle`.
async fn assert_copy_stops(config: &ConnectorConfig, cut: SourceCheckpoint, needle: &str) {
    let mut source = start_copy(config, DeliveryGuarantee::ExactlyOnce, resume_from(cut))
        .await
        .unwrap();
    let error = poll_until_stopped(&mut source).await;
    assert!(error.to_string().contains(needle), "{error}");
    assert!(!error.is_transient());
    source.close().await.unwrap();
}

/// The source refuses to copy a sharded collection whose copy could lose or repeat a document.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded cluster of eight processes"]
async fn a_sharded_copy_that_cannot_be_exact_stops_the_source() {
    let (_container, [uri, _]) = start_sharded_mongo("8.0").await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = "test_refused_copy";
    let delivery = DeliveryGuarantee::ExactlyOnce;
    let config = |collection| {
        copying_source_config(&uri, database, collection, SourceOutputMode::History, &[])
    };

    let coll = sharded_by_r(&client, database, "equal_ids", simple_collation()).await;
    coll.insert_many([
        doc! { "_id": { "n": 1 }, "r": 1 },
        doc! { "_id": { "n": 2 }, "r": 2 },
        doc! { "_id": { "n": "2.0".parse::<Decimal128>().unwrap() }, "r": 600 },
    ])
    .await
    .unwrap();
    let equal_ids = config("equal_ids");
    let cut = fresh_cut(&equal_ids, delivery).await;
    let mut after_first = cut.clone();
    after_first.set_offset("snapshot_after_key", r#"{"n":{"$numberInt":"2"}}"#);
    for cut in [cut, after_first] {
        assert_copy_stops(&equal_ids, cut, "two documents with _id").await;
    }

    let ignore_case = doc! { "locale": "en", "strength": 2 };
    let coll = sharded_by_r(&client, database, "equal_strings", ignore_case).await;
    coll.insert_many([doc! { "_id": "k", "r": 1 }, doc! { "_id": "K", "r": 600 }])
        .await
        .unwrap();
    let equal_strings = config("equal_strings");
    let mut after_first = fresh_cut(&equal_strings, delivery).await;
    after_first.set_offset("snapshot_after_key", r#""k""#);
    assert_copy_stops(&equal_strings, after_first, "two documents with _id").await;

    let coll = sharded_by_r(&client, database, "refined", simple_collation()).await;
    coll.create_index(IndexModel::builder().keys(doc! { "r": 1, "s": 1 }).build())
        .await
        .unwrap();
    let refined = config("refined");
    let cut = fresh_cut(&refined, delivery).await;
    admin_command(
        &client,
        doc! {
            "refineCollectionShardKey": format!("{database}.refined"),
            "key": { "r": 1, "s": 1 },
        },
    )
    .await;
    assert_copy_stops(&refined, cut, "shard key changed").await;

    client
        .database(database)
        .create_collection("no_images")
        .await
        .unwrap();
    let started = start_copy(&config("no_images"), delivery, SourcePosition::Initial).await;
    let error = started.err().expect("a copy without pre-images");
    assert!(
        error.to_string().contains("changeStreamPreAndPostImages"),
        "{error}"
    );
    assert!(!error.is_transient());
}

// ── Sink Tests ──

#[tokio::test(flavor = "multi_thread")]
async fn sink_insert() {
    let (_container, uri) = start_mongo().await;

    let mut config = MongoDbSinkConfig::new(&uri, "test_sink_insert", "out");
    config.auto_create = true;
    let mut sink = MongoDbSink::new(sink_test_schema(), config, None);
    let connector_config = ConnectorConfig::new("mongodb-sink");
    sink.open(&connector_config).await.unwrap();

    let batch = make_batch(
        &["1", "2", "3"],
        &["Alice", "Bob", "Charlie"],
        &[10, 20, 30],
    );

    sink.write_batch(&batch).await.unwrap();
    sink.flush().await.unwrap();

    // Verify documents were written.
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client
        .database("test_sink_insert")
        .collection::<mongodb::bson::Document>("out");
    let count = coll.count_documents(doc! {}).await.unwrap();
    assert_eq!(count, 3);

    sink.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn sink_upsert() {
    let (_container, uri) = start_mongo().await;

    let mut config = MongoDbSinkConfig::new(&uri, "test_sink_upsert", "out");
    config.auto_create = true;
    config.write_mode = WriteMode::Upsert {
        key_fields: vec!["_id".to_string()],
    };
    let mut sink = MongoDbSink::new(sink_test_schema(), config, None);
    let connector_config = ConnectorConfig::new("mongodb-sink");
    sink.open(&connector_config).await.unwrap();

    // Insert initial docs.
    let batch1 = make_batch(&["1", "2"], &["Alice", "Bob"], &[10, 20]);
    sink.write_batch(&batch1).await.unwrap();
    sink.flush().await.unwrap();

    // Upsert with updated values.
    let batch2 = make_batch(&["1", "2"], &["Alice_v2", "Bob_v2"], &[100, 200]);
    sink.write_batch(&batch2).await.unwrap();
    sink.flush().await.unwrap();

    // Verify: only 2 documents, with latest values.
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client
        .database("test_sink_upsert")
        .collection::<mongodb::bson::Document>("out");
    let count = coll.count_documents(doc! {}).await.unwrap();
    assert_eq!(count, 2);

    sink.close().await.unwrap();
}

/// A list of booleans takes a bit per item in Arrow and a whole BSON value in a document.
#[tokio::test(flavor = "multi_thread")]
async fn rows_too_large_for_one_bulk_write_are_written_in_several() {
    let (_container, uri) = start_mongo().await;
    let items = 150_000;
    let mut flags = ListBuilder::new(BooleanBuilder::new());
    for _ in 0..6 {
        flags.values().append_n(items, true);
        flags.append(true);
    }
    let batch = RecordBatch::try_from_iter([
        (
            "_id",
            Arc::new(Int64Array::from_iter_values(0..6)) as ArrayRef,
        ),
        ("flags", Arc::new(flags.finish()) as ArrayRef),
    ])
    .unwrap();

    let mut config = MongoDbSinkConfig::new(&uri, "test_sink_split", "out");
    config.auto_create = true;
    let registry = prometheus::Registry::new();
    let mut sink = MongoDbSink::new(batch.schema(), config, Some(&registry));
    sink.open(&ConnectorConfig::new("mongodb-sink"))
        .await
        .unwrap();
    sink.write_batch(&batch).await.unwrap();
    sink.flush().await.unwrap();
    sink.close().await.unwrap();

    let whole = mongodb::Client::with_uri_str(&uri)
        .await
        .unwrap()
        .database("test_sink_split")
        .collection::<mongodb::bson::Document>("out")
        .count_documents(doc! {"flags": {"$size": i64::try_from(items).unwrap()}})
        .await
        .unwrap();
    assert_eq!(whole, 6);
    let bulk_writes = registry
        .gather()
        .iter()
        .find(|family| family.name() == "mongodb_sink_bulk_writes_total")
        .map(|family| family.get_metric()[0].get_counter().value());
    assert!(bulk_writes > Some(1.0), "{bulk_writes:?}");
}

/// A Z-set (`__weight`) changelog from an incremental MV is collapsed per key before the upsert:
/// retract+insert nets to a `replace_one`, and a key with only net-negative weight becomes a
/// `delete_one` (tombstone).
#[tokio::test(flavor = "multi_thread")]
async fn sink_upsert_collapses_zset_changelog() {
    fn changelog(ids: &[&str], names: &[&str], values: &[i64], weights: &[i64]) -> RecordBatch {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_id", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("value", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("__weight", arrow_schema::DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(ids.to_vec())),
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
                Arc::new(Int64Array::from(weights.to_vec())),
            ],
        )
        .unwrap()
    }

    let (_container, uri) = start_mongo().await;
    let mut config = MongoDbSinkConfig::new(&uri, "test_sink_zset", "out");
    config.auto_create = true;
    config.write_mode = WriteMode::Upsert {
        key_fields: vec!["_id".to_string()],
    };
    // Build with the changelog schema so write_batch accepts `__weight`; the collapse strips it.
    let schema = changelog(&["x"], &["x"], &[0], &[1]).schema();
    let mut sink = MongoDbSink::new(schema, config, None);
    sink.open(&ConnectorConfig::new("mongodb-sink"))
        .await
        .unwrap();

    // Epoch 1: three groups appear.
    sink.write_batch(&changelog(
        &["1", "2", "3"],
        &["Alice", "Bob", "Carol"],
        &[10, 20, 30],
        &[1, 1, 1],
    ))
    .await
    .unwrap();
    sink.flush().await.unwrap();

    // Epoch 2: _id=1 updates (retract 10, insert 15); _id=3 is removed (retract only).
    sink.write_batch(&changelog(
        &["1", "1", "3"],
        &["Alice", "Alice", "Carol"],
        &[10, 15, 30],
        &[-1, 1, -1],
    ))
    .await
    .unwrap();
    sink.flush().await.unwrap();

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client
        .database("test_sink_zset")
        .collection::<mongodb::bson::Document>("out");
    let count = coll.count_documents(doc! {}).await.unwrap();
    assert_eq!(
        count, 2,
        "_id=3 deleted, _id=1 updated in place, _id=2 kept"
    );
    let d1 = coll
        .find_one(doc! {"_id": "1"})
        .await
        .unwrap()
        .expect("_id=1 present");
    assert_eq!(
        d1.get_i64("value").unwrap(),
        15,
        "_id=1 collapsed to its latest value 15"
    );
    assert!(
        coll.find_one(doc! {"_id": "3"}).await.unwrap().is_none(),
        "_id=3 tombstoned"
    );

    sink.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn timeseries_source_guard() {
    let (_container, uri) = start_mongo().await;

    // Create a time series collection.
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_ts_guard");
    db.run_command(doc! {
        "create": "metrics",
        "timeseries": {
            "timeField": "ts",
            "metaField": "sensor",
            "granularity": "seconds",
        }
    })
    .await
    .unwrap();

    // Attempt to open a CDC source on the time series collection.
    let config = MongoDbSourceConfig::new(&uri, "test_ts_guard", "metrics");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let result = source.start(initial_source_start(&connector_config)).await;

    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("time series"),
        "expected time series error, got: {err_msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn standard_sink_rejects_existing_timeseries_collection() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_standard_ts_guard");
    db.run_command(doc! {
        "create": "metrics",
        "timeseries": { "timeField": "ts" }
    })
    .await
    .unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        false,
    )]));
    let config = MongoDbSinkConfig::new(&uri, "test_standard_ts_guard", "metrics");
    let mut sink = MongoDbSink::new(schema, config, None);
    let error = sink
        .open(&ConnectorConfig::new("mongodb-sink"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Timeseries"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn timeseries_insert() {
    let (_container, uri) = start_mongo().await;

    let ts_config = TimeSeriesConfig {
        time_field: "ts".to_string(),
        meta_field: Some("sensor".to_string()),
        granularity: TimeSeriesGranularity::Minutes,
        expire_after_seconds: None,
    };

    let mut config = MongoDbSinkConfig::new(&uri, "test_ts_insert", "metrics");
    config.collection_kind = CollectionKind::TimeSeries(ts_config);
    config.write_mode = WriteMode::Insert;

    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("sensor", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let mut sink = MongoDbSink::new(Arc::clone(&schema), config, None);
    let connector_config = ConnectorConfig::new("mongodb-sink");
    sink.open(&connector_config).await.unwrap();

    let timestamps: Vec<i64> = (0..20).map(|i| 1_704_067_200_000 + i * 60_000).collect();
    let sensors = vec!["sensor_1"; 20];
    let values: Vec<i64> = (0..20).map(|i| i * 10).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(TimestampMillisecondArray::from(timestamps)),
            Arc::new(StringArray::from(sensors)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap();
    sink.write_batch(&batch).await.unwrap();
    sink.flush().await.unwrap();

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client
        .database("test_ts_insert")
        .collection::<mongodb::bson::Document>("metrics");

    let count = coll.count_documents(doc! {}).await.unwrap();
    assert_eq!(count, 20);
    let first = coll
        .find_one(doc! { "value": 0_i64 })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        first.get_datetime("ts").unwrap().timestamp_millis(),
        1_704_067_200_000
    );

    sink.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn timeseries_bucket_uuid_fences_recreated_collection() {
    let (_container, uri) = start_mongo().await;
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let database = client.database("test_ts_identity");
    let create = doc! { "create": "metrics", "timeseries": { "timeField": "ts" } };
    database.run_command(create.clone()).await.unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        false,
    )]));
    let mut config = ConnectorConfig::new("mongodb-sink");
    config.set("connection.uri", &uri);
    config.set("database", database.name());
    config.set("collection", "metrics");
    config.set("timeseries.time_field", "ts");
    config.set("_arrow_schema", encode_arrow_schema_ipc(&schema));
    let parsed = MongoDbSinkConfig::from_config(&config).unwrap();
    let mut sink = MongoDbSink::new(Arc::clone(&schema), parsed.clone(), None);
    let binding = sink
        .resolve_schema(&config, Arc::clone(&schema))
        .await
        .unwrap();
    let identity = &binding.value.as_ref().unwrap().identity;
    assert_eq!(identity["bucket_collection"], "system.buckets.metrics");
    assert_eq!(
        identity["collection_uuid"],
        collection_uuid(&database, "system.buckets.metrics").await
    );
    config.set_schema_binding(binding).unwrap();
    sink.open(&config).await.unwrap();
    sink.close().await.unwrap();

    database
        .collection::<mongodb::bson::Document>("metrics")
        .drop()
        .await
        .unwrap();
    database.run_command(create).await.unwrap();
    let mut recovered = MongoDbSink::new(schema, parsed, None);
    let error = recovered.open(&config).await.unwrap_err();
    assert!(matches!(
        error,
        laminar_connectors::error::ConnectorError::SchemaMismatch(_)
    ));
}

// ── Update / Replace / Delete Source Tests ──

#[tokio::test(flavor = "multi_thread")]
async fn update_delta_mode() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_update_delta");
    let coll = db.collection::<mongodb::bson::Document>("docs");

    // Insert a seed document.
    coll.insert_one(doc! { "_id": "u1", "name": "Alice", "age": 30 })
        .await
        .unwrap();

    // Open change stream in Delta mode (default).
    let config = MongoDbSourceConfig::new(&uri, "test_update_delta", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    // Update a field.
    coll.update_one(doc! { "_id": "u1" }, doc! { "$set": { "age": 31 } })
        .await
        .unwrap();

    let mut found_update = false;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            // Check for an update event with update_description populated.
            let op_col = batch
                .records
                .column_by_name("operation")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if op_col.value(i) == "update" {
                    // In delta mode, full_document should be null.
                    let fd_col = batch
                        .records
                        .column_by_name("full_document")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    let ud_col = batch
                        .records
                        .column_by_name("update_description")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    assert!(
                        fd_col.is_null(i),
                        "fullDocument should be null in delta mode"
                    );
                    assert!(!ud_col.is_null(i), "updateDescription should be populated");
                    found_update = true;
                }
            }
            if found_update {
                break;
            }
        }
    }

    assert!(found_update, "expected an update event in delta mode");
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn required_post_image_mode_checks_admission_and_emits_post_image() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_required_post_image");
    let admin = client.database("admin");
    let coll = db.collection::<mongodb::bson::Document>("docs");

    coll.insert_one(doc! { "_id": "u2", "name": "Bob" })
        .await
        .unwrap();

    let mut config = MongoDbSourceConfig::new(&uri, "test_required_post_image", "docs");
    config.full_document_mode = FullDocumentMode::RequirePostImage;
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    let failpoint_before = block_next_aggregate(&admin, 10_000).await;
    let error = source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap_err();
    assert!(!error.is_transient());
    assert!(
        error.to_string().contains("changeStreamPreAndPostImages"),
        "{error}"
    );
    assert_eq!(
        disable_fail_command(&admin).await,
        failpoint_before,
        "required post-image admission must reject before aggregate"
    );

    db.run_command(doc! {
        "collMod": "docs",
        "changeStreamPreAndPostImages": { "enabled": true },
    })
    .await
    .unwrap();
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    coll.update_one(doc! { "_id": "u2" }, doc! { "$set": { "name": "Bob_v2" } })
        .await
        .unwrap();

    let mut found_update = false;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            let op_col = batch
                .records
                .column_by_name("operation")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if op_col.value(i) == "update" {
                    let fd_col = batch
                        .records
                        .column_by_name("full_document")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    assert!(
                        !fd_col.is_null(i),
                        "fullDocument should be present in required post-image mode"
                    );
                    found_update = true;
                }
            }
            if found_update {
                break;
            }
        }
    }

    assert!(found_update, "expected an update event with fullDocument");
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn replace_cdc() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_replace_cdc");
    let coll = db.collection::<mongodb::bson::Document>("docs");

    coll.insert_one(doc! { "_id": "r1", "name": "Carol" })
        .await
        .unwrap();

    let config = MongoDbSourceConfig::new(&uri, "test_replace_cdc", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    // Replace the entire document.
    coll.replace_one(
        doc! { "_id": "r1" },
        doc! { "_id": "r1", "name": "Carol_replaced", "extra": true },
    )
    .await
    .unwrap();

    let mut found_replace = false;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            let op_col = batch
                .records
                .column_by_name("operation")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if op_col.value(i) == "replace" {
                    found_replace = true;
                }
            }
            if found_replace {
                break;
            }
        }
    }

    assert!(found_replace, "expected a replace event");
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_cdc() {
    let (_container, uri) = start_mongo().await;

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let db = client.database("test_delete_cdc");
    let coll = db.collection::<mongodb::bson::Document>("docs");

    coll.insert_one(doc! { "_id": "d1", "name": "Dave" })
        .await
        .unwrap();

    let config = MongoDbSourceConfig::new(&uri, "test_delete_cdc", "docs");
    let mut source = MongoDbCdcSource::new(config, None);
    let connector_config = ConnectorConfig::new("mongodb-cdc");
    source
        .start(initial_source_start(&connector_config))
        .await
        .unwrap();
    coll.delete_one(doc! { "_id": "d1" }).await.unwrap();

    let mut found_delete = false;
    for _ in 0..20 {
        sleep(Duration::from_millis(200)).await;
        if let Some(batch) = source.poll_batch(100).await.unwrap() {
            let op_col = batch
                .records
                .column_by_name("operation")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                if op_col.value(i) == "delete" {
                    found_delete = true;
                }
            }
            if found_delete {
                break;
            }
        }
    }

    assert!(found_delete, "expected a delete event");
    source.close().await.unwrap();
}

// ── CDC Replay Sink Test ──

#[tokio::test(flavor = "multi_thread")]
async fn sink_cdc_replay() {
    let (_container, uri) = start_mongo().await;
    let schema = laminar_connectors::mongodb::mongodb_history_schema();

    let mut config = MongoDbSinkConfig::new(&uri, "test_cdc_replay", "replay_out");
    config.auto_create = true;
    config.write_mode = WriteMode::CdcReplay;
    let mut sink = MongoDbSink::new(schema.clone(), config, None);
    let connector_config = ConnectorConfig::new("mongodb-sink");
    sink.open(&connector_config).await.unwrap();

    let history = |rows: &[(&str, &str, Option<&str>)]| {
        use arrow_array::builder::{
            Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
        };
        let mut text: Vec<StringBuilder> = (0..12).map(|_| StringBuilder::new()).collect();
        let mut version = Int32Builder::new();
        let mut seconds = Int64Builder::new();
        let mut increment = Int64Builder::new();
        let mut wall = TimestampMicrosecondBuilder::new();
        let mut txn = Int64Builder::new();
        for (index, (operation, key, document)) in rows.iter().enumerate() {
            text[0].append_value(format!("event-{index}"));
            text[1].append_value(*operation);
            text[2].append_value("test_cdc_replay");
            text[3].append_value("replay_out");
            text[4].append_value("123e4567-e89b-12d3-a456-426614174000");
            text[5].append_value(*key);
            text[6].append_option(*document);
            text[7].append_null();
            text[8].append_null();
            text[9].append_value(format!(r#"{{"_data":"{index}"}}"#));
            text[10].append_null();
            text[11].append_null();
            version.append_value(1);
            seconds.append_value(1);
            increment.append_value(index as i64);
            wall.append_null();
            txn.append_null();
        }
        let mut text = text.into_iter().map(|mut builder| builder.finish());
        let mut next = || Arc::new(text.next().unwrap()) as arrow_array::ArrayRef;
        let columns: Vec<arrow_array::ArrayRef> = vec![
            next(),
            Arc::new(version.finish()),
            next(),
            next(),
            next(),
            next(),
            next(),
            next(),
            next(),
            next(),
            next(),
            Arc::new(seconds.finish()),
            Arc::new(increment.finish()),
            Arc::new(wall.finish()),
            Arc::new(txn.finish()),
            next(),
            next(),
        ];
        RecordBatch::try_new(schema.clone(), columns).unwrap()
    };

    sink.write_batch(&history(&[
        (
            "insert",
            r#"{"_id":"c1"}"#,
            Some(r#"{"_id":"c1","val":{"$numberLong":"1"}}"#),
        ),
        (
            "insert",
            r#"{"_id":"c2"}"#,
            Some(r#"{"_id":"c2","val":{"$numberLong":"1"}}"#),
        ),
    ]))
    .await
    .unwrap();
    sink.flush().await.unwrap();
    sink.write_batch(&history(&[("delete", r#"{"_id":"c1"}"#, None)]))
        .await
        .unwrap();
    sink.flush().await.unwrap();
    let key = |id: Bson| {
        Bson::from(doc! { "_id": id })
            .into_canonical_extjson()
            .to_string()
    };
    let (old, new) = (key(3_i32.into()), key(3_i64.into()));
    sink.write_batch(&history(&[
        ("insert", &old, Some(&old)),
        ("replace", &old, Some(&new)),
        // No such document: the replacement inserts it.
        ("replace", &key(4_i32.into()), Some(&key(4_i64.into()))),
    ]))
    .await
    .unwrap();
    sink.flush().await.unwrap();

    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    let coll = client
        .database("test_cdc_replay")
        .collection::<mongodb::bson::Document>("replay_out");
    let remaining: Vec<_> = coll
        .find(doc! {})
        .sort(doc! { "_id": 1 })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        remaining,
        [
            doc! { "_id": 3_i64 },
            doc! { "_id": 4_i64 },
            doc! { "_id": "c2", "val": 1_i64 },
        ]
    );

    sink.close().await.unwrap();
}

/// A collection that several cluster nodes upsert by key must keep one document per key: a
/// unique index on exactly the key fields, and the simple collation.
#[tokio::test(flavor = "multi_thread")]
async fn sink_shared_by_key_requires_one_document_per_key() {
    async fn open_shared(uri: &str, collection: &str) -> Result<(), String> {
        let mut config = MongoDbSinkConfig::new(uri, "test_shared_by_key", collection);
        config.auto_create = true;
        config.write_mode = WriteMode::Upsert {
            key_fields: vec!["name".to_string()],
        };
        let mut sink = MongoDbSink::new(sink_test_schema(), config, None);
        sink.share_destination_by_key(destination_writer(1));
        let opened = sink
            .open(&ConnectorConfig::new("mongodb-sink"))
            .await
            .map_err(|error| error.to_string());
        if opened.is_ok() {
            sink.close().await.unwrap();
        }
        opened
    }

    let (_container, uri) = start_mongo().await;
    let database = mongodb::Client::with_uri_str(&uri)
        .await
        .unwrap()
        .database("test_shared_by_key");
    let unique_name = || {
        IndexModel::builder()
            .keys(doc! { "name": 1 })
            .options(IndexOptions::builder().unique(true).build())
            .build()
    };

    let error = open_shared(&uri, "plain").await.unwrap_err();
    assert!(error.contains("no unique index"), "{error}");
    database
        .collection::<mongodb::bson::Document>("plain")
        .create_index(unique_name())
        .await
        .unwrap();
    open_shared(&uri, "plain").await.unwrap();

    database
        .create_collection("folded")
        .collation(
            mongodb::options::Collation::builder()
                .locale("en")
                .strength(mongodb::options::CollationStrength::Secondary)
                .build(),
        )
        .await
        .unwrap();
    database
        .collection::<mongodb::bson::Document>("folded")
        .create_index(unique_name())
        .await
        .unwrap();
    let error = open_shared(&uri, "folded").await.unwrap_err();
    assert!(error.contains("collation is not simple"), "{error}");
}

fn destination_writer(node_id: u64) -> laminar_connectors::connector::DestinationWriter {
    laminar_connectors::connector::DestinationWriter {
        sink_id: "orders".into(),
        process: laminar_core::checkpoint::CheckpointParticipant {
            node_id,
            boot_incarnation: uuid::Uuid::from_u128(u128::from(node_id)),
        },
    }
}
