use arrow_array::{Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use mongodb::bson::{doc, oid::ObjectId, Document, RawDocumentBuf};

use super::admission::{await_mongo_reader_ready, source_client_options};
use super::buffering::{buffered_retained_bytes, ChangeRecord, SnapshotRecord};
use super::checkpoint::{
    canonical_resume_token, encode_checkpoint, mongodb_stream_identity, parse_deployment_identity,
    set_emitted_offsets, COPIED_TRANSACTIONS_OFFSET, RESUME_TOKEN_OFFSET, SEQUENCE_OFFSET,
    SNAPSHOT_AFTER_KEY_OFFSET, SNAPSHOT_AT_OFFSET, START_AFTER_TOKEN_OFFSET, START_AT_OFFSET,
};
use super::copied_transactions::{CopiedTransactions, TransactionId};
use super::decoding::{event_operation, event_token};
use super::document_key::DocumentKeyFields;
use super::reader::{
    acquire_mongo_byte_permit, bootstrap_change_stream_options, change_stream_options,
    send_event_or_shutdown, verify_mongodb_collection, verify_mongodb_collection_uuid,
    verify_mongodb_deployment_identity,
};
use super::*;
use crate::checkpoint::SourceCheckpoint;
use crate::config::ConnectorConfig;
use crate::connector::{
    source_mutations, SourceConnector, SourceConsistency, SourceInputMode, SourcePosition,
    SourceStart,
};
use crate::mongodb::change_event::canonical_extjson;
use crate::mongodb::config::{FullDocumentMode, SnapshotMode};

const TEST_COLLECTION_UUID: &str = "123e4567-e89b-12d3-a456-426614174000";
const TEST_DEPLOYMENT_OBJECT_ID: &str = "0123456789abcdef01234567";
const TEST_DEPLOYMENT_IDENTITY: &str = "replica-set:0123456789abcdef01234567";

struct TaskDropSignal(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for TaskDropSignal {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

fn test_collection_uuid() -> Uuid {
    Uuid::parse_str(TEST_COLLECTION_UUID).unwrap()
}

fn test_deployment_identity() -> MongoDeploymentIdentity {
    MongoDeploymentIdentity::ReplicaSet(TEST_DEPLOYMENT_OBJECT_ID.into())
}

fn anchor() -> EmittedPosition {
    EmittedPosition::starting_at(MongoCheckpointPosition::Stream(
        StreamPosition::ResumeAfter(r#"{"_data":"anchor"}"#.into()),
    ))
}

fn admitted_source(config: MongoDbSourceConfig) -> MongoDbCdcSource {
    let mut source = MongoDbCdcSource::new(config, None);
    source.schema = mongodb_history_schema();
    source.collection_uuid = Some(test_collection_uuid());
    source.deployment_identity = Some(test_deployment_identity());
    source.emitted = Some(anchor());
    source
}

fn history_source() -> MongoDbCdcSource {
    admitted_source(MongoDbSourceConfig::new(
        "mongodb://localhost:27017",
        "testdb",
        "users",
    ))
}

fn document_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int64, true),
    ]))
}

fn document_config() -> MongoDbSourceConfig {
    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "testdb", "users");
    config.output_mode = SourceOutputMode::Document;
    config.full_document_mode = FullDocumentMode::RequirePostImage;
    config
}

fn projected_source(config: MongoDbSourceConfig, schema: &SchemaRef) -> MongoDbCdcSource {
    let options = ProjectionOptions {
        output_mode: config.output_mode,
        objectid_columns: &[],
        document_json_column: None,
        change_time_column: config.change_time_column.as_deref(),
        event_time_idle_column: config.event_time_idle_column(),
    };
    let primary_key = match config.output_mode {
        SourceOutputMode::Insert => vec![],
        _ => vec!["_id".to_string()],
    };
    let projection = DocumentProjection::try_new(schema, &primary_key, &options).unwrap();
    let mut source = admitted_source(config);
    source.schema = Arc::clone(projection.schema());
    source.projection = Some(projection);
    source
}

fn document_source() -> MongoDbCdcSource {
    projected_source(document_config(), &document_schema())
}

fn changelog_schema() -> SchemaRef {
    let mut fields = document_schema().fields().to_vec();
    fields.push(Arc::new(Field::new("__weight", DataType::Int64, false)));
    Arc::new(Schema::new(fields))
}

fn changelog_config() -> MongoDbSourceConfig {
    let mut config = document_config();
    config.output_mode = SourceOutputMode::Changelog;
    config.snapshot_mode = SnapshotMode::Initial;
    config
}

fn changelog_source() -> MongoDbCdcSource {
    projected_source(changelog_config(), &changelog_schema())
}

fn insert_config() -> MongoDbSourceConfig {
    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "testdb", "users");
    config.output_mode = SourceOutputMode::Insert;
    config
}

/// An insert stream's projection: every column nullable and no PRIMARY KEY.
fn insert_source(config: MongoDbSourceConfig) -> MongoDbCdcSource {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int64, true),
    ]));
    projected_source(config, &schema)
}

/// A change carrying both images, as a changelog source requests them.
fn imaged(
    token: &str,
    operation: &str,
    id: &str,
    before: &str,
    after: &str,
) -> BufferedMongoPayload {
    change(
        token,
        operation,
        doc! {
            "documentKey": { "_id": id },
            "fullDocumentBeforeChange": { "_id": id, "name": before, "age": 41_i64 },
            "fullDocument": { "_id": id, "name": after, "age": 42_i64 },
        },
    )
}

fn valid_connector_config() -> ConnectorConfig {
    let mut config = ConnectorConfig::new("mongodb-cdc");
    config.set("connection.uri", "mongodb://localhost:27017");
    config.set("database", "testdb");
    config.set("collection", "users");
    config
}

fn change(token: &str, operation: &str, body: Document) -> BufferedMongoPayload {
    let mut event = doc! {
        "_id": { "_data": token },
        "operationType": operation,
        "ns": { "db": "testdb", "coll": "users" },
        "clusterTime": mongodb::bson::Timestamp { time: 1_700_000_000, increment: 7 },
        "wallTime": mongodb::bson::DateTime::from_millis(1_700_000_000_123),
    };
    event.extend(body);
    let raw = RawDocumentBuf::from_document(&event).unwrap();
    BufferedMongoPayload::Change(ChangeRecord {
        token: canonical_resume_token(&event_token(&raw).unwrap()).unwrap(),
        operation: event_operation(&raw).unwrap(),
        raw,
    })
}

fn put(token: &str, operation: &str, id: &str, name: &str) -> BufferedMongoPayload {
    change(
        token,
        operation,
        doc! {
            "documentKey": { "_id": id },
            "fullDocument": { "_id": id, "name": name, "age": 41_i64 },
        },
    )
}

fn delete(token: &str, id: &str) -> BufferedMongoPayload {
    change(token, "delete", doc! { "documentKey": { "_id": id } })
}

fn snapshot_row(document: &Document) -> BufferedMongoPayload {
    let raw = RawDocumentBuf::from_document(document).unwrap();
    let key = canonical_extjson(raw.get("_id").unwrap().unwrap()).unwrap();
    let document_key = DocumentKeyFields::id_only().key_of(&raw).unwrap();
    BufferedMongoPayload::Snapshot(SnapshotRecord {
        raw,
        key,
        document_key,
    })
}

fn enqueue(source: &mut MongoDbCdcSource, payload: BufferedMongoPayload) {
    let bytes = u32::try_from(buffered_retained_bytes(&payload).unwrap()).unwrap();
    let permit = Arc::clone(&source.byte_budget)
        .try_acquire_many_owned(bytes)
        .expect("test item exceeds the byte budget");
    source
        .event_buffer
        .push_back(BufferedMongoEvent::new(payload, permit));
}

fn typed_column<'a, T: 'static>(batch: &'a arrow_array::RecordBatch, column: &str) -> &'a T {
    batch
        .column(batch.schema().index_of(column).unwrap())
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}

fn strings<'a>(batch: &'a arrow_array::RecordBatch, column: &str) -> &'a StringArray {
    typed_column(batch, column)
}

fn recovery_checkpoint(config: &MongoDbSourceConfig, offsets: &[(&str, &str)]) -> SourceCheckpoint {
    let mut checkpoint = SourceCheckpoint::new();
    for (key, value) in offsets {
        checkpoint.set_offset(*key, *value);
    }
    checkpoint.set_metadata("connector", MONGODB_CHECKPOINT_CONNECTOR);
    checkpoint.set_metadata("version", MONGODB_CHECKPOINT_VERSION);
    checkpoint.set_metadata("database", &config.database);
    checkpoint.set_metadata("collection", &config.collection);
    checkpoint.set_metadata(COLLECTION_UUID_METADATA, TEST_COLLECTION_UUID);
    checkpoint.set_metadata(DEPLOYMENT_IDENTITY_METADATA, TEST_DEPLOYMENT_IDENTITY);
    checkpoint.set_metadata(STREAM_IDENTITY_METADATA, mongodb_stream_identity(config));
    checkpoint
}

// ── History records ──

#[test]
fn history_schema_uses_no_engine_changelog_names() {
    let schema = mongodb_history_schema();
    assert_eq!(schema.field(0).name(), "event_id");
    for field in schema.fields() {
        assert!(
            !["_op", "__op", "_ts_ms", "__weight"].contains(&field.name().as_str()),
            "{} would be interpreted as an engine mutation",
            field.name()
        );
        assert!(!field.name().starts_with('_'), "{}", field.name());
    }
}

#[test]
fn history_keeps_every_change_in_order_with_stable_identity() {
    let mut source = history_source();
    enqueue(&mut source, put("t1", "insert", "a", "first"));
    enqueue(
        &mut source,
        change(
            "t2",
            "update",
            doc! {
                "documentKey": { "_id": "a" },
                "updateDescription": {
                    "updatedFields": { "name": "second" },
                    "removedFields": [],
                    "truncatedArrays": [],
                },
            },
        ),
    );
    enqueue(&mut source, put("t3", "update", "a", "third"));
    enqueue(&mut source, put("t4", "replace", "a", "fourth"));
    enqueue(&mut source, delete("t5", "a"));

    let batch = source.drain_to_batch(10).unwrap().unwrap().records;
    assert_eq!(
        batch.num_rows(),
        5,
        "repeated changes to one key are not collapsed"
    );
    let operations = strings(&batch, "operation");
    assert_eq!(
        (0..5).map(|row| operations.value(row)).collect::<Vec<_>>(),
        ["insert", "update", "update", "replace", "delete"]
    );
    let ids = strings(&batch, "event_id");
    let unique: std::collections::BTreeSet<_> = (0..5).map(|row| ids.value(row)).collect();
    assert_eq!(unique.len(), 5);
    assert!(strings(&batch, "full_document").is_null(1));
    assert!(strings(&batch, "full_document").is_null(4));
    assert!(!strings(&batch, "update_description").is_null(1));
    assert_eq!(
        strings(&batch, "resume_token").value(4),
        r#"{"_data":"t5"}"#
    );

    // The identity is a function of the opaque token and the bound incarnation only.
    let mut replay = history_source();
    enqueue(&mut replay, put("t1", "insert", "a", "first"));
    let replayed = replay.drain_to_batch(1).unwrap().unwrap().records;
    assert_eq!(strings(&replayed, "event_id").value(0), ids.value(0));
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"t5"}"#)
    );
    assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("5"));
}

#[test]
fn history_preserves_exact_key_and_document_types() {
    let mut source = history_source();
    let object_id = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
    enqueue(
        &mut source,
        change(
            "t1",
            "insert",
            doc! {
                "documentKey": { "_id": object_id },
                "fullDocument": { "_id": object_id, "n": 5_i64, "price": "1.10".parse::<mongodb::bson::Decimal128>().unwrap() },
                "txnNumber": 3_i64,
                "lsid": { "id": mongodb::bson::Binary { subtype: mongodb::bson::spec::BinarySubtype::Uuid, bytes: vec![1; 16] } },
            },
        ),
    );
    enqueue(
        &mut source,
        put("t2", "insert", "65a1b2c3d4e5f60718293a4b", "string"),
    );
    let batch = source.drain_to_batch(10).unwrap().unwrap().records;
    let keys = strings(&batch, "document_key");
    assert_eq!(
        keys.value(0),
        r#"{"_id":{"$oid":"65a1b2c3d4e5f60718293a4b"}}"#
    );
    assert_eq!(keys.value(1), r#"{"_id":"65a1b2c3d4e5f60718293a4b"}"#);
    let document: serde_json::Value =
        serde_json::from_str(strings(&batch, "full_document").value(0)).unwrap();
    assert_eq!(document["n"], serde_json::json!({"$numberLong": "5"}));
    assert_eq!(
        document["price"],
        serde_json::json!({"$numberDecimal": "1.10"})
    );
    let txn = batch
        .column(batch.schema().index_of("txn_number").unwrap())
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(txn.value(0), 3);
    assert!(txn.is_null(1));
    assert!(!strings(&batch, "lsid").is_null(0));
}

#[test]
fn history_retains_lifecycle_details_and_fences_the_collection_uuid() {
    let mut source = history_source();
    enqueue(
        &mut source,
        change(
            "t1",
            "rename",
            doc! {
                "to": { "db": "testdb", "coll": "users_v2" },
                "collectionUUID": mongodb::bson::Binary {
                    subtype: mongodb::bson::spec::BinarySubtype::Uuid,
                    bytes: test_collection_uuid().as_bytes().to_vec(),
                },
            },
        ),
    );
    let batch = source.drain_to_batch(1).unwrap().unwrap().records;
    assert_eq!(strings(&batch, "operation").value(0), "rename");
    let details: serde_json::Value =
        serde_json::from_str(strings(&batch, "event_details").value(0)).unwrap();
    assert_eq!(details["to"]["coll"], "users_v2");

    let mut source = history_source();
    enqueue(
        &mut source,
        change(
            "t2",
            "insert",
            doc! {
                "documentKey": { "_id": 1 },
                "fullDocument": { "_id": 1 },
                "collectionUUID": mongodb::bson::Binary {
                    subtype: mongodb::bson::spec::BinarySubtype::Uuid,
                    bytes: vec![9; 16],
                },
            },
        ),
    );
    let error = source.drain_to_batch(1).unwrap_err();
    assert!(
        error.to_string().contains("different collection UUID"),
        "{error}"
    );
    assert_eq!(
        source.event_buffer.len(),
        1,
        "a rejected batch keeps the queue intact"
    );
}

#[test]
fn idle_high_watermarks_never_overtake_queued_records() {
    let mut source = history_source();
    enqueue(&mut source, put("event", "insert", "a", "x"));
    enqueue(
        &mut source,
        BufferedMongoPayload::HighWatermark {
            token: r#"{"_data":"post_batch"}"#.into(),
            requires_start_after: false,
        },
    );
    enqueue(&mut source, put("later", "insert", "b", "y"));

    assert_eq!(source.drain_to_batch(2).unwrap().unwrap().num_rows(), 1);
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"post_batch"}"#)
    );
    assert_eq!(source.event_buffer.len(), 1);
    assert_eq!(source.drain_to_batch(1).unwrap().unwrap().num_rows(), 1);
    enqueue(
        &mut source,
        BufferedMongoPayload::HighWatermark {
            token: r#"{"_data":"idle"}"#.into(),
            requires_start_after: false,
        },
    );
    assert!(source.drain_to_batch(1).unwrap().is_none());
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"idle"}"#)
    );
    assert_eq!(
        source.checkpoint().get_offset(SEQUENCE_OFFSET),
        Some("2"),
        "progress markers do not consume row sequence numbers"
    );
}

#[test]
fn invalidation_ends_the_batch_and_checkpoints_as_start_after() {
    let mut source = history_source();
    enqueue(&mut source, change("inv", "invalidate", Document::new()));
    enqueue(&mut source, put("after", "insert", "a", "x"));

    assert_eq!(source.drain_to_batch(10).unwrap().unwrap().num_rows(), 1);
    let checkpoint = source.checkpoint();
    assert_eq!(
        checkpoint.get_offset(START_AFTER_TOKEN_OFFSET),
        Some(r#"{"_data":"inv"}"#)
    );
    assert!(checkpoint.get_offset(RESUME_TOKEN_OFFSET).is_none());
    assert_eq!(source.event_buffer.len(), 1);
}

#[test]
fn draining_releases_byte_ownership() {
    let mut source = history_source();
    enqueue(&mut source, put("t1", "insert", "a", "x"));
    assert!(source.byte_budget.available_permits() < source.config.max_buffered_bytes);
    source.drain_to_batch(1).unwrap().unwrap();
    assert_eq!(
        source.byte_budget.available_permits(),
        source.config.max_buffered_bytes
    );
}

// ── Document replication ──

#[test]
fn document_mode_emits_puts_and_key_only_tombstones_with_positions() {
    let mut source = document_source();
    enqueue(&mut source, put("t1", "insert", "a", "first"));
    enqueue(&mut source, put("t2", "update", "a", "second"));
    enqueue(&mut source, delete("t3", "a"));
    enqueue(&mut source, put("t4", "insert", "a", "reborn"));

    let batch = source.drain_to_batch(10).unwrap().unwrap();
    let records = batch.records.clone();
    assert_eq!(records.num_rows(), 4);
    assert_eq!(
        batch.mutations().unwrap(),
        &[
            SourceMutation::Put,
            SourceMutation::Put,
            SourceMutation::Tombstone,
            SourceMutation::Put
        ]
    );
    let names = strings(&records, "name");
    assert_eq!(names.value(1), "second");
    assert!(names.is_null(2), "tombstones carry only the key");
    assert!(records.column(2).is_null(2));
    assert_eq!(strings(&records, "_id").value(2), "a");
    let positions = batch.row_positions().unwrap();
    let orders: Vec<u64> = (0..4)
        .map(|row| u64::from_be_bytes(positions.order_key().value(row).try_into().unwrap()))
        .collect();
    assert_eq!(orders, [0, 1, 2, 3]);
    assert_eq!(
        positions.partition().value(0),
        test_collection_uuid().as_bytes()
    );

    let encoded = batch
        .into_records_with_metadata(
            crate::connector::SourceRowPositionCapability::OrderedDeterministic,
            &crate::connector::schema_with_source_row_positions(&document_schema()).unwrap(),
            &crate::connector::schema_with_source_mutations_and_row_positions(&document_schema())
                .unwrap(),
        )
        .unwrap();
    assert_eq!(source_mutations(&encoded).unwrap().unwrap().len(), 4);
}

#[test]
fn document_sequences_do_not_depend_on_poll_size_or_progress_markers() {
    let events = || {
        vec![
            put("t1", "insert", "a", "1"),
            BufferedMongoPayload::HighWatermark {
                token: r#"{"_data":"hw"}"#.into(),
                requires_start_after: false,
            },
            put("t2", "update", "a", "2"),
            change(
                "t3",
                "createIndexes",
                doc! { "operationDescription": { "indexes": [] } },
            ),
            delete("t4", "a"),
        ]
    };
    let collect = |poll: usize| {
        let mut source = document_source();
        for event in events() {
            enqueue(&mut source, event);
        }
        let mut orders = Vec::new();
        while !source.event_buffer.is_empty() {
            if let Some(batch) = source.drain_to_batch(poll).unwrap() {
                let positions = batch.row_positions().unwrap();
                for row in 0..batch.num_rows() {
                    orders.push(u64::from_be_bytes(
                        positions.order_key().value(row).try_into().unwrap(),
                    ));
                }
            }
        }
        (orders, source.checkpoint())
    };
    let (one, one_checkpoint) = collect(1);
    let (all, all_checkpoint) = collect(100);
    assert_eq!(one, [0, 1, 2]);
    assert_eq!(one, all);
    assert_eq!(one_checkpoint, all_checkpoint);
}

#[test]
fn document_mode_never_treats_a_missing_image_as_a_delete() {
    let mut source = document_source();
    enqueue(
        &mut source,
        change("t1", "update", doc! { "documentKey": { "_id": "a" } }),
    );
    let error = source.drain_to_batch(1).unwrap_err();
    assert!(error.to_string().contains("missing image"), "{error}");
    assert!(!error.is_transient());
    assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("0"));
}

#[test]
fn document_mode_stops_before_destructive_lifecycle_events() {
    for operation in [
        "drop",
        "rename",
        "dropDatabase",
        "invalidate",
        "futureEvent",
    ] {
        let mut source = document_source();
        enqueue(&mut source, change("t1", operation, Document::new()));
        let error = source.drain_to_batch(1).unwrap_err();
        assert!(
            error.to_string().contains("stopped at"),
            "{operation}: {error}"
        );
        assert_eq!(
            source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
            Some(r#"{"_data":"anchor"}"#),
            "the checkpoint stays before {operation}"
        );
    }
}

#[test]
fn every_output_mode_stops_at_a_reshard() {
    for mut source in [
        history_source(),
        document_source(),
        changelog_source(),
        insert_source(insert_config()),
    ] {
        enqueue(
            &mut source,
            change("t1", "reshardCollection", Document::new()),
        );
        let error = source.drain_to_batch(1).unwrap_err();
        assert!(
            error.to_string().contains("reshardCollection"),
            "{}: {error}",
            source.config.output_mode
        );
        assert!(!error.is_transient());
        assert_eq!(
            source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
            Some(r#"{"_data":"anchor"}"#),
            "the checkpoint stays before the reshard"
        );
    }
}

#[test]
fn document_mode_rejects_key_shape_and_in_place_key_changes() {
    let mut source = document_source();
    enqueue(
        &mut source,
        change(
            "t1",
            "insert",
            doc! {
                "documentKey": { "region": "eu", "_id": "a" },
                "fullDocument": { "_id": "a", "region": "eu" },
            },
        ),
    );
    let error = source.drain_to_batch(1).unwrap_err();
    assert!(error.to_string().contains("do not match"), "{error}");

    let mut source = document_source();
    enqueue(
        &mut source,
        change(
            "t1",
            "replace",
            doc! {
                "documentKey": { "_id": "a" },
                "fullDocument": { "_id": "b" },
            },
        ),
    );
    let error = source.drain_to_batch(1).unwrap_err();
    assert!(error.to_string().contains("in-place key change"), "{error}");
}

// ── Snapshot progress ──

#[test]
fn snapshot_rows_advance_the_durable_cut_then_hand_off_to_the_stream() {
    let at = mongodb::bson::Timestamp {
        time: 1_700_000_000,
        increment: 4,
    };
    let mut source = document_source();
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at,
            after_key: None,
        }),
    ));
    enqueue(&mut source, snapshot_row(&doc! { "_id": "a", "name": "x" }));
    enqueue(&mut source, snapshot_row(&doc! { "_id": "b", "name": "y" }));

    let batch = source.drain_to_batch(1).unwrap().unwrap();
    assert!(batch.mutations().is_none(), "snapshot rows are puts");
    let checkpoint = source.checkpoint();
    assert_eq!(
        checkpoint.get_offset(SNAPSHOT_AT_OFFSET),
        Some("1700000000.4")
    );
    assert_eq!(
        checkpoint.get_offset(SNAPSHOT_AFTER_KEY_OFFSET),
        Some(r#""a""#)
    );
    let restored = parse_mongodb_checkpoint(&checkpoint, &source.config);
    assert!(
        restored.is_err(),
        "snapshot progress requires snapshot.mode=initial in the configuration"
    );
    source.config.snapshot_mode = SnapshotMode::Initial;
    let restored = parse_mongodb_checkpoint(&source.checkpoint(), &source.config).unwrap();
    assert_eq!(restored.emitted.next_sequence, 1);

    enqueue(
        &mut source,
        BufferedMongoPayload::SnapshotComplete { copied: None },
    );
    enqueue(&mut source, put("t1", "update", "a", "changed"));
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    let positions = batch.row_positions().unwrap();
    assert_eq!(positions.order_key().value(0), 1_u64.to_be_bytes());
    assert_eq!(positions.order_key().value(1), 2_u64.to_be_bytes());
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"t1"}"#)
    );

    let mut complete_only = document_source();
    complete_only.config.snapshot_mode = SnapshotMode::Initial;
    complete_only.emitted = Some(EmittedPosition {
        position: MongoCheckpointPosition::Snapshot(SnapshotCut {
            at,
            after_key: Some(r#""b""#.into()),
        }),
        copied: None,
        next_sequence: 2,
    });
    enqueue(
        &mut complete_only,
        BufferedMongoPayload::SnapshotComplete { copied: None },
    );
    assert!(complete_only.drain_to_batch(1).unwrap().is_none());
    assert_eq!(
        complete_only.checkpoint().get_offset(START_AT_OFFSET),
        Some("1700000000.4"),
        "after the scan the stream resumes inclusively at the snapshot time"
    );
}

#[test]
fn history_snapshot_rows_are_provenanced_copies() {
    let at = mongodb::bson::Timestamp {
        time: 1_700_000_000,
        increment: 4,
    };
    let mut source = history_source();
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at,
            after_key: None,
        }),
    ));
    enqueue(&mut source, snapshot_row(&doc! { "_id": 7_i64, "v": 1 }));
    let batch = source.drain_to_batch(1).unwrap().unwrap().records;
    assert_eq!(strings(&batch, "operation").value(0), SNAPSHOT_OPERATION);
    assert_eq!(strings(&batch, "snapshot_id").value(0), "1700000000.4");
    assert!(strings(&batch, "resume_token").is_null(0));
    assert_eq!(
        strings(&batch, "document_key").value(0),
        r#"{"_id":{"$numberLong":"7"}}"#
    );
}

#[tokio::test]
async fn committed_snapshot_cut_opens_the_copy_gate() {
    let at = mongodb::bson::Timestamp {
        time: 10,
        increment: 2,
    };
    let mut config = document_config();
    config.snapshot_mode = SnapshotMode::Initial;
    let mut source = admitted_source(config.clone());
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at,
            after_key: None,
        }),
    ));
    let (tx, rx) = tokio::sync::watch::channel(false);
    source.snapshot_committed = Some((at, tx));

    source
        .notify_epoch_committed(1, &SourceCheckpoint::new())
        .await
        .unwrap();
    assert!(
        !*rx.borrow(),
        "an empty timer commit does not open the gate"
    );

    let committed = source.checkpoint();
    source.notify_epoch_committed(2, &committed).await.unwrap();
    assert!(*rx.borrow());
    assert!(source.snapshot_committed.is_none());
}

// ── Checkpoints ──

#[test]
fn checkpoint_requires_admitted_identity_and_position() {
    let config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    let mut source = MongoDbCdcSource::new(config, None);
    assert!(source.checkpoint().is_empty());
    source.collection_uuid = Some(test_collection_uuid());
    source.deployment_identity = Some(test_deployment_identity());
    assert!(source.checkpoint().is_empty());
    source.emitted = Some(anchor());
    let checkpoint = source.checkpoint();
    assert_eq!(checkpoint.get_metadata("version"), Some("5"));
    assert_eq!(
        checkpoint.get_metadata(DEPLOYMENT_IDENTITY_METADATA),
        Some(TEST_DEPLOYMENT_IDENTITY)
    );
    let parsed = parse_mongodb_checkpoint(&checkpoint, &source.config).unwrap();
    assert_eq!(parsed.emitted, anchor());
    assert_eq!(parsed.collection_uuid, test_collection_uuid());
}

#[test]
fn every_emitted_position_round_trips() {
    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    config.snapshot_mode = SnapshotMode::Initial;
    let at = mongodb::bson::Timestamp {
        time: 99,
        increment: 0,
    };
    let resume_after =
        MongoCheckpointPosition::Stream(StreamPosition::ResumeAfter(r#"{"_data":"r"}"#.into()));
    for (position, copied) in [
        (resume_after.clone(), None),
        (resume_after, Some(copied_transactions(100, &[2, 1]))),
        (
            MongoCheckpointPosition::Stream(StreamPosition::StartAfter(r#"{"_data":"s"}"#.into())),
            None,
        ),
        (
            MongoCheckpointPosition::Stream(StreamPosition::StartAt(at)),
            None,
        ),
        (
            MongoCheckpointPosition::Snapshot(SnapshotCut {
                at,
                after_key: None,
            }),
            None,
        ),
        (
            MongoCheckpointPosition::Snapshot(SnapshotCut {
                at,
                after_key: Some(r#"{"$oid":"65a1b2c3d4e5f60718293a4b"}"#.into()),
            }),
            None,
        ),
    ] {
        let emitted = EmittedPosition {
            position,
            copied,
            next_sequence: 42,
        };
        let mut checkpoint = recovery_checkpoint(&config, &[]);
        set_emitted_offsets(&mut checkpoint, &emitted);
        assert_eq!(
            checkpoint.get_offset(COPIED_TRANSACTIONS_OFFSET),
            emitted.copied.as_ref().map(|_| COPIED_TRANSACTIONS)
        );
        assert_eq!(
            parse_mongodb_checkpoint(&checkpoint, &config)
                .unwrap()
                .emitted,
            emitted
        );
    }
}

fn copied_transactions(until: u32, txn_numbers: &[i64]) -> CopiedTransactions {
    let transactions = txn_numbers
        .iter()
        .map(|txn_number| {
            let raw = RawDocumentBuf::from_document(&doc! {
                "operationType": "insert",
                "lsid": { "id": "session" },
                "txnNumber": txn_number,
            })
            .unwrap();
            let change = decode_change(&raw).unwrap();
            TransactionId::of(&change).unwrap().unwrap()
        })
        .collect();
    let until = Timestamp {
        time: until,
        increment: 7,
    };
    CopiedTransactions::new(until, transactions)
}

/// The encoding of `copied_transactions(100, &[1, 2])`.
const COPIED_TRANSACTIONS: &str = concat!(
    r#"{"until":{"$timestamp":{"t":100,"i":7}},"transactions":["#,
    r#"{"lsid":"{\"id\":\"session\"}","txnNumber":1},"#,
    r#"{"lsid":"{\"id\":\"session\"}","txnNumber":2}]}"#
);

#[test]
fn checkpoint_parser_rejects_unusable_copied_transactions() {
    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    config.snapshot_mode = SnapshotMode::Initial;
    let none = r#"{"until":{"$timestamp":{"t":100,"i":7}},"transactions":[]}"#;
    let spaced = COPIED_TRANSACTIONS.replace(',', ", ");
    let extended = COPIED_TRANSACTIONS.replace("}]}", r#","until":1}]}"#);
    for (position, copied, needle) in [
        (START_AT_OFFSET, none, "canonical"),
        (START_AT_OFFSET, spaced.as_str(), "canonical"),
        (START_AT_OFFSET, extended.as_str(), "invalid"),
        (START_AT_OFFSET, "[]", "invalid"),
        (SNAPSHOT_AT_OFFSET, COPIED_TRANSACTIONS, "unknown position"),
    ] {
        let offsets = [
            (position, "99.0"),
            (COPIED_TRANSACTIONS_OFFSET, copied),
            (SEQUENCE_OFFSET, "1"),
        ];
        let checkpoint = recovery_checkpoint(&config, &offsets);
        let error = parse_mongodb_checkpoint(&checkpoint, &config).unwrap_err();
        assert!(error.to_string().contains(needle), "{offsets:?}: {error}");
    }
}

#[test]
fn changes_of_copied_transactions_emit_no_row_until_a_later_change() {
    let mut source = document_source();
    source.config.snapshot_mode = SnapshotMode::Initial;
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at: Timestamp {
                time: 1_600_000_000,
                increment: 1,
            },
            after_key: None,
        }),
    ));
    let made_by = |token, txn_number: i64, increment| {
        change(
            token,
            "delete",
            doc! {
                "documentKey": { "_id": "a" },
                "lsid": { "id": "session" },
                "txnNumber": txn_number,
                "clusterTime": Timestamp { time: 1_700_000_000, increment },
            },
        )
    };
    let complete = BufferedMongoPayload::SnapshotComplete {
        copied: Some(copied_transactions(1_700_000_000, &[1])),
    };
    for (payload, sequence, is_carried) in [
        (complete, "0", true),
        (made_by("copied", 1, 7), "0", true),
        (made_by("not_copied", 2, 7), "1", true),
        (made_by("later", 1, 8), "2", false),
    ] {
        enqueue(&mut source, payload);
        source.drain_to_batch(1).unwrap();
        let checkpoint = source.checkpoint();
        assert_eq!(checkpoint.get_offset(SEQUENCE_OFFSET), Some(sequence));
        assert_eq!(
            checkpoint.get_offset(COPIED_TRANSACTIONS_OFFSET).is_some(),
            is_carried
        );
        parse_mongodb_checkpoint(&checkpoint, &source.config).unwrap();
    }
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"later"}"#)
    );
}

#[test]
fn checkpoint_parser_rejects_ambiguous_noncanonical_and_unknown_positions() {
    let config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    let token = r#"{"_data":"token"}"#;
    for (offsets, needle) in [
        (
            vec![
                (RESUME_TOKEN_OFFSET, token),
                (START_AFTER_TOKEN_OFFSET, token),
                (SEQUENCE_OFFSET, "1"),
            ],
            "exactly one",
        ),
        (
            vec![
                (RESUME_TOKEN_OFFSET, r#"{"_data": "token"}"#),
                (SEQUENCE_OFFSET, "1"),
            ],
            "canonical",
        ),
        (vec![(RESUME_TOKEN_OFFSET, token)], "sequence"),
        (
            vec![(RESUME_TOKEN_OFFSET, token), (SEQUENCE_OFFSET, "01")],
            "sequence",
        ),
        (
            vec![(START_AT_OFFSET, "10:2"), (SEQUENCE_OFFSET, "1")],
            "cluster time",
        ),
        (
            vec![
                (RESUME_TOKEN_OFFSET, token),
                (SEQUENCE_OFFSET, "1"),
                ("unknown", "x"),
            ],
            "unknown position",
        ),
        (
            vec![("unknown_position", "x"), (SEQUENCE_OFFSET, "1")],
            "exactly one",
        ),
    ] {
        let checkpoint = recovery_checkpoint(&config, &offsets);
        let error = parse_mongodb_checkpoint(&checkpoint, &config).unwrap_err();
        assert!(error.to_string().contains(needle), "{offsets:?}: {error}");
    }
    let oversized = "x".repeat(MAX_RESUME_TOKEN_BYTES + 1);
    let checkpoint = recovery_checkpoint(
        &config,
        &[(RESUME_TOKEN_OFFSET, &oversized), (SEQUENCE_OFFSET, "1")],
    );
    assert!(parse_mongodb_checkpoint(&checkpoint, &config).is_err());
}

#[test]
fn checkpoint_binds_stream_shape_but_not_endpoint_or_buffering() {
    let mut config = MongoDbSourceConfig::new("mongodb://one:27017", "db", "coll");
    config.pipeline = vec![serde_json::json!({
        "$match": { "operationType": "insert", "ns.db": "db" }
    })];
    let checkpoint = admitted_source(config.clone()).checkpoint();

    let mut pipeline = config.clone();
    pipeline.pipeline = vec![serde_json::json!({ "$match": { "operationType": "update" } })];
    let mut images = config.clone();
    images.full_document_mode = FullDocumentMode::RequirePostImage;
    let mut snapshot = config.clone();
    snapshot.snapshot_mode = SnapshotMode::Initial;
    snapshot.pipeline.clear();
    let mut document = document_config();
    document.database = config.database.clone();
    document.collection = config.collection.clone();
    for changed in [pipeline, images, snapshot, document] {
        assert!(parse_mongodb_checkpoint(&checkpoint, &changed)
            .unwrap_err()
            .to_string()
            .contains("identity"));
    }

    let mut transport = config.clone();
    transport.connection_uri = "mongodb://two:27017".into();
    transport.max_buffered_bytes = 32 * 1024 * 1024;
    assert!(parse_mongodb_checkpoint(&checkpoint, &transport).is_ok());
}

#[test]
fn checkpoint_parser_rejects_legacy_and_noncanonical_identity() {
    let config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    let offsets = [
        (RESUME_TOKEN_OFFSET, r#"{"_data":"a"}"#),
        (SEQUENCE_OFFSET, "0"),
    ];

    let mut legacy = recovery_checkpoint(&config, &offsets);
    legacy.set_metadata("version", "4");
    assert!(parse_mongodb_checkpoint(&legacy, &config)
        .unwrap_err()
        .to_string()
        .contains("identity or format"));

    let mut uppercase = recovery_checkpoint(&config, &offsets);
    uppercase.set_metadata(
        COLLECTION_UUID_METADATA,
        TEST_COLLECTION_UUID.to_uppercase(),
    );
    assert!(parse_mongodb_checkpoint(&uppercase, &config)
        .unwrap_err()
        .to_string()
        .contains("canonical"));

    let complete = recovery_checkpoint(&config, &offsets);
    let mut missing = SourceCheckpoint::new();
    for (key, value) in complete.offsets() {
        missing.set_offset(key.clone(), value.clone());
    }
    for (key, value) in complete.metadata() {
        if key != DEPLOYMENT_IDENTITY_METADATA {
            missing.set_metadata(key.clone(), value.clone());
        }
    }
    assert!(parse_mongodb_checkpoint(&missing, &config)
        .unwrap_err()
        .to_string()
        .contains("deployment identity"));
}

#[test]
fn deployment_identity_parser_requires_a_canonical_typed_object_id() {
    assert_eq!(
        parse_deployment_identity(TEST_DEPLOYMENT_IDENTITY).unwrap(),
        test_deployment_identity()
    );
    for invalid in [
        "0123456789abcdef01234567",
        "standalone:0123456789abcdef01234567",
        "replica-set:0123456789ABCDEF01234567",
        "replica-set:not-an-object-id",
        "replica-set:0123456789abcdef01234567:extra",
    ] {
        assert!(parse_deployment_identity(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn identity_verification_rejects_deployment_and_collection_drift() {
    let expected = test_deployment_identity();
    assert!(verify_mongodb_deployment_identity(&expected, &expected).is_ok());
    let observed = MongoDeploymentIdentity::ReplicaSet("89abcdef0123456701234567".into());
    let error = verify_mongodb_deployment_identity(&expected, &observed).unwrap_err();
    assert!(error.to_string().contains("deployment identity changed"));
    assert!(!error.is_transient());

    let uuid = test_collection_uuid();
    let other = Uuid::parse_str("123e4567-e89b-12d3-a456-426614174001").unwrap();
    let error = verify_mongodb_collection_uuid(uuid, other, "db", "coll").unwrap_err();
    assert!(error.to_string().contains("collection identity changed"));

    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll");
    config.full_document_mode = FullDocumentMode::RequirePostImage;
    let error = verify_mongodb_collection(
        &config,
        uuid,
        &MongoCollectionObservation {
            collection_uuid: uuid,
            post_images_enabled: false,
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("changeStreamPreAndPostImages"));
}

#[test]
fn identity_probes_fail_fast_for_permanent_server_rejections() {
    for (code, name) in [
        (13, "Unauthorized"),
        (59, "CommandNotFound"),
        (115, "CommandNotSupported"),
        (323, "APIStrictError"),
        (8000, "AtlasError"),
    ] {
        assert!(admission::mongodb_identity_command_is_permanent(code, name));
    }
    assert!(!admission::mongodb_identity_command_is_permanent(
        91,
        "ShutdownInProgress"
    ));
}

#[test]
fn a_resume_token_keeps_its_binary_type_bits_through_the_checkpoint() {
    // A document key holding a 64-bit integer gives the token generic-binary `_typeBits`.
    let raw = mongodb::bson::to_vec(&doc! {
        "_id": {
            "_data": "826AFB4CDD000000182B042C0100296E5A1004",
            "_typeBits": mongodb::bson::Binary {
                subtype: mongodb::bson::spec::BinarySubtype::Generic,
                bytes: vec![130, 0, 1],
            },
        },
        "operationType": "insert",
    })
    .unwrap();
    let raw = mongodb::bson::RawDocument::from_bytes(&raw).unwrap();
    let encoded = canonical_resume_token(&event_token(raw).unwrap()).unwrap();
    assert!(encoded.contains(r#""$binary""#), "{encoded}");
    let restored = super::checkpoint::decode_resume_token(&encoded).unwrap();
    assert_eq!(
        mongodb::bson::to_bson(&restored).unwrap(),
        mongodb::bson::Bson::Document(raw.get_document("_id").unwrap().try_into().unwrap()),
    );

    // A token of `_data` alone keeps its existing encoding.
    let plain = mongodb::bson::to_vec(&doc! { "_id": { "_data": "8263" } }).unwrap();
    let plain = mongodb::bson::RawDocument::from_bytes(&plain).unwrap();
    assert_eq!(event_token(plain).unwrap(), r#"{"_data":"8263"}"#);
}

// ── Contracts and configuration ──

#[test]
fn contracts_follow_the_output_and_snapshot_modes() {
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let history = source.contract(&valid_connector_config()).unwrap();
    assert_eq!(history.input_mode, SourceInputMode::AppendOnly);
    assert_eq!(history.consistency, SourceConsistency::Replayable);

    let mut document = valid_connector_config();
    document.set("output.mode", "document");
    document.set("full.document.mode", "required");
    let contract = source.contract(&document).unwrap();
    assert_eq!(contract.input_mode, SourceInputMode::KeyedUpsert);
    assert_eq!(
        contract.row_positions,
        crate::connector::SourceRowPositionCapability::OrderedDeterministic
    );

    document.set("snapshot.mode", "initial");
    assert_eq!(
        source.contract(&document).unwrap().consistency,
        SourceConsistency::CommitCoupled
    );

    let mut delta_document = valid_connector_config();
    delta_document.set("output.mode", "document");
    assert!(source
        .contract(&delta_document)
        .unwrap_err()
        .to_string()
        .contains("full.document.mode=required"));

    let mut removed = valid_connector_config();
    removed.set("max.poll.records", "10");
    assert!(source
        .contract(&removed)
        .unwrap_err()
        .to_string()
        .contains("max.poll.records"));
}

#[test]
fn exactly_once_is_certified_in_every_output_mode() {
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let configured = |options: &[(&str, &str)]| {
        let mut config = valid_connector_config();
        for (key, value) in options {
            config.set(*key, *value);
        }
        config
    };
    for (options, in_cluster) in [
        (&[][..], true),
        (&[("snapshot.mode", "initial")], true),
        (
            &[
                ("output.mode", "document"),
                ("full.document.mode", "required"),
            ],
            true,
        ),
        (
            &[
                ("output.mode", "document"),
                ("full.document.mode", "required"),
                ("snapshot.mode", "initial"),
            ],
            true,
        ),
        (
            &[
                ("output.mode", "changelog"),
                ("full.document.mode", "required"),
                ("snapshot.mode", "initial"),
            ],
            true,
        ),
        (
            &[
                ("output.mode", "document"),
                ("full.document.mode", "required"),
                ("change.time.column", "changed_at"),
                ("change.time.idle.advance", "true"),
            ],
            true,
        ),
        (
            &[
                ("output.mode", "insert"),
                ("event.time.idle.column", "ts"),
                ("event.time.idle.max.lag.ms", "5000"),
            ],
            false,
        ),
        (&[("output.mode", "insert")], true),
        (
            &[("output.mode", "insert"), ("snapshot.mode", "initial")],
            true,
        ),
    ] {
        let contract = source.contract(&configured(options)).unwrap();
        assert!(contract.is_exact_delivery_certified(), "{options:?}");
        assert_eq!(
            contract.is_cluster_exact_delivery_certified(),
            in_cluster,
            "{options:?}"
        );
        assert_eq!(
            contract.supports_cluster_singleton_placement(),
            in_cluster,
            "{options:?}"
        );
    }
}

/// Cluster topology certificates hash the serialized contract, so certification leaves it as
/// released clusters certified it and their in-flight migrations still restore.
#[test]
fn exactly_once_certification_leaves_the_hashed_contract_as_released() {
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let mut document = valid_connector_config();
    document.set("output.mode", "document");
    document.set("full.document.mode", "required");
    let mut idle = document.clone();
    idle.set("change.time.column", "changed_at");
    idle.set("change.time.idle.advance", "true");
    let released_document = r#"{"consistency":"replayable","topology":"singleton","input_mode":"keyed_upsert","row_positions":"ordered_deterministic","replay_order":"unspecified","locality":"portable","placement":null,"exact_delivery_certified":false,"cluster_exact_delivery_certified":false,"cluster_singleton_placement":true}"#;
    for (config, released) in [
        (
            valid_connector_config(),
            r#"{"consistency":"replayable","topology":"singleton","input_mode":"append_only","row_positions":"unavailable","replay_order":"unspecified","locality":"portable","placement":null,"exact_delivery_certified":false,"cluster_exact_delivery_certified":false,"cluster_singleton_placement":true}"#,
        ),
        (document, released_document),
        (idle, released_document),
    ] {
        let contract = source.contract(&config).unwrap();
        assert!(contract.is_exact_delivery_certified());
        assert!(contract.is_cluster_exact_delivery_certified());
        assert_eq!(serde_json::to_string(&contract).unwrap(), released);
    }
}

#[test]
fn exactly_once_needs_a_mongos_that_refuses_a_removed_shard() {
    use super::admission::admit_deployment_for_delivery;
    use crate::connector::DeliveryGuarantee;
    use crate::mongodb::MONGODB_8_WIRE_VERSION;

    let deployment = |identity, max_wire_version| MongoDeploymentObservation {
        identity,
        max_wire_version,
    };
    let (before, since) = (MONGODB_8_WIRE_VERSION - 1, MONGODB_8_WIRE_VERSION);
    let sharded = MongoDeploymentIdentity::ShardedCluster("cluster".into());
    let old = deployment(sharded.clone(), before);
    let error = admit_deployment_for_delivery(DeliveryGuarantee::ExactlyOnce, &old).unwrap_err();
    assert!(error.to_string().contains("MongoDB 8.0"), "{error}");
    assert!(!error.is_transient());
    for delivery in [
        DeliveryGuarantee::AtLeastOnce,
        DeliveryGuarantee::BestEffort,
    ] {
        assert!(admit_deployment_for_delivery(delivery, &old).is_ok());
    }
    for admitted in [
        deployment(sharded, since),
        deployment(MongoDeploymentIdentity::ReplicaSet("rs0".into()), before),
    ] {
        assert!(admit_deployment_for_delivery(DeliveryGuarantee::ExactlyOnce, &admitted).is_ok());
    }
}

#[test]
fn only_an_index_change_repeats_a_resume_token() {
    use super::reader::repeats_last_event;

    let repeats = |last, operation| repeats_last_event(last, "2", operation, "app.users");
    for last in [None, Some("1")] {
        assert!(!repeats(last, ChangeOperation::Metadata).unwrap());
        assert!(!repeats(last, ChangeOperation::Update).unwrap());
    }
    assert!(repeats(Some("2"), ChangeOperation::Metadata).unwrap());
    let error = repeats(Some("2"), ChangeOperation::Update).unwrap_err();
    assert!(error.to_string().contains("no checkpoint"), "{error}");
    assert!(!error.is_transient());
}

#[tokio::test]
async fn a_copy_cannot_start_sealed() {
    let mut source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    assert!(source.supports_initialized_start());

    let mut copied = valid_connector_config();
    copied.set("snapshot.mode", "initial");
    let error = source
        .resolve_initial_position(&copied, crate::connector::DeliveryGuarantee::AtLeastOnce)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("needs snapshot.mode=never"),
        "{error}"
    );
    let sealed = recovery_checkpoint(
        &MongoDbSourceConfig::from_config(&copied).unwrap(),
        &[
            (RESUME_TOKEN_OFFSET, r#"{"_data":"01"}"#),
            (SEQUENCE_OFFSET, "0"),
        ],
    );
    let error = source
        .start(
            SourceStart::new(
                copied,
                SourcePosition::Initialized { checkpoint: sealed },
                crate::connector::DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("needs snapshot.mode=never"),
        "{error}"
    );
}

#[test]
fn document_checkpoints_name_the_collection_incarnation_as_their_channel() {
    let uuid = test_collection_uuid();
    let deployment = test_deployment_identity();
    let emitted = anchor();
    let checkpoint = encode_checkpoint(&document_config(), uuid, &deployment, &emitted);
    assert_eq!(
        checkpoint.input_channels(),
        Some(&[uuid.as_bytes().to_vec()][..]),
        "a watermark on document rows follows the partition they are positioned under"
    );
    let history = encode_checkpoint(&history_source().config, uuid, &deployment, &emitted);
    assert_eq!(history.input_channels(), None);
}

#[test]
fn recovery_identity_ignores_endpoint_and_memory_but_fences_shape() {
    let base = valid_connector_config();
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::from_config(&base).unwrap(), None);
    let mut tuned = base.clone();
    tuned.set("connection.uri", "mongodb://db-b.internal:27017");
    tuned.set("max.buffered.bytes", "134217728");
    let stored = source.recovery_identity_options(&base).unwrap();
    assert_eq!(stored, source.recovery_identity_options(&tuned).unwrap());
    assert_eq!(
        stored,
        source
            .recovery_identity_options(&ConnectorConfig::new("mongodb-cdc"))
            .unwrap()
    );
    for (key, value) in [
        ("collection", "other"),
        ("full.document.mode", "required"),
        ("snapshot.mode", "initial"),
    ] {
        let mut changed = base.clone();
        changed.set(key, value);
        assert_ne!(
            stored,
            source.recovery_identity_options(&changed).unwrap(),
            "{key}"
        );
    }
}

/// On a replica set the choice would replace the read preference and admit a secondary.
#[test]
fn only_an_exactly_once_stream_from_a_sharded_cluster_chooses_its_servers() {
    use super::admission::stream_servers;
    use crate::connector::DeliveryGuarantee::{AtLeastOnce, ExactlyOnce};

    let sharded = MongoDeploymentIdentity::ShardedCluster("cluster".into());
    let replica_set = MongoDeploymentIdentity::ReplicaSet("rs0".into());
    assert!(stream_servers(ExactlyOnce, &sharded).is_some());
    assert!(stream_servers(AtLeastOnce, &sharded).is_none());
    assert!(stream_servers(ExactlyOnce, &replica_set).is_none());
}

#[tokio::test]
async fn exactly_once_refuses_a_load_balancer() {
    use super::admission::source_database;
    use crate::connector::DeliveryGuarantee::{AtLeastOnce, ExactlyOnce};

    let uri = "mongodb://localhost:27017/?loadBalanced=true&tls=false";
    let config = MongoDbSourceConfig::new(uri, "app", "docs");
    let limit = READER_STARTUP_TIMEOUT;
    for error in [
        source_database(&config, ExactlyOnce, limit)
            .await
            .unwrap_err(),
        sealed_start::inspect(&config, ExactlyOnce, None)
            .await
            .unwrap_err(),
    ] {
        assert!(error.to_string().contains("loadBalanced=true"), "{error}");
        assert!(!error.is_transient());
    }
    assert!(source_database(&config, AtLeastOnce, limit).await.is_ok());
}

#[tokio::test]
async fn every_source_client_creation_uses_the_verified_tls_policy() {
    use mongodb::options::Tls;

    let limit = READER_STARTUP_TIMEOUT;
    let defaults = source_client_options("mongodb://localhost:27017", limit)
        .await
        .unwrap();
    assert!(matches!(defaults.tls, Some(Tls::Enabled(_))));
    let explicit_plaintext = source_client_options("mongodb://localhost:27017/?tls=false", limit)
        .await
        .unwrap();
    assert_eq!(explicit_plaintext.tls, Some(Tls::Disabled));
    let error = source_client_options(
        "mongodb://localhost:27017/?tls=true&tlsAllowInvalidCertificates=true",
        limit,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("tlsInsecure"), "{error}");

    let capped = source_client_options(
        "mongodb://localhost:27017/?connectTimeoutMS=600000&serverSelectionTimeoutMS=600000",
        limit,
    )
    .await
    .unwrap();
    assert_eq!(capped.connect_timeout, Some(limit));
    assert_eq!(capped.server_selection_timeout, Some(limit));
}

#[test]
fn cursor_options_execute_supported_source_configuration() {
    let mut config = MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "events");
    config.full_document_mode = FullDocumentMode::RequirePostImage;
    config.max_buffered_bytes = 64 * 64 * 1024;

    let initial = change_stream_options(&config, None);
    assert!(matches!(
        initial.full_document,
        Some(mongodb::options::FullDocumentType::Required)
    ));
    assert_eq!(initial.batch_size, Some(64));
    assert_eq!(initial.show_expanded_events, Some(true));
    assert_eq!(
        bootstrap_change_stream_options(&config, None).batch_size,
        Some(0)
    );

    let token: mongodb::change_stream::event::ResumeToken =
        serde_json::from_str(r#"{"_data":"token"}"#).unwrap();
    let resumed = change_stream_options(
        &config,
        Some(&MongoResumePosition::ResumeAfter(token.clone())),
    );
    assert!(resumed.resume_after.is_some() && resumed.start_after.is_none());
    let restarted = change_stream_options(&config, Some(&MongoResumePosition::StartAfter(token)));
    assert!(restarted.start_after.is_some() && restarted.resume_after.is_none());
    let at = mongodb::bson::Timestamp {
        time: 5,
        increment: 1,
    };
    let snapshot = change_stream_options(&config, Some(&MongoResumePosition::StartAt(at)));
    assert_eq!(
        snapshot.start_at_operation_time,
        Some(mongodb::bson::Timestamp {
            time: 5,
            increment: 2
        }),
        "the copy at the snapshot time already holds that time's writes"
    );
    let last = mongodb::bson::Timestamp {
        time: 5,
        increment: u32::MAX,
    };
    assert_eq!(
        change_stream_options(&config, Some(&MongoResumePosition::StartAt(last)))
            .start_at_operation_time,
        Some(mongodb::bson::Timestamp {
            time: 6,
            increment: 0
        })
    );
}

#[test]
fn only_a_changelog_cursor_requests_pre_images() {
    let changelog = change_stream_options(&changelog_config(), None);
    assert!(matches!(
        changelog.full_document_before_change,
        Some(mongodb::options::FullDocumentBeforeChangeType::Required)
    ));
    let document = change_stream_options(&document_config(), None);
    assert!(document.full_document_before_change.is_none());
}

#[test]
fn a_changelog_retracts_pre_images_and_adds_post_images_in_order() {
    let mut source = changelog_source();
    enqueue(
        &mut source,
        snapshot_row(&doc! { "_id": "s", "name": "copied" }),
    );
    enqueue(
        &mut source,
        BufferedMongoPayload::SnapshotComplete { copied: None },
    );
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at: mongodb::bson::Timestamp {
                time: 1,
                increment: 1,
            },
            after_key: None,
        }),
    ));
    enqueue(&mut source, put("t1", "insert", "a", "first"));
    enqueue(&mut source, imaged("t2", "update", "a", "first", "second"));
    enqueue(
        &mut source,
        change(
            "t3",
            "createIndexes",
            doc! { "operationDescription": { "indexes": [] } },
        ),
    );
    enqueue(&mut source, imaged("t4", "replace", "a", "second", "third"));
    enqueue(
        &mut source,
        change(
            "t5",
            "delete",
            doc! {
                "documentKey": { "_id": "a" },
                "fullDocumentBeforeChange": { "_id": "a", "name": "third", "age": 42_i64 },
            },
        ),
    );

    let batch = source.drain_to_batch(100).unwrap().unwrap();
    assert!(batch.mutations().is_none(), "weights replace mutations");
    let records = batch.records.clone();
    let names = strings(&records, "name");
    let names: Vec<&str> = (0..records.num_rows())
        .map(|row| names.value(row))
        .collect();
    assert_eq!(
        names,
        ["copied", "first", "first", "second", "second", "third", "third"]
    );
    let weights = records
        .column(records.schema().index_of("__weight").unwrap())
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(weights.values(), &[1, 1, -1, 1, -1, 1, -1]);
    let positions = batch.row_positions().unwrap();
    let orders: Vec<u64> = (0..records.num_rows())
        .map(|row| u64::from_be_bytes(positions.order_key().value(row).try_into().unwrap()))
        .collect();
    assert_eq!(orders, [0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("7"));
}

#[test]
fn changelog_sequences_do_not_depend_on_poll_size() {
    let collect = |poll: usize| {
        let mut source = changelog_source();
        for event in [
            put("t1", "insert", "a", "1"),
            imaged("t2", "update", "a", "1", "2"),
            imaged("t3", "update", "a", "2", "3"),
        ] {
            enqueue(&mut source, event);
        }
        let mut weights = Vec::new();
        while !source.event_buffer.is_empty() {
            if let Some(batch) = source.drain_to_batch(poll).unwrap() {
                let column = batch.records.column(3);
                let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
                weights.extend_from_slice(column.values());
            }
        }
        (weights, source.checkpoint())
    };
    let (one, one_checkpoint) = collect(1);
    let (all, all_checkpoint) = collect(100);
    assert_eq!(one, [1, -1, 1, -1, 1]);
    assert_eq!(one, all);
    assert_eq!(one_checkpoint, all_checkpoint);
}

#[test]
fn a_changelog_never_treats_a_missing_pre_image_as_nothing_to_retract() {
    let mut source = changelog_source();
    enqueue(&mut source, put("t1", "update", "a", "after"));
    let error = source.drain_to_batch(1).unwrap_err();
    assert!(error.to_string().contains("no pre-image"), "{error}");
    assert!(!error.is_transient());
    assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("0"));
}

#[test]
fn a_changelog_is_a_full_changelog_that_needs_its_copy_and_both_images() {
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let mut changelog = valid_connector_config();
    changelog.set("output.mode", "changelog");
    changelog.set("full.document.mode", "required");
    let error = source.contract(&changelog).unwrap_err();
    assert!(
        error.to_string().contains("snapshot.mode=initial"),
        "{error}"
    );

    changelog.set("snapshot.mode", "initial");
    let contract = source.contract(&changelog).unwrap();
    assert_eq!(contract.input_mode, SourceInputMode::FullChangelog);
    assert_eq!(contract.consistency, SourceConsistency::CommitCoupled);
    assert_eq!(
        contract.row_positions,
        crate::connector::SourceRowPositionCapability::OrderedDeterministic
    );

    let mut delta = changelog.clone();
    delta.set("full.document.mode", "delta");
    assert!(source
        .contract(&delta)
        .unwrap_err()
        .to_string()
        .contains("full.document.mode=required"));
    let mut timed = changelog.clone();
    timed.set("change.time.column", "changed_at");
    assert!(source
        .contract(&timed)
        .unwrap_err()
        .to_string()
        .contains("output.mode=document"));

    let identity = source
        .recovery_identity_options(&changelog)
        .unwrap()
        .unwrap();
    assert_eq!(
        identity.get("wire.protocol").map(String::as_str),
        Some("change-stream-changelog-v1")
    );
}

#[test]
fn an_insert_stream_appends_inserts_skips_deletes_and_stops_at_a_change() {
    let mut source = insert_source(insert_config());
    enqueue(&mut source, put("t1", "insert", "a", "first"));
    enqueue(&mut source, delete("t2", "a"));
    enqueue(&mut source, put("t3", "insert", "b", "second"));
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert!(batch.mutations().is_none(), "inserted rows are appended");
    assert_eq!(
        strings(&batch.records, "name").iter().collect::<Vec<_>>(),
        [Some("first"), Some("second")],
        "a delete retracts nothing"
    );
    assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("2"));
    assert_eq!(source.metrics.deletes.get(), 1);

    for (operation, named) in [("update", "Update"), ("replace", "Replace")] {
        enqueue(&mut source, put("t4", operation, "b", "changed"));
        let error = source.drain_to_batch(10).unwrap_err();
        for expected in [
            "output.mode=insert",
            &format!("the {named} of document"),
            r#"{"_id":"b"}"#,
            "output.mode=changelog",
        ] {
            assert!(error.to_string().contains(expected), "{error}");
        }
        assert!(!error.is_transient());
        assert_eq!(source.checkpoint().get_offset(SEQUENCE_OFFSET), Some("2"));
        source.event_buffer.clear();
    }
}

#[test]
fn an_insert_copy_appends_each_copied_document() {
    let mut config = insert_config();
    config.snapshot_mode = SnapshotMode::Initial;
    let mut source = insert_source(config);
    enqueue(
        &mut source,
        snapshot_row(&doc! { "_id": "s", "name": "copied" }),
    );
    enqueue(
        &mut source,
        BufferedMongoPayload::SnapshotComplete { copied: None },
    );
    source.emitted = Some(EmittedPosition::starting_at(
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at: mongodb::bson::Timestamp {
                time: 1,
                increment: 1,
            },
            after_key: None,
        }),
    ));
    enqueue(&mut source, put("t1", "insert", "a", "streamed"));
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert!(batch.mutations().is_none());
    assert_eq!(
        strings(&batch.records, "name").iter().collect::<Vec<_>>(),
        [Some("copied"), Some("streamed")]
    );
}

#[test]
fn an_insert_stream_is_append_only_and_needs_no_images() {
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let mut insert = valid_connector_config();
    insert.set("output.mode", "insert");
    let contract = source.contract(&insert).unwrap();
    assert_eq!(contract.input_mode, SourceInputMode::AppendOnly);
    assert_eq!(contract.consistency, SourceConsistency::Replayable);
    assert_eq!(
        contract.row_positions,
        crate::connector::SourceRowPositionCapability::OrderedDeterministic
    );
    assert_eq!(
        source
            .recovery_identity_options(&insert)
            .unwrap()
            .unwrap()
            .get("wire.protocol")
            .map(String::as_str),
        Some("change-stream-insert-v1")
    );

    let mut timed = insert.clone();
    timed.set("change.time.column", "inserted_at");
    source.contract(&timed).unwrap();
    timed.set("snapshot.mode", "initial");
    assert!(source
        .contract(&timed)
        .unwrap_err()
        .to_string()
        .contains("copied document carries no insert time"));

    let mut filtered = insert;
    filtered.set("pipeline", r#"[{"$match":{"operationType":"insert"}}]"#);
    assert!(source
        .contract(&filtered)
        .unwrap_err()
        .to_string()
        .contains("pipeline"));
}

#[test]
fn an_insert_cursor_requests_no_images() {
    let options = change_stream_options(&insert_config(), None);
    assert!(options.full_document.is_none() && options.full_document_before_change.is_none());
}

// ── Lifecycle, cancellation, and ownership ──

#[tokio::test]
async fn invalid_resume_checkpoint_fails_before_network_io() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let error = source
        .start(
            SourceStart::new(
                ConnectorConfig::new("mongodb-cdc"),
                SourcePosition::Resume {
                    attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(11),
                    checkpoint: SourceCheckpoint::new(),
                },
                crate::connector::DeliveryGuarantee::BestEffort,
            )
            .unwrap(),
        )
        .await
        .expect_err("an unbound empty checkpoint must be rejected");
    assert!(error.to_string().contains("checkpoint identity"));
    assert_eq!(source.state, ConnectorState::Created);
}

#[tokio::test]
async fn document_mode_start_requires_a_declared_keyed_projection() {
    let mut source = MongoDbCdcSource::new(MongoDbSourceConfig::default(), None);
    let mut config = valid_connector_config();
    config.set("output.mode", "document");
    config.set("full.document.mode", "required");
    let error = source
        .start(
            SourceStart::new(
                config,
                SourcePosition::Initial,
                crate::connector::DeliveryGuarantee::AtLeastOnce,
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("declared columns"), "{error}");
}

#[tokio::test]
async fn repeated_start_is_rejected_before_network_io() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    source.state = ConnectorState::Running;
    let error = source
        .start(
            SourceStart::new(
                ConnectorConfig::new("mongodb-cdc"),
                SourcePosition::Initial,
                crate::connector::DeliveryGuarantee::BestEffort,
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, ConnectorError::InvalidState { .. }));
}

#[tokio::test]
async fn close_interrupts_a_reader_blocked_on_a_full_queue() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let (tx, rx) = crossfire::mpsc::bounded_async::<BufferedMongoEvent>(1);
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let item = |shutdown_rx: &mut tokio::sync::watch::Receiver<bool>| {
        let payload = put("t", "insert", "a", "x");
        let bytes = buffered_retained_bytes(&payload).unwrap();
        let budget = Arc::clone(&source.byte_budget);
        let max = source.config.max_buffered_bytes;
        let mut shutdown_rx = shutdown_rx.clone();
        async move {
            let permit = acquire_mongo_byte_permit(bytes, &budget, max, &mut shutdown_rx)
                .await
                .unwrap()
                .unwrap();
            BufferedMongoEvent::new(payload, permit)
        }
    };
    let first = item(&mut shutdown_rx).await;
    tx.send(first).await.unwrap();
    let second = item(&mut shutdown_rx).await;
    let blocked_tx = tx.clone();
    let handle = tokio::spawn(async move {
        assert!(!send_event_or_shutdown(&blocked_tx, second, &mut shutdown_rx).await);
    });
    drop(tx);

    source.event_rx = Some(rx);
    source.reader_shutdown = Some(shutdown_tx);
    source.reader_handle = Some(handle);

    tokio::time::timeout(std::time::Duration::from_millis(250), source.close())
        .await
        .expect("close must not wait for queue capacity")
        .unwrap();
    assert!(source.event_rx.is_none());
    assert_eq!(
        source.byte_budget.available_permits(),
        source.config.max_buffered_bytes
    );
}

#[tokio::test]
async fn cancelling_close_preserves_the_tracked_reader_for_retry() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let terminal = source.terminal_task_tracker().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let release = Arc::new(Notify::new());
    let task_release = Arc::clone(&release);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let reader_guard = source.task_owner.track().unwrap();
    source.reader_shutdown = Some(shutdown_tx);
    source.reader_handle = Some(tokio::spawn(async move {
        let _reader_guard = reader_guard;
        let _ = started_tx.send(());
        task_release.notified().await;
    }));
    started_rx.await.expect("reader task did not start");

    let mut close = Box::pin(source.close());
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut close)
            .await
            .is_err()
    );
    drop(close);
    assert!(source.reader_handle.is_some());
    assert!(*shutdown_rx.borrow());

    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), source.close())
        .await
        .expect("retry close must join the retained reader")
        .unwrap();
    drop(source);
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        terminal.wait_terminated(),
    )
    .await
    .expect("tracker must resolve after retry close joins the reader");
}

#[tokio::test(start_paused = true)]
async fn close_deadline_leaves_a_tracked_reaper_until_reader_exit() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let terminal = source.terminal_task_tracker().unwrap();
    let release = Arc::new(Notify::new());
    let task_release = Arc::clone(&release);
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let reader_guard = source.task_owner.track().unwrap();
    source.reader_handle = Some(tokio::spawn(async move {
        let _reader_guard = reader_guard;
        let _drop_signal = TaskDropSignal(Some(dropped_tx));
        task_release.notified().await;
    }));

    source.close().await.unwrap();
    drop(source);
    assert!(!terminal.is_terminated());
    release.notify_one();
    dropped_rx.await.unwrap();
    terminal.wait_terminated().await;
}

#[tokio::test]
async fn drop_signals_and_tracks_the_owned_reader() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let terminal = source.terminal_task_tracker().unwrap();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let reader_guard = source.task_owner.track().unwrap();
    source.reader_shutdown = Some(shutdown_tx);
    source.reader_handle = Some(tokio::spawn(async move {
        let _reader_guard = reader_guard;
        let _drop_signal = TaskDropSignal(Some(dropped_tx));
        let _ = shutdown_rx.changed().await;
    }));
    tokio::task::yield_now().await;

    drop(source);
    tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
        .await
        .expect("drop must stop the reader")
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        terminal.wait_terminated(),
    )
    .await
    .expect("MongoDB source tracker outlived its completed reader");
}

#[test]
fn tracker_covers_a_reader_destroyed_before_first_poll_on_another_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let terminal = source.terminal_task_tracker().unwrap();
    let reader_guard = source.task_owner.track().unwrap();
    let (shutdown_tx, _shutdown_rx) = tokio::sync::watch::channel(false);
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let drop_signal = TaskDropSignal(Some(dropped_tx));
    source.reader_shutdown = Some(shutdown_tx);
    source.reader_handle = Some(runtime.spawn(async move {
        let _reader_guard = reader_guard;
        let _drop_signal = drop_signal;
        std::future::pending::<()>().await;
    }));

    drop(source);
    assert!(!terminal.is_terminated());
    drop(runtime);

    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    observer.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("runtime destruction must drop the unpolled reader promptly")
            .expect("unpolled reader drop signal was lost");
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            terminal.wait_terminated(),
        )
        .await
        .expect("tracker must resolve across runtimes");
    });
}

#[tokio::test]
async fn byte_budget_wait_is_cancelled_by_shutdown() {
    let source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let held = Arc::clone(&source.byte_budget)
        .acquire_many_owned(u32::try_from(source.config.max_buffered_bytes).unwrap())
        .await
        .unwrap();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let acquire = acquire_mongo_byte_permit(
        1024,
        &source.byte_budget,
        source.config.max_buffered_bytes,
        &mut shutdown_rx,
    );
    tokio::pin!(acquire);
    tokio::select! {
        _ = &mut acquire => panic!("byte-budget wait completed unexpectedly"),
        () = tokio::task::yield_now() => {}
    }
    shutdown_tx.send(true).unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut acquire)
            .await
            .expect("shutdown must cancel byte-budget wait")
            .unwrap()
            .is_none()
    );
    drop(held);
}

#[tokio::test]
async fn oversize_items_fail_instead_of_waiting_forever() {
    let source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let (_shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let error = acquire_mongo_byte_permit(
        source.config.max_buffered_bytes + 1,
        &source.byte_budget,
        source.config.max_buffered_bytes,
        &mut shutdown_rx,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("max.buffered.bytes"), "{error}");
    assert!(!error.is_transient());
}

#[tokio::test]
async fn terminal_reader_error_preserves_classification_outside_the_event_queue() {
    let mut source = MongoDbCdcSource::new(
        MongoDbSourceConfig::new("mongodb://localhost:27017", "db", "coll"),
        None,
    );
    let (error_tx, error_rx) = tokio::sync::watch::channel(None);
    source.reader_error = Some(error_rx);
    error_tx.send_replace(Some(MongoReaderFailure::Configuration(
        "reader failed".to_string(),
    )));
    let error = source.poll_batch(1).await.unwrap_err();
    assert!(error.to_string().contains("reader failed"));
    assert!(!error.is_transient());
}

#[tokio::test(start_paused = true)]
async fn reader_admission_timeout_signals_and_joins_the_candidate() {
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
    let mut handle = tokio::spawn(async move {
        let _ready_tx = ready_tx;
        shutdown_rx.changed().await.unwrap();
        let _ = stopped_tx.send(());
    });
    let error = await_mongo_reader_ready(ready_rx, &shutdown_tx, &mut handle)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("startup deadline"), "{error}");
    stopped_rx.await.unwrap();
    assert!(handle.is_finished());
}

#[tokio::test]
async fn cancelling_admission_signals_its_candidate() {
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let _drop_signal = TaskDropSignal(Some(dropped_tx));
        let _ = shutdown_rx.changed().await;
    });
    tokio::task::yield_now().await;
    drop(MongoReaderAdmissionGuard::new(shutdown_tx.clone()));
    dropped_rx.await.unwrap();
    assert!(*shutdown_tx.borrow());
    handle.await.unwrap();
}

#[tokio::test]
async fn an_unreachable_server_error_names_the_tls_default() {
    let mut config = valid_connector_config();
    config.set(
        "connection.uri",
        "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50",
    );
    let error = super::schema_resolution::resolve(&config, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("tls=false"), "{error}");
}

#[tokio::test]
async fn failed_reader_admission_preserves_state_and_allows_same_instance_retry() {
    let mut original = MongoDbSourceConfig::new("mongodb://localhost:27017", "original", "events");
    original.max_buffered_bytes = 32 * 1024 * 1024;
    let mut source = admitted_source(original);
    let original_config = serde_json::to_value(&source.config).unwrap();
    let original_checkpoint = source.checkpoint();
    let original_budget = Arc::clone(&source.byte_budget);

    let mut candidate = valid_connector_config();
    candidate.set("connection.uri", "http://localhost:27017");
    candidate.set("collection", "changes");
    let candidate_config = MongoDbSourceConfig::from_config(&candidate).unwrap();
    let checkpoint = recovery_checkpoint(
        &candidate_config,
        &[
            (RESUME_TOKEN_OFFSET, r#"{"_data":"candidate"}"#),
            (SEQUENCE_OFFSET, "0"),
        ],
    );
    for position in [
        SourcePosition::Resume {
            attempt: laminar_core::checkpoint::CheckpointAttempt::canonical(11),
            checkpoint,
        },
        SourcePosition::Initial,
    ] {
        let error = source
            .start(
                SourceStart::new(
                    candidate.clone(),
                    position,
                    crate::connector::DeliveryGuarantee::BestEffort,
                )
                .unwrap(),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("parse URI"), "{error}");
        assert!(!error.is_transient());
        assert_eq!(source.state, ConnectorState::Created);
        assert_eq!(
            serde_json::to_value(&source.config).unwrap(),
            original_config
        );
        assert_eq!(source.checkpoint(), original_checkpoint);
        assert!(Arc::ptr_eq(&source.byte_budget, &original_budget));
        assert!(source.reader_handle.is_none());
    }
}

#[test]
fn canonical_extended_json_preserves_document_field_order() {
    let raw = RawDocumentBuf::from_document(&doc! { "z": 1, "a": 2, "m": 3 }).unwrap();
    assert_eq!(
        crate::mongodb::change_event::canonical_document_extjson(&raw).unwrap(),
        r#"{"z":{"$numberInt":"1"},"a":{"$numberInt":"2"},"m":{"$numberInt":"3"}}"#,
        "document keys compare by field order; canonical text must not sort them"
    );
}

#[test]
fn the_change_time_column_is_document_only_and_enters_the_identity_only_when_set() {
    let mut history = valid_connector_config();
    history.set("change.time.column", "changed_at");
    let error = MongoDbSourceConfig::from_config(&history).unwrap_err();
    assert!(error.to_string().contains("change.time.column"), "{error}");

    let mut document = valid_connector_config();
    document.set("output.mode", "document");
    document.set("full.document.mode", "required");
    let source = MongoDbCdcSource::new(MongoDbSourceConfig::from_config(&document).unwrap(), None);
    let unset = source
        .recovery_identity_options(&document)
        .unwrap()
        .unwrap();
    assert!(!unset.contains_key("change.time.column"));
    document.set("change.time.column", "changed_at");
    let set = source
        .recovery_identity_options(&document)
        .unwrap()
        .unwrap();
    assert_eq!(
        set.get("change.time.column").map(String::as_str),
        Some("changed_at")
    );
}

/// Tokens captured from MongoDB 6.0 (`2B02` token version) and 8.0 (`2B04`) replica sets.
const POST_BATCH_TOKEN_6_0: &str = r#"{"_data":"826B204F5600001DDE2B0229296E04"}"#;
const POST_BATCH_TOKEN_8_0: &str = r#"{"_data":"826B204F56000019C02B0429296E1404"}"#;
const EVENT_TOKEN_8_0: &str = r#"{"_data":"826B204F67000000012B042C0100296E5A1004DAE39A13C09242178C0A9166E18B53C4463C6F7065726174696F6E54797065003C696E736572740046646F63756D656E744B65790046645F696400646B204F5835024490B3622702000004"}"#;
const QUIET_AT: u32 = 1_700_000_010;

/// An insert stream of `_id`, `name` and the `TIMESTAMP NOT NULL` column `time_column`, with
/// the floor `config` sets up.
fn quiet_insert_source(config: MongoDbSourceConfig, time_column: &str) -> MongoDbCdcSource {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new(
            time_column,
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let mut source = projected_source(config, &schema);
    source.cluster_time_floor = ClusterTimeFloor::new(&source.config, &anchor().position);
    source
}

/// An insert stream stamping each change's time into `changed_at`, advanced while quiet when
/// `idle_advance` is set.
fn idle_insert_source(idle_advance: bool) -> MongoDbCdcSource {
    let mut config = insert_config();
    config.change_time_column = Some("changed_at".into());
    config.change_time_idle_advance = idle_advance;
    quiet_insert_source(config, "changed_at")
}

fn post_batch(time: u32) -> BufferedMongoPayload {
    BufferedMongoPayload::HighWatermark {
        token: format!(r#"{{"_data":"82{time:08X}000000012B0429296E1404"}}"#),
        requires_start_after: false,
    }
}

/// An insert at cluster time `cluster_second` stamped `wall_ms` by the member's clock.
fn stamped_insert(
    token: &str,
    id: &str,
    cluster_second: u32,
    wall_ms: i64,
) -> BufferedMongoPayload {
    change(
        token,
        "insert",
        doc! {
            "documentKey": { "_id": id },
            "fullDocument": { "_id": id, "name": "n" },
            "clusterTime": Timestamp { time: cluster_second, increment: 1 },
            "wallTime": mongodb::bson::DateTime::from_millis(wall_ms),
        },
    )
}

fn changed_at(batch: &arrow_array::RecordBatch) -> Vec<i64> {
    typed_column::<arrow_array::TimestampMillisecondArray>(batch, "changed_at")
        .values()
        .to_vec()
}

#[test]
fn a_resume_token_gives_its_cluster_time_on_mongodb_6_to_8() {
    let at = |token: &str| checkpoint::resume_token_cluster_time(token);
    assert_eq!(
        at(POST_BATCH_TOKEN_6_0),
        Some(Timestamp {
            time: 0x6B20_4F56,
            increment: 0x1DDE
        })
    );
    assert_eq!(
        at(POST_BATCH_TOKEN_8_0),
        Some(Timestamp {
            time: 0x6B20_4F56,
            increment: 0x19C0
        })
    );
    assert_eq!(
        at(EVENT_TOKEN_8_0),
        Some(Timestamp {
            time: 0x6B20_4F67,
            increment: 1
        })
    );
    for unknown in [
        r#"{"_data":"0A6B204F5600001DDE2B02"}"#,
        r#"{"_data":"826B204F"}"#,
        r#"{"_data":"82ZZ204F5600001DDE2B02"}"#,
        r#"{"_data":"82éééééééé2B02"}"#,
        r#"{"_data":1}"#,
        r#"{"other":"826B204F5600001DDE2B02"}"#,
        "not json",
    ] {
        assert_eq!(at(unknown), None, "{unknown}");
    }
}

#[test]
fn the_idle_switch_needs_the_change_time_column_and_follows_the_singleton_placement() {
    let mut document = valid_connector_config();
    document.set("output.mode", "document");
    document.set("full.document.mode", "required");
    let mut advancing = document.clone();
    advancing.set("change.time.idle.advance", "true");
    let error = MongoDbSourceConfig::from_config(&advancing).unwrap_err();
    assert!(
        error.to_string().contains("requires change.time.column"),
        "{error}"
    );

    document.set("change.time.column", "changed_at");
    advancing.set("change.time.column", "changed_at");
    let config = MongoDbSourceConfig::from_config(&advancing).unwrap();
    let source = MongoDbCdcSource::new(config, None);
    let advancing_identity = source
        .recovery_identity_options(&advancing)
        .unwrap()
        .unwrap();
    assert_eq!(
        advancing_identity
            .get("change.time.idle.advance")
            .map(String::as_str),
        Some("true"),
        "lifted change times are part of what a checkpoint replays"
    );
    let mut off = document.clone();
    off.set("change.time.idle.advance", "false");
    assert_eq!(
        source.recovery_identity_options(&off).unwrap(),
        source.recovery_identity_options(&document).unwrap(),
        "sources without the switch keep their stored identity"
    );
    assert!(
        source
            .contract(&advancing)
            .unwrap()
            .supports_cluster_singleton_placement(),
        "one node at a time follows the change stream and reports its floor"
    );
    let mut copying = advancing.clone();
    copying.set("snapshot.mode", "initial");
    let mut inserting = advancing;
    inserting.set("output.mode", "insert");
    for config in [&copying, &inserting] {
        let contract = source.contract(config).unwrap();
        assert!(!contract.supports_cluster_singleton_placement());
        assert!(contract
            .cluster_singleton_refusal()
            .is_some_and(|refusal| refusal.contains("change.time.idle.advance")));
        assert!(
            serde_json::to_value(contract)
                .unwrap()
                .get("cluster_singleton_refusal")
                .is_none(),
            "topology digests hash the contract; the refusal wording must stay out of them"
        );
    }
}

#[test]
fn a_quiet_collection_reports_the_resume_token_second() {
    let mut source = idle_insert_source(true);
    enqueue(&mut source, post_batch(QUIET_AT));
    let mut batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(batch.num_rows(), 0);
    let floor = batch.take_event_time_floor().unwrap();
    assert_eq!(floor.column(), "changed_at");
    assert_eq!(floor.timestamp_ms(), i64::from(QUIET_AT) * 1_000);
    assert!(source
        .checkpoint()
        .get_offset(RESUME_TOKEN_OFFSET)
        .is_some_and(|token| token.contains(&format!("{QUIET_AT:08X}"))));

    enqueue(&mut source, post_batch(QUIET_AT));
    assert!(
        source.drain_to_batch(10).unwrap().is_none(),
        "a token in the same second raises nothing"
    );

    let wall_ms = i64::from(QUIET_AT + 2) * 1_000 + 250;
    enqueue(
        &mut source,
        stamped_insert("change", "a", QUIET_AT + 2, wall_ms),
    );
    enqueue(&mut source, post_batch(QUIET_AT + 10));
    let mut batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(changed_at(&batch.records), [wall_ms]);
    assert_eq!(
        batch
            .take_event_time_floor()
            .map(|floor| floor.timestamp_ms()),
        Some(i64::from(QUIET_AT + 10) * 1_000)
    );
}

#[test]
fn without_the_switch_or_a_readable_token_a_quiet_collection_moves_only_the_cursor() {
    let mut source = idle_insert_source(false);
    enqueue(&mut source, post_batch(QUIET_AT));
    assert!(source.drain_to_batch(10).unwrap().is_none());

    let mut source = idle_insert_source(true);
    enqueue(
        &mut source,
        BufferedMongoPayload::HighWatermark {
            token: r#"{"_data":"FF00"}"#.into(),
            requires_start_after: false,
        },
    );
    assert!(source.drain_to_batch(10).unwrap().is_none());
    assert_eq!(
        source.checkpoint().get_offset(RESUME_TOKEN_OFFSET),
        Some(r#"{"_data":"FF00"}"#)
    );
}

#[test]
fn a_document_time_needs_its_lag_and_a_new_insert_stream() {
    let mut insert = valid_connector_config();
    insert.set("output.mode", "insert");
    let refused = |config: &ConnectorConfig, reason: &str| {
        let error = MongoDbSourceConfig::from_config(config).unwrap_err();
        assert!(error.to_string().contains(reason), "{reason}: {error}");
    };
    let mut column_only = insert.clone();
    column_only.set("event.time.idle.column", "ts");
    refused(&column_only, "set together");
    let mut lag_only = insert.clone();
    lag_only.set("event.time.idle.max.lag.ms", "5000");
    refused(&lag_only, "set together");

    let mut declared = column_only.clone();
    declared.set("event.time.idle.max.lag.ms", "5000");
    let config = MongoDbSourceConfig::from_config(&declared).unwrap();
    assert_eq!(
        config.event_time_idle,
        Some(crate::mongodb::IdleEventTime {
            column: "ts".into(),
            max_lag_ms: 5_000
        })
    );
    let source = MongoDbCdcSource::new(config, None);
    assert_eq!(
        source.recovery_identity_options(&declared).unwrap(),
        source.recovery_identity_options(&insert).unwrap(),
        "the floor changes neither the rows nor the position a checkpoint replays"
    );
    assert!(source
        .contract(&declared)
        .unwrap()
        .cluster_singleton_refusal()
        .is_some_and(|refusal| refusal.contains("event.time.idle.column")));

    let mut copying = declared.clone();
    copying.set("snapshot.mode", "initial");
    refused(&copying, "snapshot.mode=never");
    let mut document = declared.clone();
    document.set("output.mode", "document");
    document.set("full.document.mode", "required");
    refused(&document, "requires output.mode=insert");
    let mut both = declared.clone();
    both.set("change.time.column", "changed_at");
    both.set("change.time.idle.advance", "true");
    refused(&both, "cannot be combined");
    let mut shared = declared.clone();
    shared.set("change.time.column", "ts");
    refused(&shared, "listed twice");
    let mut too_long = declared;
    too_long.set("event.time.idle.max.lag.ms", "86400001");
    refused(&too_long, "at most 86400000");
}

#[test]
fn a_quiet_collection_reports_the_token_second_less_the_declared_lag() {
    let mut config = insert_config();
    config.event_time_idle = Some(crate::mongodb::IdleEventTime {
        column: "ts".into(),
        max_lag_ms: 5_000,
    });
    let mut source = quiet_insert_source(config, "ts");
    enqueue(&mut source, post_batch(QUIET_AT));
    let mut batch = source.drain_to_batch(10).unwrap().unwrap();
    let floor = batch.take_event_time_floor().unwrap();
    assert_eq!(floor.column(), "ts");
    assert_eq!(floor.timestamp_ms(), i64::from(QUIET_AT) * 1_000 - 5_000);

    // Behind the floor in cluster time and wall time alike: a stamped change time would stop the
    // source here, a declared lag leaves the document to the engine's late-row filter.
    let behind_ms = i64::from(QUIET_AT) * 1_000 - 60_000;
    enqueue(
        &mut source,
        change(
            "behind",
            "insert",
            doc! {
                "documentKey": { "_id": "old" },
                "fullDocument": {
                    "_id": "old",
                    "ts": mongodb::bson::DateTime::from_millis(behind_ms),
                },
                "clusterTime": Timestamp { time: QUIET_AT - 60, increment: 1 },
                "wallTime": mongodb::bson::DateTime::from_millis(behind_ms),
            },
        ),
    );
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(
        typed_column::<arrow_array::TimestampMillisecondArray>(&batch.records, "ts").values(),
        &[behind_ms]
    );
}

#[test]
fn a_change_is_stamped_at_its_wall_time_lifted_to_its_cluster_second() {
    let second_ms = i64::from(QUIET_AT) * 1_000;
    let mut source = idle_insert_source(true);
    enqueue(
        &mut source,
        stamped_insert("ahead", "a", QUIET_AT, second_ms + 640),
    );
    enqueue(
        &mut source,
        stamped_insert("behind", "b", QUIET_AT, second_ms - 3_000),
    );
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(
        changed_at(&batch.records),
        [second_ms + 640, second_ms],
        "a slow member's clock is lifted to the cluster second"
    );

    let mut source = idle_insert_source(false);
    enqueue(
        &mut source,
        stamped_insert("behind", "b", QUIET_AT, second_ms - 3_000),
    );
    let batch = source.drain_to_batch(10).unwrap().unwrap();
    assert_eq!(changed_at(&batch.records), [second_ms - 3_000]);

    let mut source = idle_insert_source(true);
    let floor = source.cluster_time_floor.take().unwrap();
    let error = floor.stamp(None, Some(second_ms)).unwrap_err();
    assert!(!error.is_transient());
    assert!(error.to_string().contains("without clusterTime"), "{error}");
    assert_eq!(
        floor.stamp(None, None).unwrap(),
        None,
        "the projection refuses a change without a wall time"
    );
}

#[test]
fn a_change_behind_its_resume_token_stops_the_source() {
    let mut source = idle_insert_source(true);
    enqueue(&mut source, post_batch(QUIET_AT));
    source.drain_to_batch(10).unwrap().unwrap();
    let floor = i64::from(QUIET_AT) * 1_000;

    enqueue(
        &mut source,
        stamped_insert("lifted", "a", QUIET_AT, floor - 3_000),
    );
    assert_eq!(
        changed_at(&source.drain_to_batch(10).unwrap().unwrap().records),
        [floor]
    );
    enqueue(
        &mut source,
        stamped_insert("behind", "b", QUIET_AT - 1, floor - 1),
    );
    let error = source.drain_to_batch(10).unwrap_err();
    assert!(!error.is_transient());
    assert!(
        error.to_string().contains("out of cluster-time order"),
        "{error}"
    );
    assert_eq!(source.event_buffer.len(), 1, "the queue stays intact");
}

/// A restart must neither fall behind an event time a committed cut already used nor admit a
/// change below it.
#[test]
fn every_cut_restores_the_floors_reported_before_it() {
    let mut source = idle_insert_source(true);
    let insert = |id: &str, second: u32| {
        let token = format!("82{second:08X}000000012B0429296E1404");
        stamped_insert(&token, id, second, i64::from(second) * 1_000 - 700)
    };
    enqueue(&mut source, post_batch(QUIET_AT));
    enqueue(&mut source, insert("a", QUIET_AT));
    enqueue(&mut source, insert("b", QUIET_AT + 2));
    enqueue(&mut source, post_batch(QUIET_AT + 5));
    enqueue(&mut source, post_batch(QUIET_AT + 6));
    enqueue(&mut source, insert("c", QUIET_AT + 6));

    let mut reported = 0;
    while let Some(mut batch) = source.drain_to_batch(1).unwrap() {
        if let Some(floor) = batch.take_event_time_floor() {
            assert!(floor.timestamp_ms() > reported, "floors only rise");
            reported = floor.timestamp_ms();
        }
        let cut = &source.emitted.as_ref().unwrap().position;
        let restored = ClusterTimeFloor::new(&source.config, cut).unwrap();
        let below = u32::try_from(reported / 1_000).unwrap() - 1;
        let at = |time| Some(Timestamp { time, increment: 1 });
        assert!(
            restored.stamp(at(below), Some(reported - 1)).is_err(),
            "the cut {cut:?} restores a floor below {reported}"
        );
    }
    assert!(source.event_buffer.is_empty());
    assert_eq!(reported, i64::from(QUIET_AT + 6) * 1_000);
}

#[test]
fn a_restored_position_bounds_the_changes_after_it() {
    let mut config = insert_config();
    config.change_time_column = Some("changed_at".into());
    config.change_time_idle_advance = true;
    let restored = |position| ClusterTimeFloor::new(&config, &position).unwrap();
    let before = |second: u32| {
        (
            Some(Timestamp {
                time: second - 1,
                increment: 1,
            }),
            Some(i64::from(second) * 1_000 - 1),
        )
    };

    let resumed = restored(MongoCheckpointPosition::Stream(
        StreamPosition::ResumeAfter(EVENT_TOKEN_8_0.into()),
    ));
    let (at, wall) = before(0x6B20_4F67);
    assert!(resumed.stamp(at, wall).is_err());
    assert!(resumed.stamp(at, wall.map(|ms| ms + 1)).is_ok());
    let started = restored(MongoCheckpointPosition::Stream(StreamPosition::StartAt(
        Timestamp {
            time: QUIET_AT,
            increment: 1,
        },
    )));
    let (at, wall) = before(QUIET_AT);
    assert!(started.stamp(at, wall).is_err());
    for unbounded in [
        MongoCheckpointPosition::Stream(StreamPosition::ResumeAfter(r#"{"_data":"FF00"}"#.into())),
        MongoCheckpointPosition::Snapshot(SnapshotCut {
            at: Timestamp {
                time: QUIET_AT,
                increment: 1,
            },
            after_key: None,
        }),
    ] {
        assert!(restored(unbounded).stamp(at, wall).is_ok());
    }
    let mut column_only = insert_config();
    column_only.change_time_column = Some("changed_at".into());
    assert!(ClusterTimeFloor::new(&column_only, &anchor().position).is_none());
}
