use super::*;
use crate::mongodb::ExactlyOnceConfig;
use arrow_array::builder::{BooleanBuilder, Int64Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::types::Int64Type;
use arrow_array::{
    new_null_array, Array as _, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeListArray, Float32Array, Int64Array, ListArray, StringArray, StructArray, UInt16Array,
    UInt32Array,
};
use arrow_schema::{Field, Schema};
use futures_util::FutureExt as _;
use mongodb::bson::{doc, Bson};

fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]))
}

fn test_batch(n: usize) -> RecordBatch {
    #[allow(clippy::cast_possible_wrap)]
    let ids: Vec<i64> = (0..n as i64).collect();
    let names: Vec<String> = (0..n).map(|i| format!("user_{i}")).collect();

    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn test_config() -> MongoDbSinkConfig {
    MongoDbSinkConfig::new("mongodb://localhost:27017", "db", "coll")
}

#[test]
fn test_new_sink() {
    let config = MongoDbSinkConfig::new("mongodb://localhost:27017", "db", "coll");
    let sink = MongoDbSink::new(test_schema(), config, None);
    assert_eq!(sink.buffered_rows(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_wait_before_bulk_task_first_poll_keeps_operation_tracked() {
    let sink = MongoDbSink::new(test_schema(), test_config(), None);
    let terminal = sink.terminal_task_tracker().unwrap();
    let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let task_polled = Arc::clone(&polled);
    let release = Arc::new(tokio::sync::Notify::new());
    let task_release = Arc::clone(&release);

    let wait = await_mongo_sink_operation(
        &sink.task_owner,
        tokio::time::Instant::now() + Duration::from_secs(60),
        async move {
            task_polled.store(true, std::sync::atomic::Ordering::Release);
            task_release.notified().await;
        },
    );
    assert!(
        wait.now_or_never().is_none(),
        "operation wait must still be pending"
    );
    assert!(
        !polled.load(std::sync::atomic::Ordering::Acquire),
        "the spawned bulk task must not have reached its first poll"
    );

    drop(sink);
    assert!(!terminal.is_terminated());
    tokio::task::yield_now().await;
    assert!(polled.load(std::sync::atomic::Ordering::Acquire));

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), terminal.wait_terminated())
        .await
        .expect("tracker must resolve only after the detached operation exits");
}

#[tokio::test]
async fn bulk_deadline_keeps_generation_non_terminal_until_operation_exit() {
    let sink = MongoDbSink::new(test_schema(), test_config(), None);
    let terminal = sink.terminal_task_tracker().unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let task_release = Arc::clone(&release);

    let outcome =
        await_mongo_sink_operation(&sink.task_owner, tokio::time::Instant::now(), async move {
            task_release.notified().await;
        })
        .await
        .unwrap();
    assert!(matches!(outcome, MongoOperationOutcome::Deadline));

    drop(sink);
    assert!(!terminal.is_terminated());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), terminal.wait_terminated())
        .await
        .expect("deadline must not publish terminal state before the operation exits");
}

#[test]
fn mongo_bulk_failure_classification_table() {
    use MongoBulkDisposition::{DefinitelyNotApplied, OutcomeUnknown};
    use MongoBulkFailureShape::{
        Bulk, Command, Deadline, Transport, Unknown, WriteConcern, WriteRejected,
    };

    let facts = |shape, no_writes, retryable_signal| MongoBulkFailureFacts {
        no_writes,
        retryable_signal,
        shape,
    };
    let bulk = |partial, write_errors, write_concern_errors| Bulk {
        partial,
        write_errors,
        write_concern_errors,
    };

    let cases = [
        (
            "no writes performed",
            facts(Transport, true, true),
            DefinitelyNotApplied { retryable: true },
        ),
        (
            "partial permanent rejection",
            facts(bulk(true, true, false), false, false),
            OutcomeUnknown { retryable: false },
        ),
        (
            "partial transport failure",
            // The nested retry wrote nothing, but an earlier wire batch still succeeded.
            facts(bulk(true, false, false), true, true),
            OutcomeUnknown { retryable: true },
        ),
        (
            "deadline",
            facts(Deadline, false, true),
            OutcomeUnknown { retryable: true },
        ),
        (
            "first ordered write rejected",
            facts(bulk(false, true, false), false, false),
            DefinitelyNotApplied { retryable: false },
        ),
        (
            "unknown terminal failure",
            facts(Unknown, false, false),
            OutcomeUnknown { retryable: false },
        ),
        (
            "retryable write concern failure",
            facts(WriteConcern, false, true),
            OutcomeUnknown { retryable: true },
        ),
        (
            "retryable server rejection",
            facts(Command, false, true),
            OutcomeUnknown { retryable: true },
        ),
        (
            "per-item write rejection",
            facts(WriteRejected, false, false),
            DefinitelyNotApplied { retryable: false },
        ),
    ];

    for (name, facts, expected) in cases {
        assert_eq!(classify_mongo_bulk_facts(facts), expected, "{name}");
    }
}

#[test]
fn later_chunk_failure_preserves_partial_application() {
    let completed = WriteResult::new(7, 256);
    let error = mongo_partial_batch_error(
        &completed,
        ConnectorError::ConfigurationError("later chunk rejected".into()),
    );
    assert!(error.is_outcome_unknown());
    assert!(!error.is_transient());
    assert!(error.to_string().contains("7 records and 256 bytes"));

    let before_output = mongo_partial_batch_error(
        &WriteResult::new(0, 0),
        ConnectorError::ConfigurationError("rejected before output".into()),
    );
    assert!(matches!(
        before_output,
        ConnectorError::ConfigurationError(_)
    ));
}

#[test]
fn mongo_transport_and_deadline_errors_require_retirement() {
    let driver_error: mongodb::error::Error =
        std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset").into();
    let transport = classify_mongo_bulk_failure(
        "MongoDB sink bulk_write",
        MongoBulkFailure::Driver(&driver_error),
    );
    assert!(transport.is_outcome_unknown());
    assert!(transport.is_transient());

    let deadline = classify_mongo_bulk_failure(
        "MongoDB sink bulk_write",
        MongoBulkFailure::Deadline(Duration::from_secs(1)),
    );
    assert!(deadline.is_outcome_unknown());
    assert!(deadline.is_transient());
    assert!(deadline.to_string().contains("timed out after 1s"));
}

#[test]
fn mongo_driver_partial_result_is_classified_as_applied() {
    let mut bulk = mongodb::error::BulkWriteError::default();
    bulk.partial_result = Some(mongodb::error::PartialBulkWriteResult::Summary(
        mongodb::results::SummaryBulkWriteResult::default(),
    ));
    let driver_error: mongodb::error::Error = mongodb::error::ErrorKind::BulkWrite(bulk).into();

    assert_eq!(
        classify_mongo_bulk_facts(mongo_bulk_failure_facts(&driver_error)),
        MongoBulkDisposition::OutcomeUnknown { retryable: false }
    );
}

fn list_of(item: DataType) -> DataType {
    DataType::new_list(item, true)
}

fn map_of(key: DataType, value: DataType) -> DataType {
    let key = Field::new("keys", key, false);
    let value = Field::new("values", value, true);
    let map = Field::new_map("value", "entries", key, value, false, false);
    map.data_type().clone()
}

fn counts(cells: &[&[(&str, i64)]]) -> ArrayRef {
    let mut counts = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for cell in cells {
        for (key, value) in *cell {
            counts.keys().append_value(key);
            counts.values().append_value(*value);
        }
        counts.append(true).unwrap();
    }
    Arc::new(counts.finish())
}

#[test]
fn unsupported_arrow_types_fail_schema_validation() {
    let unsupported_field = DataType::Struct(vec![Field::new("n", DataType::UInt64, true)].into());
    for data_type in [
        DataType::UInt64,
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Decimal128(35, 2),
        list_of(DataType::Decimal128(38, 9)),
        list_of(unsupported_field),
        map_of(DataType::Int64, DataType::Utf8),
        map_of(DataType::Utf8, DataType::UInt64),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new("value", data_type, false)]));
        let error = MongoDbSink::validate_schema(&schema, &test_config()).unwrap_err();
        assert!(error.to_string().contains("unsupported Arrow type"));
    }
}

#[test]
fn nested_values_are_no_upsert_key_and_a_list_is_no_id() {
    let schema =
        |name: &str, data_type| Arc::new(Schema::new(vec![Field::new(name, data_type, false)]));
    let mut upsert = test_config();
    upsert.write_mode = WriteMode::Upsert {
        key_fields: vec!["key".into()],
    };
    MongoDbSink::validate_schema(&schema("key", DataType::Decimal128(34, 2)), &upsert).unwrap();
    let error = MongoDbSink::validate_schema(&schema("key", list_of(DataType::Int64)), &upsert)
        .unwrap_err();
    assert!(error.to_string().contains("must not be a nested value"));

    let error =
        MongoDbSink::validate_schema(&schema("_id", list_of(DataType::Int64)), &test_config())
            .unwrap_err();
    assert!(error.to_string().contains("must not be a list"));
}

#[test]
fn engine_schema_replaces_programmatic_schema_and_validates_upsert_keys() {
    let engine_schema = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("sequence", DataType::Int64, false),
    ]));
    let mut config = ConnectorConfig::new("mongodb-sink");
    config.set("connection.uri", "mongodb://localhost:27017");
    config.set("database", "db");
    config.set("collection", "out");
    config.set("write.mode", "upsert");
    config.set("write.mode.key_fields", "tenant");
    config.set(
        "_arrow_schema",
        crate::config::encode_arrow_schema_ipc(engine_schema.as_ref()),
    );

    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    sink.apply_connector_config(&config).unwrap();
    assert_eq!(sink.schema, engine_schema);

    config.set("write.mode.key_fields", "missing");
    let error = sink.apply_connector_config(&config).unwrap_err();
    assert!(error.to_string().contains("missing"));
}

#[test]
fn test_sink_contract_insert() {
    let config = test_config();
    let sink = MongoDbSink::new(test_schema(), config, None);
    let contract = sink.contract(&ConnectorConfig::new("mongodb")).unwrap();
    assert_eq!(contract.consistency, SinkConsistency::DurableAtLeastOnce);
    assert_eq!(contract.topology, SinkTopology::MultiWriter);
    assert_eq!(contract.input_mode, SinkInputMode::AppendOnly);
    assert_eq!(sink.suggested_write_timeout(), Duration::from_secs(30));
}

#[test]
fn test_sink_contract_upsert() {
    let mut config = test_config();
    config.write_mode = WriteMode::Upsert {
        key_fields: vec!["id".to_string()],
    };
    let sink = MongoDbSink::new(test_schema(), config, None);
    let contract = sink.contract(&ConnectorConfig::new("mongodb")).unwrap();
    assert_eq!(contract.topology, SinkTopology::KeyPartitioned);
    assert_eq!(contract.input_mode, SinkInputMode::FullChangelog);
    assert_eq!(
        sink.destination_key(&ConnectorConfig::new("mongodb"))
            .unwrap(),
        Some(vec!["id".to_string()])
    );
}

#[test]
fn test_sink_contract_cdc_replay() {
    let mut config = test_config();
    config.write_mode = WriteMode::CdcReplay;
    let sink = MongoDbSink::new(super::super::mongodb_history_schema(), config, None);
    let contract = sink.contract(&ConnectorConfig::new("mongodb")).unwrap();
    assert_eq!(contract.topology, SinkTopology::Singleton);
    assert_eq!(
        contract.input_mode,
        SinkInputMode::AppendOnly,
        "history records are immutable data; replay applies them itself"
    );
}

#[test]
fn an_exactly_once_sink_commits_with_the_checkpoint_and_replays_on_one_node_only() {
    let history = super::super::mongodb_history_schema();
    let upsert = WriteMode::Upsert {
        key_fields: vec!["id".to_string()],
    };
    for (write_mode, schema, runs_in_cluster) in [
        (WriteMode::Insert, test_schema(), true),
        (upsert, test_schema(), true),
        (WriteMode::CdcReplay, history, false),
    ] {
        let mut config = test_config();
        config.write_mode = write_mode;
        config.exactly_once = Some(ExactlyOnceConfig::default());
        let sink = MongoDbSink::new(schema, config, None);
        let contract = sink.contract(&ConnectorConfig::new("mongodb")).unwrap();
        assert_eq!(contract.consistency, SinkConsistency::CheckpointCommittable);
        assert_eq!(
            contract.is_cluster_exact_delivery_certified(),
            runs_in_cluster
        );
        assert!(sink.as_coordinated_committer().is_some());
    }
}

#[test]
fn exactly_once_upserts_write_an_id_only_as_the_whole_key() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("email", DataType::Utf8, false),
    ]));
    let validate = |key_fields: &[&str], exactly_once: Option<ExactlyOnceConfig>| {
        let mut config = test_config();
        config.write_mode = WriteMode::Upsert {
            key_fields: key_fields.iter().map(ToString::to_string).collect(),
        };
        config.exactly_once = exactly_once;
        MongoDbSink::validate_schema(&schema, &config)
    };
    for key_fields in [&["email"][..], &["email", "_id"]] {
        let refused = validate(key_fields, Some(ExactlyOnceConfig::default()));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("cannot write '_id'"), "{refused}");
        validate(key_fields, None).unwrap();
    }
    validate(&["_id"], Some(ExactlyOnceConfig::default())).unwrap();
}

#[test]
fn batches_to_bson_are_direct_and_working_set_bounded() {
    let batches = vec![test_batch(3)];
    let retained = retained_batch_bytes(&batches[0]);
    let (writes, byte_estimate) = MongoDbSink::batches_to_row_writes(
        &batches,
        &["id".into()],
        0,
        retained,
        MAX_SINK_WORKING_SET_BYTES,
        MAX_STANDARD_DOCUMENT_BYTES,
    )
    .unwrap();
    assert_eq!(writes.len(), 3);
    assert!(byte_estimate > 0);
    assert_eq!(writes[2].filter, doc! {"id": 2_i64});
    assert_eq!(writes[2].document, doc! {"id": 2_i64, "name": "user_2"});
}

#[test]
fn arrow_to_bson_maps_scalar_types() {
    let ts = arrow_array::TimestampMillisecondArray::from(vec![Some(1_700_000_000_000), None]);
    assert!(
        matches!(arrow_value_to_bson(&ts, 0).unwrap(), Bson::DateTime(dt) if dt.timestamp_millis() == 1_700_000_000_000)
    );
    assert_eq!(arrow_value_to_bson(&ts, 1).unwrap(), Bson::Null);
    assert_eq!(
        arrow_value_to_bson(&Int64Array::from(vec![42]), 0).unwrap(),
        Bson::Int64(42)
    );
    assert_eq!(
        arrow_value_to_bson(&StringArray::from(vec!["x"]), 0).unwrap(),
        Bson::String("x".to_string())
    );
}

#[test]
fn a_decimal_is_written_exactly_or_not_at_all() {
    use crate::mongodb::source::decimal_unscaled;
    let most_digits = 10_i128.pow(34) - 1;
    for (unscaled, scale) in [
        (110, 2),
        (-1, 34),
        (0, 9),
        (7, 0),
        (12, -3),
        (most_digits, 2),
        (-most_digits, 34),
    ] {
        let column = Decimal128Array::from(vec![unscaled])
            .with_precision_and_scale(38, scale)
            .unwrap();
        let Bson::Decimal128(written) = arrow_value_to_bson(&column, 0).unwrap() else {
            panic!("a decimal column must become Decimal128");
        };
        let read = decimal_unscaled(&written.to_string(), 38, scale);
        assert_eq!(read, Some(unscaled), "{written}");
    }
    let too_long = Decimal128Array::from(vec![most_digits * 10 + 1]);
    assert!(arrow_value_to_bson(&too_long, 0).is_err());
}

#[test]
fn dates_binaries_and_nested_values_become_bson() {
    let dates = Date32Array::from(vec![-1, 19_675]);
    assert_eq!(
        [0, 1].map(|row| arrow_value_to_bson(&dates, row).unwrap()),
        [-86_400_000, 1_699_920_000_000]
            .map(|millis| Bson::DateTime(mongodb::bson::DateTime::from_millis(millis)))
    );
    let bytes = BinaryArray::from_vec(vec![&[0, 255]]);
    assert_eq!(
        arrow_value_to_bson(&bytes, 0).unwrap(),
        Bson::Binary(mongodb::bson::Binary {
            subtype: mongodb::bson::spec::BinarySubtype::Generic,
            bytes: vec![0, 255],
        })
    );

    // The second row checks the offsets of every child.
    let tags = ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(9)]),
        Some(vec![Some(1), None]),
        None,
    ]);
    let row = StructArray::try_from(vec![
        ("tags", Arc::new(tags) as ArrayRef),
        (
            "counts",
            counts(&[&[("x", 8)], &[("a.b", 2)], &[("a.b", 3)]]),
        ),
    ])
    .unwrap();
    assert_eq!(
        arrow_value_to_bson(&row, 1).unwrap(),
        Bson::Document(doc! {"tags": [1_i64, Bson::Null], "counts": {"a.b": 2_i64}})
    );
    assert_eq!(
        arrow_value_to_bson(&row.slice(2, 1), 0).unwrap(),
        Bson::Document(doc! {"tags": Bson::Null, "counts": {"a.b": 3_i64}})
    );
    assert_eq!(bson_value_count(&row, 1), 6);
}

#[test]
fn every_written_type_is_the_one_validators_are_checked_for() {
    let columns: [(&str, ArrayRef); 12] = [
        ("null", new_null_array(&DataType::Null, 1)),
        ("bool", Arc::new(BooleanArray::from(vec![true]))),
        ("int", Arc::new(UInt16Array::from(vec![1]))),
        ("long", Arc::new(UInt32Array::from(vec![1]))),
        ("double", Arc::new(Float32Array::from(vec![1.0]))),
        ("string", Arc::new(StringArray::from(vec!["a"]))),
        ("date", Arc::new(Date32Array::from(vec![1]))),
        ("binData", Arc::new(BinaryArray::from_vec(vec![&[1]]))),
        (
            "decimal",
            Arc::new(
                Decimal128Array::from(vec![1])
                    .with_precision_and_scale(34, 2)
                    .unwrap(),
            ),
        ),
        (
            "array",
            Arc::new(FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
                [Some([Some(1), Some(2)])],
                2,
            )),
        ),
        ("object", Arc::new(StructArray::from(test_batch(1)))),
        ("object", counts(&[&[("a", 1)]])),
    ];
    for (name, column) in columns {
        assert_eq!(bson_type(column.data_type()), Some(name));
        let written = match arrow_value_to_bson(&column, 0).unwrap() {
            Bson::Null => "null",
            Bson::Boolean(_) => "bool",
            Bson::Int32(_) => "int",
            Bson::Int64(_) => "long",
            Bson::Double(_) => "double",
            Bson::String(_) => "string",
            Bson::DateTime(_) => "date",
            Bson::Binary(_) => "binData",
            Bson::Decimal128(_) => "decimal",
            Bson::Array(_) => "array",
            Bson::Document(_) => "object",
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(written, name);
    }
}

#[test]
fn a_map_with_a_repeated_key_is_refused() {
    let error = arrow_value_to_bson(&counts(&[&[("a", 1), ("a", 2)]]), 0).unwrap_err();
    assert!(error.to_string().contains("'a' twice"));
}

#[test]
fn rows_that_overfill_the_working_set_go_to_the_next_bulk_write() {
    let flags = |rows: usize, items: usize| {
        let mut flags = ListBuilder::new(BooleanBuilder::new());
        for _ in 0..rows {
            flags.values().append_n(items, true);
            flags.append(true);
        }
        RecordBatch::try_from_iter([("flags", Arc::new(flags.finish()) as ArrayRef)]).unwrap()
    };
    let limit = 200 * std::mem::size_of::<Bson>();
    let convert = |batches: &[RecordBatch], first_row| {
        let document_limit = MAX_STANDARD_DOCUMENT_BYTES;
        MongoDbSink::batches_to_row_writes(batches, &[], first_row, 0, limit, document_limit)
            .map(|(writes, _)| writes.len())
    };
    let batches = [flags(1, 60), flags(3, 60)];
    assert_eq!(convert(&batches, 0).unwrap(), 2);
    assert_eq!(convert(&batches, 2).unwrap(), 2);
    // One row that can never fit fails.
    assert!(convert(&[flags(1, 201)], 0).is_err());
}

#[test]
fn timestamp_conversion_floors_pre_epoch_values_and_rejects_overflow() {
    let micros = arrow_array::TimestampMicrosecondArray::from(vec![-1]);
    assert_eq!(timestamp_millis(&micros, 0).unwrap(), -1);
    let nanos = arrow_array::TimestampNanosecondArray::from(vec![-1]);
    assert_eq!(timestamp_millis(&nanos, 0).unwrap(), -1);
    let seconds = arrow_array::TimestampSecondArray::from(vec![i64::MAX]);
    assert!(timestamp_millis(&seconds, 0).is_err());
}

#[test]
fn take_buffer_resets_all_accounting() {
    let config = MongoDbSinkConfig::default();
    let mut sink = MongoDbSink::new(test_schema(), config, None);

    let batch = test_batch(5);
    let retained = retained_batch_bytes(&batch);
    sink.buffer.push(batch);
    sink.buffered_rows = 5;
    sink.buffered_retained_bytes = retained;

    let (pending, pending_retained) = sink.take_buffer();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending_retained, retained);
    assert_eq!(sink.buffered_rows, 0);
    assert_eq!(sink.buffered_retained_bytes, 0);
    assert!(sink.buffer.is_empty());
}

#[test]
fn configured_flush_interval_is_runtime_timer_authority() {
    let mut config = test_config();
    config.flush_interval_ms = 37;
    let sink = MongoDbSink::new(test_schema(), config, None);
    assert_eq!(sink.flush_interval(), Duration::from_millis(37));
}

#[test]
fn runtime_write_budget_derives_driver_headroom_and_clamps_client_timeouts() {
    let mut connector = ConnectorConfig::new("mongodb-sink");
    connector.set("sink.write.timeout.ms", "500");
    let timeout = MongoDbSink::configured_write_timeout(&connector).unwrap();
    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    sink.write_timeout = timeout;

    assert_eq!(sink.suggested_write_timeout(), Duration::from_millis(500));
    assert_eq!(sink.driver_timeout(), Duration::from_millis(400));
    assert_eq!(
        clamp_client_timeout(Some(Duration::from_secs(2)), sink.driver_timeout()),
        Duration::from_millis(400)
    );
    assert_eq!(
        clamp_client_timeout(Some(Duration::from_millis(50)), sink.driver_timeout()),
        Duration::from_millis(50)
    );
    assert_eq!(
        clamp_client_timeout(Some(Duration::ZERO), sink.driver_timeout()),
        Duration::from_millis(400)
    );

    connector.set("sink.write.timeout.ms", "99");
    assert!(MongoDbSink::configured_write_timeout(&connector).is_err());
}

#[test]
fn mongodb_tls_defaults_to_verified_and_rejects_insecure_mode() {
    use mongodb::options::{ClientOptions, Tls, TlsOptions};

    let mut defaults = ClientOptions::default();
    harden_mongodb_tls(&mut defaults).unwrap();
    assert!(matches!(defaults.tls, Some(Tls::Enabled(_))));

    let mut explicit_plaintext = ClientOptions::default();
    explicit_plaintext.tls = Some(Tls::Disabled);
    harden_mongodb_tls(&mut explicit_plaintext).unwrap();
    assert_eq!(explicit_plaintext.tls, Some(Tls::Disabled));

    let mut insecure = ClientOptions::default();
    insecure.tls = Some(Tls::Enabled(
        TlsOptions::builder()
            .allow_invalid_certificates(true)
            .build(),
    ));
    let error = harden_mongodb_tls(&mut insecure).unwrap_err();
    assert!(error.to_string().contains("tlsInsecure"));
}

#[test]
fn namespace_exists_detection_uses_server_error_code() {
    assert!(is_namespace_exists_code(48));
    assert!(!is_namespace_exists_code(47));
    assert!(!is_namespace_exists_code(49));
}

#[test]
fn retained_limit_counts_variable_width_memory_and_allows_exact_boundary() {
    let narrow = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["x"])),
        ],
    )
    .unwrap();
    let wide_value = "x".repeat(4096);
    let wide = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec![wide_value.as_str()])),
        ],
    )
    .unwrap();
    let narrow_bytes = retained_batch_bytes(&narrow);
    let wide_bytes = retained_batch_bytes(&wide);
    assert!(wide_bytes > narrow_bytes);

    let exact_limit = narrow_bytes + wide_bytes;
    assert!(!requires_preflush(narrow_bytes, wide_bytes, exact_limit).unwrap());
    assert!(requires_preflush(narrow_bytes, wide_bytes, exact_limit - 1).unwrap());
    assert!(requires_preflush(usize::MAX, 1, usize::MAX).unwrap());
}

#[test]
fn converted_limit_allows_exact_boundary_and_rejects_crossing() {
    assert_eq!(checked_converted_total(5, 7, 12, "test").unwrap(), 12);
    let error = checked_converted_total(5, 8, 12, "test").unwrap_err();
    assert!(!error.is_transient());
}

#[test]
fn one_working_set_budget_covers_retained_models_and_staging() {
    let retained = 1_024;
    let encoded = 2_048;
    let models = 3;
    let staging = 512;
    let exact = retained
        + encoded * MATERIALIZED_BYTE_CHARGE
        + models * WRITE_MODEL_OVERHEAD_BYTES
        + staging;
    assert_eq!(
        working_set_charge(retained, encoded as u64, models, staging),
        Some(exact)
    );
    ensure_working_set(retained, encoded as u64, models, staging, exact, "test").unwrap();
    let error = ensure_working_set(retained, encoded as u64, models, staging, exact - 1, "test")
        .unwrap_err();
    assert!(error.to_string().contains("working set"));
    assert!(working_set_charge(usize::MAX, 1, 1, 1).is_none());
}

#[test]
fn bson_document_limit_uses_exact_encoded_size() {
    let document = mongodb::bson::doc! { "id": 1_i64, "name": "value" };
    let exact = mongodb::bson::to_vec(&document).unwrap().len();
    assert_eq!(
        encoded_document_size(&document, exact, "test document").unwrap(),
        exact
    );
    let error = encoded_document_size(&document, exact - 1, "test document").unwrap_err();
    assert!(!error.is_transient());
    assert!(error.to_string().contains("BSON document"));
}

#[test]
fn time_series_conversion_enforces_four_mib_document_limit() {
    let value = "x".repeat(MAX_TIMESERIES_DOCUMENT_BYTES);
    let batch = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec![value])),
        ],
    )
    .unwrap();
    let retained = retained_batch_bytes(&batch);
    let error = MongoDbSink::batches_to_row_writes(
        &[batch],
        &[],
        0,
        retained,
        usize::MAX,
        MAX_TIMESERIES_DOCUMENT_BYTES,
    )
    .unwrap_err();
    assert!(error.to_string().contains("4194304"));
}

#[tokio::test]
async fn oversized_batch_rejection_preserves_existing_buffer() {
    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    sink.state = ConnectorState::Running;
    let existing = test_batch(1);
    sink.write_batch_with_retained_limit(&existing, usize::MAX)
        .await
        .unwrap();
    let rows_before = sink.buffered_rows;
    let bytes_before = sink.buffered_retained_bytes;
    let batches_before = sink.buffer.len();

    let incoming = test_batch(2);
    let incoming_bytes = retained_batch_bytes(&incoming);
    let error = sink
        .write_batch_with_retained_limit(&incoming, incoming_bytes - 1)
        .await
        .expect_err("oversized batch must fail before admission");

    assert!(!error.is_transient());
    assert_eq!(sink.buffered_rows, rows_before);
    assert_eq!(sink.buffered_retained_bytes, bytes_before);
    assert_eq!(sink.buffer.len(), batches_before);
}

#[tokio::test]
async fn automatic_flush_error_clears_buffer_and_accounting() {
    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    sink.state = ConnectorState::Running;
    let error = sink
        .write_batch_with_retained_limit(&test_batch(MAX_DOCUMENTS_PER_FLUSH), usize::MAX)
        .await
        .expect_err("missing collection must fail the automatic flush");

    assert!(matches!(error, ConnectorError::Internal(_)));
    assert!(sink.buffer.is_empty());
    assert_eq!(sink.buffered_rows, 0);
    assert_eq!(sink.buffered_retained_bytes, 0);
}

#[tokio::test]
async fn lifecycle_and_schema_are_checked_before_write() {
    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    let state_error = sink.write_batch(&test_batch(1)).await.unwrap_err();
    assert!(matches!(state_error, ConnectorError::InvalidState { .. }));

    sink.state = ConnectorState::Running;
    let other_schema = Arc::new(Schema::new(vec![Field::new(
        "other",
        DataType::Int64,
        false,
    )]));
    let other_batch =
        RecordBatch::try_new(other_schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let schema_error = sink.write_batch(&other_batch).await.unwrap_err();
    assert!(matches!(schema_error, ConnectorError::SchemaMismatch(_)));
}

#[tokio::test]
async fn close_releases_resources_but_returns_pending_flush_error() {
    let mut sink = MongoDbSink::new(test_schema(), test_config(), None);
    sink.state = ConnectorState::Running;
    sink.write_batch_with_retained_limit(&test_batch(1), usize::MAX)
        .await
        .unwrap();

    let error = sink.close().await.expect_err("pending flush must fail");
    assert!(matches!(error, ConnectorError::Internal(_)));
    assert_eq!(sink.state, ConnectorState::Closed);
    assert!(sink.buffer.is_empty());
    assert_eq!(sink.buffered_rows, 0);
    assert_eq!(sink.buffered_retained_bytes, 0);
    assert!(sink.collection.is_none());
    assert!(sink.client.is_none());
}

#[test]
fn cdc_insert_is_prepared_as_document_keyed_idempotent_upsert() {
    let rows = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "insert",
        "document_key": r#"{"_id":"a"}"#,
        "full_document": r#"{"_id":"a","value":1}"#,
        "update_description": null
    })];
    let (writes, bytes) =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    assert!(bytes > 0);
    match &writes[0] {
        CdcWrite::Insert {
            filter,
            replacement,
        } => {
            assert_eq!(
                filter.get_document("_id").unwrap().get_str("$eq").unwrap(),
                "a"
            );
            assert_eq!(replacement.get_i32("value").unwrap(), 1);
        }
        _ => panic!("insert must be a keyed upsert plan"),
    }
}

#[test]
fn cdc_replay_requires_id_but_accepts_complete_sharded_and_document_keys() {
    let missing_id = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "delete",
        "document_key": r#"{"tenant":"a"}"#,
        "full_document": null,
        "update_description": null
    })];
    let error = MongoDbSink::prepare_cdc_writes(&missing_id, MAX_SINK_WORKING_SET_BYTES, "db.coll")
        .unwrap_err();
    assert!(error.to_string().contains("must contain '_id'"));

    for key in [
        r#"{"_id":"a","tenant":"t"}"#,
        r#"{"_id":{"tenant":"t","sequence":1}}"#,
    ] {
        let rows = vec![serde_json::json!({
            "database": "db",
        "collection": "coll",
            "operation": "delete",
            "document_key": key,
            "full_document": null,
            "update_description": null
        })];
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    }
}

#[test]
fn cdc_replay_rejects_cross_namespace_rows() {
    let rows = vec![serde_json::json!({
        "database": "source",
        "collection": "events",
        "operation": "delete",
        "document_key": r#"{"_id":"a"}"#,
        "full_document": null,
        "update_description": null
    })];
    let error = MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "target.events")
        .unwrap_err();
    assert!(
        error.to_string().contains("replay.source.namespace"),
        "{error}"
    );
}

#[test]
fn cdc_replay_rejects_replacement_key_drift() {
    let rows = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "insert",
        "document_key": r#"{"_id":"a","tenant":7}"#,
        "full_document": r#"{"_id":"a","tenant":8,"value":1}"#,
        "update_description": null
    })];
    let error =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap_err();
    assert!(error.to_string().contains("tenant"), "{error}");
}

#[test]
fn cdc_replay_accepts_a_replacement_that_changes_only_the_type_of_its_key_numbers() {
    for operation in ["replace", "update"] {
        let rows = vec![serde_json::json!({
            "database": "db",
            "collection": "coll",
            "operation": operation,
            "document_key": r#"{"_id":{"$numberInt":"3"},"tenant":{"$numberInt":"7"}}"#,
            "full_document": r#"{"_id":{"$numberLong":"3"},"tenant":{"$numberDecimal":"7.0"}}"#,
            "update_description": null
        })];
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    }
}

#[test]
fn cdc_bulk_models_preserve_mixed_operation_order() {
    use mongodb::options::WriteModel;

    let writes = vec![
        CdcWrite::Insert {
            filter: mongodb::bson::doc! { "_id": "a" },
            replacement: mongodb::bson::doc! { "_id": "a", "v": 1 },
        },
        CdcWrite::Update {
            filter: mongodb::bson::doc! { "_id": "a" },
            update: mongodb::bson::doc! { "$set": { "v": 2 } },
        },
        CdcWrite::Noop,
        CdcWrite::Delete {
            filter: mongodb::bson::doc! { "_id": "a" },
        },
        CdcWrite::Replace {
            filter: mongodb::bson::doc! { "_id": "b" },
            replacement: mongodb::bson::doc! { "_id": "b", "v": 3 },
        },
    ];
    let (models, counts) = cdc_bulk_models(&mongodb::Namespace::new("db", "out"), writes);

    assert_eq!(models.len(), 4);
    assert!(matches!(&models[0], WriteModel::ReplaceOne(model) if model.upsert == Some(true)));
    assert!(matches!(&models[1], WriteModel::UpdateOne(_)));
    assert!(matches!(&models[2], WriteModel::DeleteOne(_)));
    assert!(matches!(&models[3], WriteModel::ReplaceOne(model) if model.upsert == Some(true)));
    assert_eq!(counts.inserts, 1);
    assert_eq!(counts.upserts, 2);
    assert_eq!(counts.deletes, 1);
}

#[test]
fn cdc_update_accepts_source_shape_and_preserves_array_truncation() {
    let update_description = serde_json::json!({
        "updatedFields": {"name": "new"},
        "removedFields": ["obsolete"],
        "truncatedArrays": [{"field": "items", "newSize": 2}]
    });
    let rows = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "update",
        "document_key": r#"{"_id":"a"}"#,
        "full_document": null,
        "update_description": update_description.to_string()
    })];
    let (writes, _) =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    match &writes[0] {
        CdcWrite::Update { update, .. } => {
            assert!(update.contains_key("$set"));
            assert!(update.contains_key("$unset"));
            assert!(update.contains_key("$push"));
        }
        _ => panic!("update event must produce an update plan"),
    }
}

#[test]
fn cdc_unknown_operation_fails_closed() {
    for operation in ["futureOp", "drop", "rename", "invalidate", "dropDatabase"] {
        let rows = vec![serde_json::json!({
            "database": "db",
        "collection": "coll",
            "operation": operation
        })];
        let error = MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll")
            .unwrap_err();
        assert!(!error.is_transient());
        assert!(error.to_string().contains(operation), "{error}");
    }
}

#[test]
fn cdc_ambiguous_update_paths_fail_closed() {
    let update_description = serde_json::json!({
        "updatedFields": {"a.b": 1},
        "removedFields": [],
        "truncatedArrays": [],
        "disambiguatedPaths": {"a.b": ["a.b"]}
    });
    let rows = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "update",
        "document_key": r#"{"_id":"a"}"#,
        "full_document": null,
        "update_description": update_description.to_string()
    })];

    let error =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap_err();
    assert!(!error.is_transient());
    assert!(error.to_string().contains("ambiguous field paths"));
}

#[test]
fn cdc_full_document_update_uses_idempotent_replacement() {
    let update_description = serde_json::json!({
        "updatedFields": {"a.b": 1},
        "removedFields": [],
        "truncatedArrays": [],
        "disambiguatedPaths": {"a.b": ["a.b"]}
    });
    let rows = vec![serde_json::json!({
        "database": "db",
        "collection": "coll",
        "operation": "update",
        "document_key": r#"{"_id":"a"}"#,
        "full_document": r#"{"_id":"a","a.b":1}"#,
        "update_description": update_description.to_string()
    })];

    let (writes, _) =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    assert!(matches!(&writes[0], CdcWrite::Replace { .. }));
}

#[test]
fn cdc_replay_rejects_weighted_or_mutation_changelog_input() {
    let mut config = test_config();
    config.write_mode = WriteMode::CdcReplay;
    for extra in [WEIGHT_COLUMN, "_op"] {
        let mut fields = super::super::mongodb_history_schema().fields().to_vec();
        let data_type = if extra == WEIGHT_COLUMN {
            DataType::Int64
        } else {
            DataType::Utf8
        };
        fields.push(Arc::new(arrow_schema::Field::new(extra, data_type, false)));
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        let error = MongoDbSink::validate_schema(&schema, &config).unwrap_err();
        assert!(error.to_string().contains("append-only history"), "{error}");
    }
    let envelope_without_history = test_schema();
    let error = MongoDbSink::validate_schema(&envelope_without_history, &config).unwrap_err();
    assert!(error.to_string().contains("output.mode=history"), "{error}");
}

#[test]
fn cdc_replay_applies_snapshot_copies_and_skips_metadata_events() {
    let rows = vec![
        serde_json::json!({
            "database": "db",
            "collection": "coll",
            "operation": crate::mongodb::SNAPSHOT_OPERATION,
            "document_key": r#"{"_id":"a"}"#,
            "full_document": r#"{"_id":"a","v":1}"#,
            "update_description": null
        }),
        serde_json::json!({
            "database": "db",
            "collection": "coll",
            "operation": "createIndexes",
            "document_key": null,
            "full_document": null,
            "update_description": null
        }),
    ];
    let (writes, _) =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "db.coll").unwrap();
    assert!(matches!(&writes[0], CdcWrite::Replace { .. }));
    assert!(matches!(&writes[1], CdcWrite::Noop));
}

#[test]
fn cdc_replay_round_trips_canonical_bson_types() {
    let rows = vec![serde_json::json!({
        "database": "app",
        "collection": "users",
        "operation": "insert",
        "document_key": r#"{"_id":{"$oid":"65a1b2c3d4e5f60718293a4b"}}"#,
        "full_document": r#"{"_id":{"$oid":"65a1b2c3d4e5f60718293a4b"},"n":{"$numberLong":"5"},"i":{"$numberInt":"5"},"d":{"$numberDecimal":"1.10"},"at":{"$date":{"$numberLong":"1700000000123"}},"z":null}"#,
        "update_description": null
    })];
    let (writes, _) =
        MongoDbSink::prepare_cdc_writes(&rows, MAX_SINK_WORKING_SET_BYTES, "app.users").unwrap();
    let CdcWrite::Insert {
        filter,
        replacement,
    } = &writes[0]
    else {
        panic!("insert must be a keyed upsert plan");
    };
    assert!(matches!(
        filter.get_document("_id").unwrap().get("$eq"),
        Some(Bson::ObjectId(_))
    ));
    assert_eq!(replacement.get("n"), Some(&Bson::Int64(5)));
    assert_eq!(replacement.get("i"), Some(&Bson::Int32(5)));
    assert!(matches!(replacement.get("d"), Some(Bson::Decimal128(_))));
    assert!(matches!(replacement.get("at"), Some(Bson::DateTime(_))));
    assert_eq!(replacement.get("z"), Some(&Bson::Null));
    assert!(!replacement.contains_key("missing"));
}

#[test]
fn cdc_replay_maps_an_explicit_source_namespace_to_the_target() {
    let mut config = ConnectorConfig::new("mongodb-sink");
    config.set("connection.uri", "mongodb://localhost:27017");
    config.set("database", "mirror");
    config.set("collection", "users_copy");
    config.set("write.mode", "cdc_replay");
    config.set("replay.source.namespace", "app.users");
    let parsed = MongoDbSinkConfig::from_config(&config).unwrap();
    assert_eq!(parsed.replay_source_namespace.as_deref(), Some("app.users"));

    config.set("replay.source.namespace", "no-dot");
    assert!(MongoDbSinkConfig::from_config(&config).is_err());
    config.set("replay.source.namespace", "app.users");
    config.set("write.mode", "insert");
    assert!(MongoDbSinkConfig::from_config(&config).is_err());
}

#[test]
fn a_key_finer_than_milliseconds_does_not_identify_a_document() {
    use arrow_schema::TimeUnit;

    let destination_key = |unit| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("at", DataType::Timestamp(unit, None), false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let mut config = test_config();
        config.write_mode = WriteMode::Upsert {
            key_fields: vec!["at".to_string()],
        };
        MongoDbSink::new(schema, config, None).destination_key(&ConnectorConfig::new("mongodb"))
    };
    for unit in [TimeUnit::Microsecond, TimeUnit::Nanosecond] {
        let error = destination_key(unit).unwrap_err().to_string();
        assert!(error.contains("stores in milliseconds"), "{error}");
    }
    let key = destination_key(TimeUnit::Millisecond).unwrap();
    assert_eq!(key, Some(vec!["at".to_string()]));
}
