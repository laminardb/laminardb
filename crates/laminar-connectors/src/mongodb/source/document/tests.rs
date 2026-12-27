use arrow_array::{Array, BinaryArray, Decimal128Array, Int64Array, StringArray};
use arrow_schema::{Field, Schema};
use mongodb::bson::{doc, oid::ObjectId, Binary, Bson, Decimal128, Document, RawDocumentBuf};

use super::*;

fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

fn document_options<'a>(
    objectid_columns: &'a [String],
    document_json_column: Option<&'a str>,
    change_time_column: Option<&'a str>,
) -> ProjectionOptions<'a> {
    ProjectionOptions {
        output_mode: SourceOutputMode::Document,
        objectid_columns,
        document_json_column,
        change_time_column,
        event_time_idle_column: None,
    }
}

const CHANGELOG: ProjectionOptions<'static> = ProjectionOptions {
    output_mode: SourceOutputMode::Changelog,
    objectid_columns: &[],
    document_json_column: None,
    change_time_column: None,
    event_time_idle_column: None,
};

fn projection(fields: Vec<Field>, objectid: &[&str], json: Option<&str>) -> DocumentProjection {
    let objectid = objectid
        .iter()
        .map(|c| (*c).to_string())
        .collect::<Vec<_>>();
    DocumentProjection::try_new(
        &schema(fields),
        &["_id".to_string()],
        &document_options(&objectid, json, None),
    )
    .unwrap()
}

fn raw(document: &Document) -> RawDocumentBuf {
    RawDocumentBuf::from_document(document).unwrap()
}

fn build_put(
    projection: &DocumentProjection,
    document: &Document,
) -> Result<RecordBatch, ConnectorError> {
    let key = raw(&doc! { "_id": document.get("_id").unwrap().clone() });
    let document = raw(document);
    projection
        .build(&[DocumentRow::Put {
            key: &key,
            document: &document,
            changed_at_ms: None,
        }])
        .map(|(batch, _)| batch)
}

#[test]
fn object_ids_and_strings_never_share_a_column() {
    let id = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
    let pinned = projection(
        vec![Field::new("_id", DataType::Utf8, false)],
        &["_id"],
        None,
    );
    let batch = build_put(&pinned, &doc! { "_id": id }).unwrap();
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.value(0), "65a1b2c3d4e5f60718293a4b");
    let error = build_put(&pinned, &doc! { "_id": "65a1b2c3d4e5f60718293a4b" }).unwrap_err();
    assert!(error.to_string().contains("String"), "{error}");

    let strings = projection(vec![Field::new("_id", DataType::Utf8, false)], &[], None);
    let error = build_put(&strings, &doc! { "_id": id }).unwrap_err();
    assert!(error.to_string().contains("objectid.columns"), "{error}");
    assert!(!error.is_transient());
}

#[test]
fn integers_and_decimals_are_exact_or_rejected() {
    let typed = projection(
        vec![
            Field::new("_id", DataType::Int64, false),
            Field::new("big", DataType::Int64, true),
            Field::new("price", DataType::Decimal128(10, 2), true),
            Field::new("ratio", DataType::Float64, true),
        ],
        &[],
        None,
    );
    let batch = build_put(
        &typed,
        &doc! {
            "_id": 7_i32,
            "big": 9_007_199_254_740_993_i64,
            "price": "12.30".parse::<Decimal128>().unwrap(),
            "ratio": 0.5,
        },
    )
    .unwrap();
    let big = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(big.value(0), 9_007_199_254_740_993);
    let price = batch
        .column(2)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(price.value(0), 1230);

    for (field, value) in [
        (
            "price",
            mongodb::bson::Bson::Decimal128("1.234".parse().unwrap()),
        ),
        (
            "price",
            mongodb::bson::Bson::Decimal128("123456789.1".parse().unwrap()),
        ),
        (
            "price",
            mongodb::bson::Bson::Decimal128("NaN".parse().unwrap()),
        ),
        ("price", mongodb::bson::Bson::Double(1.5)),
        ("big", mongodb::bson::Bson::Double(1.0)),
        ("ratio", mongodb::bson::Bson::Int64(1)),
        ("big", mongodb::bson::Bson::String("1".into())),
    ] {
        let mut document = doc! { "_id": 1_i64 };
        document.insert(field, value.clone());
        assert!(
            build_put(&typed, &document).is_err(),
            "{field}={value:?} must not be coerced"
        );
    }
    assert_eq!(decimal_unscaled("1.2E+3", 10, 2), Some(120_000));
    assert_eq!(decimal_unscaled("-0.50", 10, 2), Some(-50));
    assert_eq!(decimal_unscaled("1.230", 10, 2), Some(123));
    assert_eq!(decimal_unscaled("0E-50", 10, 2), Some(0));
    assert_eq!(decimal_unscaled("Infinity", 10, 2), None);
}

#[test]
fn a_document_keeps_its_key_when_only_the_type_of_a_key_number_changes() {
    let decimal = |text: &str| Bson::Decimal128(text.parse().unwrap());
    let bigint = || Field::new("_id", DataType::Int64, false);
    let numeric = || Field::new("_id", DataType::Decimal128(10, 2), false);
    for (column, key, held, is_built) in [
        (bigint(), Bson::Int32(3), Bson::Int64(3), true),
        (bigint(), Bson::Int64(3), Bson::Int32(3), true),
        (bigint(), Bson::Int32(3), Bson::Int64(4), false),
        (numeric(), Bson::Int32(3), decimal("3.00"), true),
        (numeric(), Bson::Int32(3), decimal("3.01"), false),
        // A type that the column cannot hold stops the source at the next change, which has it in
        // its key.
        (bigint(), Bson::Int32(3), decimal("3.0"), true),
        (bigint(), decimal("3.0"), decimal("3.0"), false),
    ] {
        let built = projection(vec![column], &[], None).build(&[DocumentRow::Put {
            key: &raw(&doc! { "_id": &key }),
            document: &raw(&doc! { "_id": &held }),
            changed_at_ms: None,
        }]);
        assert_eq!(built.is_ok(), is_built, "{key} {held} {:?}", built.err());
    }
}

#[test]
fn dates_binary_and_nested_values_map_exactly_or_fail() {
    let typed = projection(
        vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("blob", DataType::Binary, true),
            Field::new("nested", DataType::Utf8, true),
        ],
        &[],
        None,
    );
    let batch = build_put(
        &typed,
        &doc! {
            "_id": "a",
            "at": mongodb::bson::DateTime::from_millis(1_700_000_000_123),
            "blob": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] },
        },
    )
    .unwrap();
    let at = batch
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(at.value(0), 1_700_000_000_123_000);
    let blob = batch
        .column(2)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(blob.value(0), [1, 2]);

    let error = build_put(&typed, &doc! { "_id": "a", "nested": { "x": 1 } }).unwrap_err();
    assert!(
        error.to_string().contains("document.json.column"),
        "{error}"
    );
    let uuid = Binary {
        subtype: BinarySubtype::Uuid,
        bytes: vec![0; 16],
    };
    assert!(build_put(&typed, &doc! { "_id": "a", "blob": uuid }).is_err());
}

#[test]
fn json_column_preserves_the_whole_document_including_null_versus_missing() {
    let typed = projection(
        vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("doc", DataType::Utf8, true),
        ],
        &[],
        Some("doc"),
    );
    let batch = build_put(&typed, &doc! { "_id": "a", "name": null, "tags": ["x"] }).unwrap();
    assert!(batch.column(1).is_null(0));
    let doc = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let value: serde_json::Value = serde_json::from_str(doc.value(0)).unwrap();
    assert!(value["name"].is_null(), "explicit null stays a JSON null");
    assert!(value.get("missing").is_none(), "missing fields stay absent");
    assert_eq!(value["tags"], serde_json::json!(["x"]));

    let key = raw(&doc! { "_id": "a" });
    let (tombstone, mutations) = typed
        .build(&[DocumentRow::Tombstone {
            key: &key,
            changed_at_ms: None,
        }])
        .unwrap();
    assert_eq!(mutations, [SourceMutation::Tombstone]);
    assert!(tombstone.column(1).is_null(0));
    assert!(
        tombstone.column(2).is_null(0),
        "no document is fabricated for a delete"
    );
}

#[test]
fn projection_validation_rejects_unsafe_declarations() {
    let key = || Field::new("_id", DataType::Utf8, false);
    let cases: Vec<(Vec<Field>, Vec<String>, &str)> = vec![
        (vec![key()], vec![], "PRIMARY KEY"),
        (
            vec![key(), Field::new("name", DataType::Utf8, false)],
            vec!["name".into()],
            "must include _id",
        ),
        (
            vec![key(), Field::new("name", DataType::Utf8, false)],
            vec!["_id".into()],
            "must be nullable",
        ),
        (
            vec![key(), Field::new("_op", DataType::Utf8, true)],
            vec!["_id".into()],
            "reserved",
        ),
        (
            vec![key(), Field::new("a.b", DataType::Utf8, true)],
            vec!["_id".into()],
            "top-level",
        ),
        (
            vec![key(), Field::new("f", DataType::Float32, true)],
            vec!["_id".into()],
            "not supported",
        ),
    ];
    for (fields, primary_key, needle) in cases {
        let error = DocumentProjection::try_new(
            &schema(fields),
            &primary_key,
            &document_options(&[], None, None),
        )
        .unwrap_err();
        assert!(error.to_string().contains(needle), "{needle}: {error}");
    }
    let error = DocumentProjection::try_new(
        &schema(vec![key()]),
        &["_id".to_string()],
        &document_options(&["missing".to_string()], None, None),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("not a document column"),
        "{error}"
    );
}

fn string_id() -> Field {
    Field::new("_id", DataType::Utf8, false)
}

fn changed_at() -> Field {
    Field::new(
        "changed_at",
        DataType::Timestamp(TimeUnit::Millisecond, None),
        false,
    )
}

#[test]
fn the_change_time_column_holds_each_change_time_puts_and_deletes_alike() {
    let projection = DocumentProjection::try_new(
        &schema(vec![
            string_id(),
            Field::new("rate", DataType::Int64, true),
            changed_at(),
        ]),
        &["_id".to_string()],
        &document_options(&[], None, Some("changed_at")),
    )
    .unwrap();
    let key = raw(&doc! { "_id": "a" });
    let document = raw(&doc! { "_id": "a", "rate": 7_i64, "changed_at": "ignored" });
    let (batch, mutations) = projection
        .build(&[
            DocumentRow::Put {
                key: &key,
                document: &document,
                changed_at_ms: Some(1_700_000_000_123),
            },
            DocumentRow::Tombstone {
                key: &key,
                changed_at_ms: Some(1_700_000_000_456),
            },
        ])
        .unwrap();
    assert_eq!(mutations, [SourceMutation::Put, SourceMutation::Tombstone]);
    let times = batch
        .column(2)
        .as_any()
        .downcast_ref::<arrow_array::TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(times.values(), &[1_700_000_000_123, 1_700_000_000_456]);

    let error = projection
        .build(&[DocumentRow::Tombstone {
            key: &key,
            changed_at_ms: None,
        }])
        .unwrap_err();
    assert!(error.to_string().contains("version 6.0"), "{error}");
}

#[test]
fn the_change_time_column_must_be_a_non_key_timestamp_not_null() {
    let nullable = changed_at().with_nullable(true);
    let text = Field::new("changed_at", DataType::Utf8, false);
    for (column, primary_key) in [
        (nullable, vec!["_id".to_string()]),
        (text, vec!["_id".to_string()]),
        (
            changed_at(),
            vec!["_id".to_string(), "changed_at".to_string()],
        ),
    ] {
        let error = DocumentProjection::try_new(
            &schema(vec![string_id(), column]),
            &primary_key,
            &document_options(&[], None, Some("changed_at")),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("non-key TIMESTAMP NOT NULL"),
            "{error}"
        );
    }
}

fn weight() -> Field {
    Field::new("__weight", DataType::Int64, false)
}

#[test]
fn a_changelog_retracts_the_pre_image_and_adds_the_post_image() {
    let projection = DocumentProjection::try_new(
        &schema(vec![
            string_id(),
            Field::new("qty", DataType::Int64, true),
            weight(),
        ]),
        &["_id".to_string()],
        &CHANGELOG,
    )
    .unwrap();
    let key = raw(&doc! { "_id": "a" });
    let before = raw(&doc! { "_id": "a", "qty": 5_i64 });
    let after = raw(&doc! { "_id": "a", "qty": 7_i64 });
    let (batch, mutations) = projection
        .build(&[
            DocumentRow::Weighted {
                key: &key,
                image: &before,
                weight: -1,
            },
            DocumentRow::Weighted {
                key: &key,
                image: &after,
                weight: 1,
            },
        ])
        .unwrap();
    assert!(
        mutations.is_empty(),
        "a changelog carries weights, not mutations"
    );
    assert_eq!(batch.schema(), *projection.schema());
    let column = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    assert_eq!(column(1), [5, 7]);
    assert_eq!(column(2), [-1, 1]);

    let error = projection
        .build(&[DocumentRow::Put {
            key: &key,
            document: &after,
            changed_at_ms: None,
        }])
        .unwrap_err();
    assert!(matches!(error, ConnectorError::Internal(_)), "{error}");
}

const INSERT: ProjectionOptions<'static> = ProjectionOptions {
    output_mode: SourceOutputMode::Insert,
    objectid_columns: &[],
    document_json_column: None,
    change_time_column: None,
    event_time_idle_column: None,
};

#[test]
fn the_event_time_idle_column_is_a_declared_timestamp_column() {
    let fields = || {
        schema(vec![
            Field::new("_id", DataType::Utf8, true),
            Field::new("qty", DataType::Int64, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ])
    };
    let project = |column| {
        DocumentProjection::try_new(
            &fields(),
            &[],
            &ProjectionOptions {
                event_time_idle_column: Some(column),
                ..INSERT
            },
        )
    };
    assert!(project("ts").is_ok());
    for (column, reason) in [
        ("missing", "not a document column"),
        ("qty", "must be a TIMESTAMP column"),
    ] {
        let error = project(column).unwrap_err();
        assert!(error.to_string().contains(reason), "{column}: {error}");
    }
}

#[test]
fn an_insert_stream_appends_documents_without_a_key_or_mutations() {
    let projection = DocumentProjection::try_new(
        &schema(vec![
            Field::new("_id", DataType::Utf8, true),
            Field::new("qty", DataType::Int64, true),
            changed_at(),
        ]),
        &[],
        &ProjectionOptions {
            change_time_column: Some("changed_at"),
            ..INSERT
        },
    )
    .unwrap();
    // A sharded collection's document key holds its shard key too; an appended row needs no key.
    let key = raw(&doc! { "_id": "a", "region": "eu" });
    let first = raw(&doc! { "_id": "a", "qty": 5_i64 });
    let second = raw(&doc! { "_id": "a", "qty": 7_i64 });
    let (batch, mutations) = projection
        .build(&[
            DocumentRow::Inserted {
                key: &key,
                document: &first,
                changed_at_ms: Some(1_700_000_000_123),
            },
            DocumentRow::Inserted {
                key: &key,
                document: &second,
                changed_at_ms: Some(1_700_000_000_456),
            },
        ])
        .unwrap();
    assert!(mutations.is_empty(), "inserted rows are appended");
    assert_eq!(batch.schema(), *projection.schema());
    let quantities = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(quantities.values(), &[5, 7]);

    let error = projection
        .build(&[DocumentRow::Put {
            key: &key,
            document: &first,
            changed_at_ms: None,
        }])
        .unwrap_err();
    assert!(matches!(error, ConnectorError::Internal(_)), "{error}");
}

#[test]
fn an_insert_stream_may_declare_not_null_columns_that_every_document_must_fill() {
    let projection = DocumentProjection::try_new(
        &schema(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("qty", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]),
        &[],
        &INSERT,
    )
    .unwrap();
    let key = raw(&doc! { "_id": "a" });
    let filled = raw(&doc! { "_id": "a", "qty": 5_i64 });
    let (batch, _) = projection
        .build(&[DocumentRow::Inserted {
            key: &key,
            document: &filled,
            changed_at_ms: None,
        }])
        .unwrap();
    assert_eq!(batch.num_rows(), 1);
    for document in [doc! { "_id": "a" }, doc! { "_id": "a", "qty": null }] {
        let document = raw(&document);
        let error = projection
            .build(&[DocumentRow::Inserted {
                key: &key,
                document: &document,
                changed_at_ms: None,
            }])
            .unwrap_err();
        for expected in [r#"{"_id":"a"}"#, "NOT NULL column 'qty'"] {
            assert!(error.to_string().contains(expected), "{error}");
        }
    }
}

#[test]
fn an_insert_stream_declares_no_primary_key() {
    let error = DocumentProjection::try_new(
        &schema(vec![string_id(), Field::new("qty", DataType::Int64, true)]),
        &["_id".to_string()],
        &INSERT,
    )
    .unwrap_err();
    for expected in ["output.mode=insert", "do not declare a PRIMARY KEY"] {
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn a_changelog_declares_exactly_one_trailing_weight() {
    for fields in [
        vec![string_id(), Field::new("qty", DataType::Int64, true)],
        vec![
            string_id(),
            weight(),
            Field::new("qty", DataType::Int64, true),
        ],
        vec![string_id(), weight().with_nullable(true)],
    ] {
        let error = DocumentProjection::try_new(&schema(fields), &["_id".to_string()], &CHANGELOG)
            .unwrap_err();
        assert!(error.to_string().contains("__weight"), "{error}");
        assert!(
            error.to_string().contains("output.mode=changelog"),
            "{error}"
        );
    }
    let weight_name = ["__weight".to_string()];
    for options in [
        ProjectionOptions {
            objectid_columns: &weight_name,
            ..CHANGELOG
        },
        ProjectionOptions {
            document_json_column: Some("__weight"),
            ..CHANGELOG
        },
    ] {
        let error = DocumentProjection::try_new(
            &schema(vec![string_id(), weight()]),
            &["_id".to_string()],
            &options,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("not a document column"),
            "{error}"
        );
    }
}
