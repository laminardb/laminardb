use super::*;
use mongodb::bson::{doc, oid::ObjectId, Decimal128, RawDocumentBuf};

#[test]
fn operation_classes_cover_every_documented_change_event() {
    for (operation, class) in [
        ("insert", ChangeOperation::Insert),
        ("update", ChangeOperation::Update),
        ("replace", ChangeOperation::Replace),
        ("delete", ChangeOperation::Delete),
        ("invalidate", ChangeOperation::Invalidate),
        ("drop", ChangeOperation::Drop),
        ("rename", ChangeOperation::Rename),
        ("dropDatabase", ChangeOperation::DropDatabase),
        ("create", ChangeOperation::Metadata),
        ("createIndexes", ChangeOperation::Metadata),
        ("dropIndexes", ChangeOperation::Metadata),
        ("modify", ChangeOperation::Metadata),
        ("shardCollection", ChangeOperation::Metadata),
        ("refineCollectionShardKey", ChangeOperation::Metadata),
        ("reshardCollection", ChangeOperation::Reshard),
        ("futureOperation", ChangeOperation::Unknown),
        ("I", ChangeOperation::Unknown),
    ] {
        assert_eq!(ChangeOperation::classify(operation), class, "{operation}");
    }
}

#[test]
fn canonical_extended_json_keeps_bson_types_distinct() {
    let id = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
    let document = RawDocumentBuf::from_document(&doc! {
        "oid": id,
        "hex": "65a1b2c3d4e5f60718293a4b",
        "small_long": 5_i64,
        "small_int": 5_i32,
        "big": 9_007_199_254_740_993_i64,
        "price": "12.345".parse::<Decimal128>().unwrap(),
        "at": mongodb::bson::DateTime::from_millis(1_700_000_000_123),
        "nothing": mongodb::bson::Bson::Null,
        "nested": { "list": [1_i32, "a"] },
    })
    .unwrap();
    let text = canonical_document_extjson(&document).unwrap();
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        value["oid"],
        serde_json::json!({"$oid": "65a1b2c3d4e5f60718293a4b"})
    );
    assert_eq!(value["hex"], serde_json::json!("65a1b2c3d4e5f60718293a4b"));
    assert_eq!(value["small_long"], serde_json::json!({"$numberLong": "5"}));
    assert_eq!(value["small_int"], serde_json::json!({"$numberInt": "5"}));
    assert_eq!(
        value["big"],
        serde_json::json!({"$numberLong": "9007199254740993"})
    );
    assert_eq!(
        value["price"],
        serde_json::json!({"$numberDecimal": "12.345"})
    );
    assert_eq!(
        value["at"],
        serde_json::json!({"$date": {"$numberLong": "1700000000123"}})
    );
    assert!(value["nothing"].is_null());
    assert!(value.get("missing").is_none());

    let back = mongodb::bson::Bson::try_from(value).unwrap();
    assert_eq!(
        back.as_document().unwrap(),
        &document.to_document().unwrap(),
        "canonical Extended JSON must round-trip exactly"
    );
}

fn decimal(text: &str) -> Bson {
    Bson::Decimal128(text.parse::<Decimal128>().unwrap())
}

/// Each expectation is what a unique index of MongoDB 8.0 answers.
#[test]
fn ids_share_an_index_key_when_their_numbers_are_equal() {
    let key = |id: Bson| index_key(id.into_canonical_extjson());
    for (a, b) in [
        (Bson::Int32(3), Bson::Int64(3)),
        (Bson::Int32(3), Bson::Double(3.0)),
        (Bson::Int32(3), decimal("3.00")),
        (Bson::Int32(1000), decimal("1E+3")),
        (Bson::Int32(0), Bson::Double(-0.0)),
        (Bson::Int32(0), decimal("0E+3")),
        (Bson::Double(-0.5), decimal("-0.5")),
        (Bson::Double(f64::NEG_INFINITY), decimal("-Infinity")),
        (Bson::Double(f64::NAN), decimal("NaN")),
        (doc! { "n": 3 }.into(), doc! { "n": decimal("3") }.into()),
    ] {
        assert_eq!(key(a.clone()), key(b.clone()), "{a} {b}");
    }
    for (a, b) in [
        (Bson::Int32(3), Bson::Int32(-3)),
        (Bson::Int32(3), Bson::Int32(30)),
        (Bson::Int32(3), Bson::String("3".into())),
        (
            Bson::Int64(i64::MAX),
            Bson::Double(9_223_372_036_854_775_808.0),
        ),
        (
            Bson::Int64(9_007_199_254_740_993),
            Bson::Double(9_007_199_254_740_992.0),
        ),
        (Bson::Double(0.1), decimal("0.1")),
        (
            Bson::Double(0.1),
            decimal("0.1000000000000000055511151231257827"),
        ),
        (Bson::Double(1e300), decimal("1E+300")),
        (doc! { "n": 3 }.into(), doc! { "m": 3 }.into()),
        (
            doc! { "m": 1, "n": 2 }.into(),
            doc! { "n": 2, "m": 1 }.into(),
        ),
    ] {
        assert_ne!(key(a.clone()), key(b.clone()), "{a} {b}");
    }
}
