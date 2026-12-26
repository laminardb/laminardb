//! The document key of copied documents, in the form the change stream gives a change's.

use mongodb::bson::{doc, Document, RawBsonRef, RawDocument, RawDocumentBuf};
use mongodb::options::{ReadPreference, SelectionCriteria};
use serde_json::{json, Map, Value};

use super::admission::mongodb_identity_probe_is_permanent;
use super::ConnectorError;

/// The fields of a collection's document key: its shard key's in order, then `_id` if the shard key
/// does not hold it.
pub(super) struct DocumentKeyFields(Vec<String>);

impl DocumentKeyFields {
    /// The document key of a collection that is not sharded.
    pub(super) fn id_only() -> Self {
        Self(vec!["_id".into()])
    }

    pub(super) fn of_shard_key(shard_key: &Document) -> Self {
        let mut fields: Vec<String> = shard_key.keys().cloned().collect();
        if !shard_key.contains_key("_id") {
            fields.push("_id".into());
        }
        Self(fields)
    }

    /// Read the shard key of `namespace` from a sharded cluster's metadata.
    pub(super) async fn read(
        client: &mongodb::Client,
        namespace: &str,
    ) -> Result<Self, ConnectorError> {
        let collection = client
            .database("config")
            .collection::<Document>("collections")
            .find_one(doc! { "_id": namespace })
            .projection(doc! { "key": 1 })
            .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
            .await
            .map_err(|error| {
                if mongodb_identity_probe_is_permanent(&error) {
                    ConnectorError::ConfigurationError(format!(
                        "MongoDB CDC snapshot.mode=initial on a sharded cluster requires read \
                         access to config.collections, for the shard key of {namespace}: {error}"
                    ))
                } else {
                    ConnectorError::ConnectionFailed(format!(
                        "read the shard key of {namespace} from config.collections: {error}"
                    ))
                }
            })?;
        let Some(collection) = collection else {
            return Ok(Self::id_only());
        };
        let shard_key = collection.get_document("key").map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB config.collections has no shard key for {namespace}: {error}"
            ))
        })?;
        Ok(Self::of_shard_key(shard_key))
    }

    /// The document key of `document`. Like the server, name a nested field by its path and leave
    /// out a field that the document does not have.
    pub(super) fn key_of(&self, document: &RawDocument) -> Result<RawDocumentBuf, ConnectorError> {
        let mut key = RawDocumentBuf::new();
        for path in &self.0 {
            let value = field_at(document, path).map_err(|error| {
                ConnectorError::ReadError(format!("malformed MongoDB document at {path}: {error}"))
            })?;
            if let Some(value) = value {
                key.append_ref(path, value);
            }
        }
        Ok(key)
    }
}

pub(super) fn document_id<'a>(
    document: &'a RawDocument,
    namespace: &str,
) -> Result<RawBsonRef<'a>, ConnectorError> {
    document
        .get("_id")
        .map_err(|error| {
            ConnectorError::ReadError(format!("malformed document in {namespace}: {error}"))
        })?
        .ok_or_else(|| ConnectorError::ReadError(format!("a document in {namespace} has no _id")))
}

fn field_at<'a>(
    document: &'a RawDocument,
    path: &str,
) -> mongodb::bson::raw::Result<Option<RawBsonRef<'a>>> {
    let Some((field, rest)) = path.split_once('.') else {
        return document.get(path);
    };
    match document.get(field)? {
        Some(RawBsonRef::Document(nested)) => field_at(nested, rest),
        _ => Ok(None),
    }
}

/// Equal for two canonical Extended JSON `_id`s, or document keys, whose numbers differ only in
/// type or form. An index compares them so, also inside a document: two shards can hold one each of
/// `1` and `1.0`, and a replacement can change one into the other. Strings are compared exactly, not
/// under the collection's collation.
pub(super) fn index_key(mut key: Value) -> String {
    fn untype_numbers(value: &mut Value) {
        match value {
            Value::Array(items) => items.iter_mut().for_each(untype_numbers),
            Value::Object(fields) => {
                if let Some(number) = exact_number(fields) {
                    *value = json!({ "$number": number });
                } else {
                    fields.values_mut().for_each(untype_numbers);
                }
            }
            _ => {}
        }
    }
    untype_numbers(&mut key);
    // As text, because the index also compares the order of fields.
    key.to_string()
}

/// The value of a canonical Extended JSON number without rounding, as one text for every type.
fn exact_number(fields: &Map<String, Value>) -> Option<String> {
    let (bson_type, Value::String(text)) = fields.iter().next()? else {
        return None;
    };
    let text = match bson_type.as_str() {
        "$numberInt" | "$numberLong" | "$numberDecimal" => text.replace("Infinity", "inf"),
        // No double has more than 767 significant digits.
        "$numberDouble" => format!("{:.766e}", text.parse::<f64>().ok()?),
        _ => return None,
    };
    let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((&text, "0"));
    let point = mantissa.find('.').unwrap_or(mantissa.len());
    let digits = mantissa.replace('.', "");
    let digits = digits.trim_end_matches('0');
    let significant = digits.trim_start_matches(['-', '0']);
    if significant.is_empty() {
        return Some("0".to_owned());
    }
    let sign = if digits.starts_with('-') { "-" } else { "" };
    let shift = i64::try_from(point).ok()? - i64::try_from(digits.len()).ok()?;
    let exponent = exponent.parse::<i64>().ok()? + shift;
    Some(format!("{sign}{significant}e{exponent}"))
}

#[cfg(test)]
mod tests {
    use mongodb::bson::{Bson, Decimal128};

    use super::*;

    /// The expected keys are the `documentKey`s that MongoDB 6.0, 7.0 and 8.0 reported.
    #[test]
    fn a_key_has_the_form_of_the_change_streams_document_key() {
        let nested = doc! { "a.b": 1, "z": 1 };
        let hashed = doc! { "r": "hashed" };
        for (shard_key, document, key) in [
            (
                &nested,
                doc! { "_id": 1, "r": 5, "z": 7, "a": { "b": 3 } },
                doc! { "a.b": 3, "z": 7, "_id": 1 },
            ),
            (&nested, doc! { "_id": 2, "r": 5 }, doc! { "_id": 2 }),
            (
                &nested,
                doc! { "_id": 3, "a": { "b": null }, "z": 1 },
                doc! { "a.b": null, "z": 1, "_id": 3 },
            ),
            (
                &hashed,
                doc! { "_id": 1, "r": 5 },
                doc! { "r": 5, "_id": 1 },
            ),
            (
                &doc! { "_id": 1, "r": 1 },
                doc! { "r": 5, "_id": 1 },
                doc! { "_id": 1, "r": 5 },
            ),
            (
                &Document::new(),
                doc! { "r": 5, "_id": 1 },
                doc! { "_id": 1 },
            ),
        ] {
            let document = RawDocumentBuf::from_document(&document).unwrap();
            assert_eq!(
                DocumentKeyFields::of_shard_key(shard_key)
                    .key_of(&document)
                    .unwrap(),
                RawDocumentBuf::from_document(&key).unwrap(),
                "{shard_key}"
            );
        }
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
}
