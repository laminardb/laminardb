//! `MongoDB` change-event classification and canonical Extended JSON rendering.
//!
//! Change events stay as raw BSON from the driver until Arrow assembly decodes them once.
//! Operation names are the server's own `operationType` strings, so history records never
//! use the engine's `_op` changelog vocabulary.

use mongodb::bson::{Bson, RawBsonRef, RawDocument};
use serde_json::{json, Map, Value};

use crate::error::ConnectorError;

/// Semantic class of a change-stream `operationType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOperation {
    /// A document was inserted.
    Insert,
    /// A document was modified; the event carries a delta and optionally a post-image.
    Update,
    /// A document was replaced in full.
    Replace,
    /// A document was deleted; only its key is present.
    Delete,
    /// The change stream was invalidated; only `startAfter` can continue it.
    Invalidate,
    /// The watched collection was dropped.
    Drop,
    /// The watched collection was renamed.
    Rename,
    /// The database containing the collection was dropped.
    DropDatabase,
    /// The collection was resharded, unsharded or moved, and has a new UUID.
    Reshard,
    /// Expanded collection metadata event that leaves documents unchanged.
    Metadata,
    /// An operation this connector does not recognize.
    Unknown,
}

impl ChangeOperation {
    /// Classify a server `operationType`.
    #[must_use]
    pub fn classify(operation: &str) -> Self {
        match operation {
            "insert" => Self::Insert,
            "update" => Self::Update,
            "replace" => Self::Replace,
            "delete" => Self::Delete,
            "invalidate" => Self::Invalidate,
            "drop" => Self::Drop,
            "rename" => Self::Rename,
            "dropDatabase" => Self::DropDatabase,
            "create"
            | "createIndexes"
            | "dropIndexes"
            | "modify"
            | "shardCollection"
            | "refineCollectionShardKey" => Self::Metadata,
            "reshardCollection" => Self::Reshard,
            _ => Self::Unknown,
        }
    }
}

/// Canonical Extended JSON v2 text for one BSON value. Canonical form keeps every BSON type
/// distinct (`Int32` versus `Int64`, `ObjectId` versus string, `Decimal128`, dates).
///
/// # Errors
/// Returns an error when the raw value is malformed.
pub fn canonical_extjson(value: RawBsonRef<'_>) -> Result<String, ConnectorError> {
    Ok(canonical_extjson_value(value)?.to_string())
}

pub(super) fn canonical_extjson_value(
    value: RawBsonRef<'_>,
) -> Result<serde_json::Value, ConnectorError> {
    let value = Bson::try_from(value.to_raw_bson()).map_err(|error| {
        ConnectorError::ReadError(format!("malformed MongoDB BSON value: {error}"))
    })?;
    Ok(value.into_canonical_extjson())
}

/// Canonical Extended JSON v2 text for one raw document.
///
/// # Errors
/// Returns an error when the document is malformed.
pub fn canonical_document_extjson(document: &RawDocument) -> Result<String, ConnectorError> {
    canonical_extjson(RawBsonRef::Document(document))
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
mod tests;
