//! The document key of copied documents, in the form the change stream gives a change's.

use mongodb::bson::{doc, Document, RawBsonRef, RawDocument, RawDocumentBuf};
use mongodb::options::{ReadPreference, SelectionCriteria};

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

#[cfg(test)]
mod tests {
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
}
