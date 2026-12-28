//! The document that records how far one sink namespace is published, and by whom.

use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{doc, Binary, Bson, Document, Uuid};

use crate::connector::{CoordinatedCommitBatch, CoordinatedCommitCursor};
use crate::error::ConnectorError;

/// The marker of one sink namespace in the commit collection. A publication replaces it in the
/// transaction that writes the rows, on the condition that it is unchanged.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct CommitMarker {
    #[serde(rename = "_id")]
    pub(super) namespace_key: String,
    /// The `database.collection` that holds the published rows.
    pub(super) target: String,
    /// Identity of that collection, which a collection that replaces it does not share.
    pub(super) target_uuid: Uuid,
    /// The server session of the one writer that may publish.
    pub(super) session: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) committed: Option<CoordinatedCommitCursor>,
    /// Present between the transactions of a checkpoint that needs several.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) publishing: Option<PartialPublication>,
}

/// How much of a checkpoint's writes is published.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct PartialPublication {
    checkpoint_id: u64,
    fencing_token: u64,
    /// Fingerprint of the checkpoint, its authority and its descriptors.
    cut: Binary,
    writes: u64,
}

impl PartialPublication {
    fn new(batch: &CoordinatedCommitBatch) -> Self {
        Self {
            checkpoint_id: batch.target.checkpoint_id,
            fencing_token: batch.fencing_token,
            cut: Binary {
                subtype: BinarySubtype::Generic,
                bytes: batch.exact_fingerprint().to_vec(),
            },
            writes: 0,
        }
    }
}

impl CommitMarker {
    /// How many of the `staged` writes of `batch` an earlier attempt published.
    pub(super) fn published_writes(
        &self,
        batch: &CoordinatedCommitBatch,
        staged: usize,
    ) -> Result<usize, ConnectorError> {
        let Some(partial) = &self.publishing else {
            return Ok(0);
        };
        let published = usize::try_from(partial.writes).unwrap_or(usize::MAX);
        if partial.cut.bytes == batch.exact_fingerprint() && published < staged {
            return Ok(published);
        }
        Err(ConnectorError::TransactionError(format!(
            "MongoDB collection '{}' holds a part of checkpoint {}, and what checkpoint {} \
             publishes now is not the rest of it",
            self.target, partial.checkpoint_id, batch.target.checkpoint_id
        )))
    }

    /// This marker once the first `published` of the `staged` writes of `batch` are published.
    pub(super) fn advanced(
        &self,
        batch: &CoordinatedCommitBatch,
        published: usize,
        staged: usize,
    ) -> Self {
        let mut marker = self.clone();
        if published == staged {
            marker.committed = Some(CoordinatedCommitCursor {
                checkpoint_id: batch.target.checkpoint_id,
                fencing_token: batch.fencing_token,
            });
            marker.publishing = None;
        } else {
            let publishing = &mut marker.publishing;
            let partial = publishing.get_or_insert_with(|| PartialPublication::new(batch));
            partial.writes = published as u64;
        }
        marker
    }

    /// A filter that matches the stored marker while it names the same writer and no authority
    /// newer than `fencing_token` has published.
    pub(super) fn held_under(&self, fencing_token: u64) -> Result<Document, ConnectorError> {
        let token = i64::try_from(fencing_token).map_err(|_| {
            ConnectorError::TransactionError(
                "fencing token exceeds MongoDB's 64-bit integer".into(),
            )
        })?;
        Ok(doc! {
            "_id": &self.namespace_key,
            "session": self.session,
            "committed.fencing_token": { "$not": { "$gt": token } },
            "publishing.fencing_token": { "$not": { "$gt": token } },
        })
    }

    /// A filter that matches the stored marker while nobody changed it.
    pub(super) fn unchanged(&self) -> Result<Document, ConnectorError> {
        let marker = mongodb::bson::to_document(self).map_err(|error| {
            ConnectorError::Internal(format!("encode MongoDB commit marker: {error}"))
        })?;
        let field = |name: &str| {
            let absent = || Bson::Document(doc! { "$exists": false });
            marker.get(name).cloned().unwrap_or_else(absent)
        };
        Ok(doc! {
            "_id": &self.namespace_key,
            "session": self.session,
            "committed": field("committed"),
            "publishing": field("publishing"),
        })
    }

    /// The newest authority that has published through this marker.
    pub(super) fn fencing_token(&self) -> u64 {
        let committed = self.committed.map_or(0, |cursor| cursor.fencing_token);
        let publishing = self.publishing.as_ref();
        committed.max(publishing.map_or(0, |partial| partial.fencing_token))
    }
}

#[cfg(test)]
mod tests {
    use laminar_core::checkpoint::checkpoint_manifest::PipelineIdentity;
    use laminar_core::checkpoint::CheckpointAttempt;

    use super::*;
    use crate::connector::{CoordinatedCommitNamespace, CoordinatedCommitPayload};

    fn marker() -> CommitMarker {
        CommitMarker {
            namespace_key: "ldb-sink".into(),
            target: "app.out".into(),
            target_uuid: Uuid::from_bytes([1; 16]),
            session: Uuid::from_bytes([2; 16]),
            committed: None,
            publishing: None,
        }
    }

    #[test]
    fn a_change_of_writer_or_progress_no_longer_matches() {
        let mut marker = marker();
        let absent = doc! { "$exists": false };
        let expected = doc! {
            "_id": "ldb-sink",
            "session": Uuid::from_bytes([2; 16]),
            "committed": absent.clone(),
            "publishing": absent.clone(),
        };
        assert_eq!(marker.unchanged().unwrap(), expected);

        marker.committed = Some(CoordinatedCommitCursor {
            checkpoint_id: 3,
            fencing_token: 7,
        });
        let filter = marker.advanced(&batch(b"a"), 20, 30).unchanged().unwrap();
        assert_eq!(
            filter.get_document("committed").unwrap(),
            &doc! { "checkpoint_id": 3_i64, "fencing_token": 7_i64 }
        );
        assert_eq!(
            filter.get_document("publishing").unwrap().get("writes"),
            Some(&Bson::Int64(20))
        );
    }

    fn batch(descriptor: &[u8]) -> CoordinatedCommitBatch {
        let deployment = "7b1c0f0e-6d0c-4d39-8a55-0d8f3b0b4a11";
        let namespace =
            CoordinatedCommitNamespace::try_new(PipelineIdentity::empty(), deployment, "out");
        let attempt = CheckpointAttempt::canonical(4);
        CoordinatedCommitBatch {
            namespace: namespace.unwrap(),
            expected_predecessor: CoordinatedCommitCursor {
                checkpoint_id: 3,
                fencing_token: 7,
            },
            fencing_token: 9,
            target: attempt,
            entries: vec![CoordinatedCommitPayload {
                attempt,
                participant_id: 1,
                payload: Some(descriptor.to_vec()),
            }],
        }
    }

    #[test]
    fn a_split_checkpoint_is_completed_by_its_own_output_only() {
        let marker = marker();
        assert_eq!(marker.published_writes(&batch(b"a"), 5).unwrap(), 0);

        let part = marker.advanced(&batch(b"a"), 2, 5);
        assert_eq!(part.committed, None);
        assert_eq!(part.fencing_token(), 9);
        assert_eq!(part.published_writes(&batch(b"a"), 5).unwrap(), 2);
        assert!(part.published_writes(&batch(b"b"), 5).is_err());
        assert!(part.published_writes(&batch(b"a"), 2).is_err());

        let part = part.advanced(&batch(b"a"), 4, 5);
        assert_eq!(part.published_writes(&batch(b"a"), 5).unwrap(), 4);
        let whole = part.advanced(&batch(b"a"), 5, 5);
        let cursor = CoordinatedCommitCursor {
            checkpoint_id: 4,
            fencing_token: 9,
        };
        assert_eq!((whole.committed, whole.publishing), (Some(cursor), None));
    }
}
