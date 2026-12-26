//! Finds the transactions that the copy of a sharded cluster holds although the change stream
//! delivers their changes after it.
//!
//! A snapshot holds a transaction, in whole, from its commit timestamp on. When the transaction
//! wrote to several shards, its changes carry the later time at which each shard recorded the
//! commit, so a stream that starts just after the snapshot time can deliver them again. The copy's
//! reads waited for those commits, and a change stream opens on every shard, so all these changes
//! come before the cluster time that is reported when a stream opens after the copy.
//!
//! One document proves that the copy holds a transaction: the transaction made the first change of
//! that `_id` after the snapshot time, and the copy does not hold the version the change started
//! from. A document is recognised by its `_id`, which the copy found to be unique, because a change
//! of the shard key can leave its other key fields behind without a change under the new key.

use std::collections::{BTreeSet, HashMap, HashSet};

use mongodb::bson::{doc, Bson, Document, RawBsonRef, RawDocument, RawDocumentBuf, Timestamp};
use mongodb::options::FullDocumentBeforeChangeType;
use mongodb::ClientSession;
use sha2::{Digest, Sha256};

use super::super::checkpoint::{encode_resume_token, resume_token_cluster_time};
use super::super::copied_transactions::{CopiedTransactions, TransactionId};
use super::super::decoding::{decode_change, DecodedChange};
use super::super::document_key::{document_id, index_key, DocumentKeyFields};
use super::failure::{classify_stream_error, ReadFailure};
use super::reconnect::back_off;
use super::snapshot::snapshot_session;
use super::{
    change_stream_options, reader_stopping, ConnectorError, MongoResumePosition, ReaderSession,
};
use crate::connector::DeliveryGuarantee;
use crate::mongodb::change_event::{
    canonical_document_extjson, canonical_extjson_value, ChangeOperation,
};
use crate::mongodb::config::SourceOutputMode;

/// Documents looked up in the copy at once.
const LOOKUP_BATCH: u32 = 1_000;

/// Whether the copy needs the pre-image of every change made while it runs. Only a first change
/// that inserts or deletes proves something without one, and an insert stream reads no other.
fn requires_pre_images(session: &ReaderSession<'_>) -> bool {
    match session.config.output_mode {
        SourceOutputMode::Insert => false,
        SourceOutputMode::History => session.admission.delivery == DeliveryGuarantee::ExactlyOnce,
        SourceOutputMode::Document | SourceOutputMode::Changelog => true,
    }
}

/// Check that the copied transactions can be found after a copy, and read the fields of the document
/// key that copied rows carry.
pub(super) async fn admit(
    session: &ReaderSession<'_>,
) -> Result<DocumentKeyFields, ConnectorError> {
    if requires_pre_images(session) && !session.admission.post_images_enabled {
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB CDC snapshot.mode=initial of {} needs changeStreamPreAndPostImages enabled \
             for exactly-once delivery from a sharded cluster: the pre-images show which \
             transactions the copy already holds",
            session.namespace
        )));
    }
    DocumentKeyFields::read(session.db.client(), &session.namespace).await
}

/// The transactions that the finished copy at `at` holds and the change stream delivers after it.
/// `Ok(None)` means shutdown.
pub(super) async fn find_copied_transactions(
    session: &ReaderSession<'_>,
    at: Timestamp,
    key_fields: &DocumentKeyFields,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<Option<CopiedTransactions>, ConnectorError> {
    let mut consecutive_failures = 0;
    loop {
        match read_changes(session, at, key_fields, shutdown_rx).await {
            Ok(found) => {
                if let Some(copied) = found.as_ref().filter(|copied| !copied.is_empty()) {
                    tracing::info!(
                        namespace = %session.namespace,
                        transactions = copied.len(),
                        "MongoDB CDC skips transactions of the change stream that the initial \
                         copy holds"
                    );
                }
                return Ok(found);
            }
            Err(ReadFailure::Permanent(error)) => return Err(error),
            Err(ReadFailure::Transient(message)) => {
                if !back_off(
                    &message,
                    "MongoDB read of the changes made during the copy",
                    shutdown_rx,
                    &session.output.metrics,
                    &mut consecutive_failures,
                )
                .await?
                {
                    return Ok(None);
                }
            }
        }
    }
}

/// The cluster time that the last reply on `session` reported.
fn reported_cluster_time(session: &ClientSession) -> Option<Timestamp> {
    let reported = mongodb::bson::to_document(session.cluster_time()?).ok()?;
    reported.get_timestamp("clusterTime").ok()
}

/// Read every change after `at` up to the cluster time reached when this stream opens.
async fn read_changes(
    session: &ReaderSession<'_>,
    at: Timestamp,
    key_fields: &DocumentKeyFields,
    shutdown_rx: &tokio::sync::watch::Receiver<bool>,
) -> Result<Option<CopiedTransactions>, ReadFailure> {
    let failure = |error: mongodb::error::Error| classify_stream_error(&error, &session.namespace);
    let no_cluster_time = || {
        ConnectorError::ConfigurationError(format!(
            "MongoDB does not report the cluster time that a change stream of {} has reached, so \
             the changes made during the initial copy cannot be told from later ones",
            session.namespace
        ))
    };
    let start = MongoResumePosition::StartAt(at);
    let mut options = change_stream_options(session.config, Some(&start));
    options.batch_size = None;
    options.full_document = None;
    options.full_document_before_change = Some(if requires_pre_images(session) {
        FullDocumentBeforeChangeType::Required
    } else {
        FullDocumentBeforeChangeType::WhenAvailable
    });
    options
        .selection_criteria
        .clone_from(&session.admission.stream_servers);
    let made_by_transaction = doc! { "$ne": [{ "$type": "$txnNumber" }, "missing"] };
    let compared_fields = doc! { "$project": {
        "operationType": 1,
        "clusterTime": 1,
        "documentKey": 1,
        "txnNumber": 1,
        "lsid": 1,
        "fullDocumentBeforeChange": {
            "$cond": [made_by_transaction, "$fullDocumentBeforeChange", "$$REMOVE"],
        },
    } };
    let mut stream_session = session.db.client().start_session().await.map_err(failure)?;
    let mut cursor = session
        .db
        .collection::<Document>(&session.config.collection)
        .watch()
        .pipeline([compared_fields])
        .with_options(options)
        .session(&mut stream_session)
        .await
        .map_err(failure)?
        .with_type::<RawDocumentBuf>();
    let until = reported_cluster_time(&stream_session).ok_or_else(no_cluster_time)?;
    let mut changes = ChangesDuringCopy::default();
    loop {
        if reader_stopping(shutdown_rx) {
            return Ok(None);
        }
        let next = cursor.next_if_any(&mut stream_session).await;
        let reached = match next.map_err(failure)? {
            Some(raw) => {
                let change = decode_change(&raw)?;
                if change.cluster_time <= Some(until) {
                    changes.add(&change, &session.namespace)?;
                }
                change.cluster_time
            }
            None => cursor
                .resume_token()
                .map(|token| encode_resume_token(&token))
                .transpose()?
                .as_deref()
                .and_then(resume_token_cluster_time),
        };
        let ended = reached.ok_or_else(no_cluster_time)? > until;
        if ended || changes.unchecked.len() >= LOOKUP_BATCH as usize {
            look_up(session, at, key_fields, &mut changes).await?;
        }
        if ended {
            return Ok(Some(CopiedTransactions::new(until, changes.copied)));
        }
    }
}

/// Compare the first changes found so far with the versions that the copy holds.
async fn look_up(
    session: &ReaderSession<'_>,
    at: Timestamp,
    key_fields: &DocumentKeyFields,
    changes: &mut ChangesDuringCopy,
) -> Result<(), ReadFailure> {
    let failure = |error: mongodb::error::Error| classify_stream_error(&error, &session.namespace);
    let mut first_changes = std::mem::take(&mut changes.unchecked);
    first_changes.retain(|_, change| !changes.copied.contains(&change.transaction));
    if first_changes.is_empty() {
        return Ok(());
    }
    let ids: Vec<Bson> = first_changes
        .values()
        .map(|change| change.id.clone())
        .collect();
    let mut snapshot = snapshot_session(session.db, at).await.map_err(failure)?;
    let mut held = session
        .db
        .collection::<RawDocumentBuf>(&session.config.collection)
        .find(doc! { "_id": { "$in": ids } })
        .batch_size(LOOKUP_BATCH)
        .session(&mut snapshot)
        .await
        .map_err(failure)?;
    while let Some(document) = held.next(&mut snapshot).await {
        let document = document.map_err(failure)?;
        let id = document_id(&document, &session.namespace)?;
        let Some(change) = first_changes.remove(&key_fingerprint(id)?) else {
            continue;
        };
        if change.is_copied(Some(&document), key_fields)? {
            changes.copied.insert(change.transaction);
        }
    }
    for change in first_changes.into_values() {
        if change.is_copied(None, key_fields)? {
            changes.copied.insert(change.transaction);
        }
    }
    Ok(())
}

/// What the changes read so far say about the transactions among them.
#[derive(Default)]
struct ChangesDuringCopy {
    /// Fingerprints of the changed `_id`s.
    changed_ids: HashSet<u128>,
    /// First changes to look up in the copy, by the fingerprint of the `_id`.
    unchecked: HashMap<u128, FirstChange>,
    copied: BTreeSet<TransactionId>,
}

impl ChangesDuringCopy {
    fn add(&mut self, change: &DecodedChange<'_>, namespace: &str) -> Result<(), ConnectorError> {
        let operation = ChangeOperation::classify(change.operation);
        match operation {
            ChangeOperation::Insert
            | ChangeOperation::Update
            | ChangeOperation::Replace
            | ChangeOperation::Delete => {}
            ChangeOperation::Metadata
                if !matches!(
                    change.operation,
                    "shardCollection" | "refineCollectionShardKey"
                ) =>
            {
                return Ok(())
            }
            _ => {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB CDC read a {} event of {namespace} during its initial copy, which \
                     can then no longer be compared with the change stream. Rebuild the targets \
                     with fresh pipeline state",
                    change.operation
                )));
            }
        }
        let key = change.document_key.ok_or_else(|| {
            ConnectorError::ReadError(format!(
                "MongoDB {} event of {namespace} omitted its document key",
                change.operation
            ))
        })?;
        let id = document_id(key, namespace)?;
        let id_fingerprint = key_fingerprint(id)?;
        if !self.changed_ids.insert(id_fingerprint) {
            return Ok(());
        }
        let Some(transaction) = TransactionId::of(change)? else {
            return Ok(());
        };
        let started_from = if operation == ChangeOperation::Insert {
            StartedFrom::Nothing {
                inserted_key: key_fingerprint(RawBsonRef::Document(key))?,
            }
        } else {
            let pre_image = change.full_document_before_change;
            StartedFrom::Version(pre_image.map(version_fingerprint).transpose()?)
        };
        self.unchecked.insert(
            id_fingerprint,
            FirstChange {
                transaction,
                id: Bson::try_from(id.to_raw_bson()).map_err(|error| {
                    ConnectorError::ReadError(format!("malformed _id in {namespace}: {error}"))
                })?,
                started_from,
            },
        );
        Ok(())
    }
}

/// The first change of an `_id` after the snapshot time, made by a transaction.
struct FirstChange {
    transaction: TransactionId,
    id: Bson,
    started_from: StartedFrom,
}

/// The state that a change started from, by fingerprint.
enum StartedFrom {
    /// No document had this whole document key.
    Nothing { inserted_key: u128 },
    /// The document's version, if the server kept its pre-image.
    Version(Option<u128>),
}

impl FirstChange {
    /// Whether the copy, which holds `held` under this `_id`, holds the transaction too.
    fn is_copied(
        &self,
        held: Option<&RawDocument>,
        key_fields: &DocumentKeyFields,
    ) -> Result<bool, ConnectorError> {
        Ok(match (&self.started_from, held) {
            (StartedFrom::Nothing { inserted_key }, Some(held)) => {
                let held_key = key_fields.key_of(held)?;
                key_fingerprint(RawBsonRef::Document(&held_key))? == *inserted_key
            }
            (StartedFrom::Version(Some(version)), Some(held)) => {
                version_fingerprint(held)? != *version
            }
            (StartedFrom::Nothing { .. }, None) | (StartedFrom::Version(None), Some(_)) => false,
            (StartedFrom::Version(_), None) => true,
        })
    }
}

fn key_fingerprint(key: RawBsonRef<'_>) -> Result<u128, ConnectorError> {
    Ok(fingerprint(&index_key(canonical_extjson_value(key)?)))
}

fn version_fingerprint(document: &RawDocument) -> Result<u128, ConnectorError> {
    Ok(fingerprint(&canonical_document_extjson(document)?))
}

fn fingerprint(text: &str) -> u128 {
    let digest = Sha256::digest(text);
    let mut head = [0; 16];
    head.copy_from_slice(&digest[..16]);
    u128::from_be_bytes(head)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAMESPACE: &str = "db.docs";

    fn raw(document: &Document) -> RawDocumentBuf {
        RawDocumentBuf::from_document(document).unwrap()
    }

    /// An event of `key`, made by transaction `txn_number` if there is one.
    fn event(operation: &str, txn_number: Option<i64>, key: Document, more: Document) -> Document {
        let mut event = doc! { "operationType": operation, "documentKey": key };
        if let Some(txn_number) = txn_number {
            event.extend(doc! { "txnNumber": txn_number, "lsid": { "id": "session" } });
        }
        event.extend(more);
        event
    }

    fn changes(events: &[Document]) -> ChangesDuringCopy {
        let mut changes = ChangesDuringCopy::default();
        for event in events {
            let event = raw(event);
            changes
                .add(&decode_change(&event).unwrap(), NAMESPACE)
                .unwrap();
        }
        changes
    }

    #[test]
    fn only_a_first_change_whose_origin_the_copy_lacks_is_copied() {
        let key = || doc! { "r": 1, "_id": 7 };
        let before = |v: i32| doc! { "fullDocumentBeforeChange": { "_id": 7, "r": 1, "v": v } };
        let held = doc! { "_id": 7, "r": 1, "v": 1 };
        let moved = doc! { "_id": 7, "r": 9, "v": 1 };
        let retyped = doc! { "_id": 7.0, "r": 1, "v": 0 };
        let fields = DocumentKeyFields::of_shard_key(&doc! { "r": 1 });
        for (operation, more, copy, is_copied) in [
            ("insert", doc! {}, Some(&held), true),
            ("insert", doc! {}, Some(&moved), false),
            ("insert", doc! {}, Some(&retyped), true),
            ("insert", doc! {}, None, false),
            ("update", before(0), Some(&held), true),
            ("update", before(1), Some(&held), false),
            ("replace", before(0), Some(&held), true),
            ("replace", before(0), Some(&retyped), true),
            ("delete", before(0), Some(&moved), true),
            ("delete", before(1), Some(&held), false),
            ("delete", before(1), None, true),
            ("delete", doc! {}, None, true),
            ("update", doc! {}, Some(&held), false),
        ] {
            let changes = changes(&[event(operation, Some(1), key(), more.clone())]);
            let [change] = &changes.unchecked.values().collect::<Vec<_>>()[..] else {
                panic!("one first change");
            };
            let copy = copy.map(raw);
            assert_eq!(
                change.is_copied(copy.as_deref(), &fields).unwrap(),
                is_copied,
                "{operation} {more} over {copy:?}"
            );
        }
    }

    #[test]
    fn a_document_is_recognised_after_its_shard_key_or_the_type_of_its_id_changed() {
        let changes = changes(&[
            event("update", None, doc! { "r": 1, "_id": 7 }, doc! {}),
            event("update", Some(1), doc! { "r": 2, "_id": 7 }, doc! {}),
            event("insert", Some(1), doc! { "r": 2, "_id": 8 }, doc! {}),
            event("replace", None, doc! { "r": 1, "_id": 9 }, doc! {}),
            event("update", Some(1), doc! { "r": 1, "_id": 9.0 }, doc! {}),
        ]);
        let ids: Vec<_> = changes
            .unchecked
            .values()
            .map(|change| &change.id)
            .collect();
        assert_eq!(ids, [&Bson::Int32(8)]);
    }

    #[test]
    fn an_event_that_changes_the_document_key_ends_the_copy() {
        for operation in ["shardCollection", "refineCollectionShardKey", "drop"] {
            let event = raw(&doc! { "operationType": operation });
            let error = ChangesDuringCopy::default()
                .add(&decode_change(&event).unwrap(), NAMESPACE)
                .unwrap_err();
            assert!(error.to_string().contains(operation), "{error}");
            assert!(!error.is_transient());
        }
        let index = raw(&doc! { "operationType": "createIndexes" });
        ChangesDuringCopy::default()
            .add(&decode_change(&index).unwrap(), NAMESPACE)
            .unwrap();
    }
}
