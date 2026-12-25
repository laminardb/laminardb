//! Initial collection snapshot tied to the change-stream boundary.
//!
//! Protocol: choose a majority snapshot time `T` from the server, prove the change stream can
//! start just after `T`, durably commit `T` before copying anything, copy the collection with
//! `readConcern: snapshot` at `T` in `_id` order, then stream every change after `T`.
//! A snapshot at `T` contains every write committed at or before `T`, and the stream starts at
//! the first cluster time after `T`, so every write arrives once. On a replica set every operation
//! of a transaction shares its commit time. On a sharded cluster the stream can deliver a
//! transaction that the copy holds, so `sharded_copy` finds those before the stream starts.

use futures_util::StreamExt;
use mongodb::bson::{doc, Bson, RawBson, RawBsonRef, RawDocumentBuf, Timestamp};
use mongodb::options::{Hint, SessionOptions};
use mongodb::ClientSession;

use super::super::buffering::{BufferedMongoPayload, SnapshotRecord};
use super::super::checkpoint::SnapshotCut;
use super::super::document_key::{document_id, DocumentKeyFields};
use super::failure::{classify_stream_error, ReadFailure};
use super::reconnect::back_off;
use super::{namespace, reader_stopping, ConnectorError, MongoDbSourceConfig, ReaderSession};
use crate::mongodb::change_event::canonical_extjson;

fn driver_error(config: &MongoDbSourceConfig, error: &mongodb::error::Error) -> ConnectorError {
    match classify_stream_error(error, &namespace(config)) {
        ReadFailure::Permanent(error) => error,
        ReadFailure::Transient(message) => ConnectorError::ConnectionFailed(message),
    }
}

/// Majority-committed snapshot time chosen by the server for a one-document probe read.
pub(super) async fn choose_snapshot_time(
    db: &mongodb::Database,
    config: &MongoDbSourceConfig,
) -> Result<Timestamp, ConnectorError> {
    let mut session = db
        .client()
        .start_session()
        .snapshot(true)
        .await
        .map_err(|error| driver_error(config, &error))?;
    db.collection::<RawDocumentBuf>(&config.collection)
        .find_one(doc! {})
        .projection(doc! { "_id": 1 })
        .session(&mut session)
        .await
        .map_err(|error| driver_error(config, &error))?;
    session.snapshot_time().ok_or_else(|| {
        ConnectorError::ConfigurationError(format!(
            "MongoDB did not report a snapshot time for {}; snapshot reads need a replica set \
             or sharded cluster running MongoDB 5.0 or later",
            namespace(config)
        ))
    })
}

/// Seconds since the snapshot time `at` by this node's clock. `MongoDB` serves reads at `at` only
/// for `minSnapshotHistoryWindowInSeconds`, so the copy must finish before the age reaches it.
pub(super) fn age_secs(at: Timestamp) -> i64 {
    (laminar_core::time::now_unix_millis() / 1_000 - i64::from(at.time)).max(0)
}

/// Wait until a checkpoint carrying the fresh snapshot cut is durable. Copying before that
/// would let a crash restart a new cut over partially written targets. `Ok(false)` = shutdown.
pub(super) async fn await_committed_cut(
    mut committed: tokio::sync::watch::Receiver<bool>,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool, ConnectorError> {
    if reader_stopping(shutdown_rx) {
        return Ok(false);
    }
    tracing::info!(
        "MongoDB CDC initial snapshot waits for a committed checkpoint carrying its cut \
         before copying; with manual checkpoints, take one after start"
    );
    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => Ok(false),
        result = committed.wait_for(|committed| *committed) => result.map(|_| true).map_err(|_| {
            ConnectorError::Internal("MongoDB snapshot commit signal closed".into())
        }),
    }
}

/// A session whose reads see the majority-committed data of cluster time `at`.
pub(super) async fn snapshot_session(
    db: &mongodb::Database,
    at: Timestamp,
) -> mongodb::error::Result<ClientSession> {
    let options = SessionOptions::builder()
        .snapshot(true)
        .snapshot_time(at)
        .build();
    db.client().start_session().with_options(options).await
}

/// Copy every document after `cut.after_key` at `cut.at`. `Ok(false)` means shutdown.
pub(super) async fn scan(
    session: &ReaderSession<'_>,
    cut: &SnapshotCut,
    key_fields: &DocumentKeyFields,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool, ConnectorError> {
    let mut after_key = cut.after_key.clone();
    let mut consecutive_failures = 0;
    loop {
        let attempt_start = after_key.clone();
        match scan_from(session, cut.at, &mut after_key, key_fields, shutdown_rx).await {
            Ok(completed) => return Ok(completed),
            Err(ReadFailure::Permanent(error)) => return Err(error),
            Err(ReadFailure::Transient(message)) => {
                // Only copy progress resets the budget, as stream progress does for changes.
                if after_key != attempt_start {
                    consecutive_failures = 0;
                }
                if !back_off(
                    &message,
                    "MongoDB snapshot scan",
                    shutdown_rx,
                    &session.output.metrics,
                    &mut consecutive_failures,
                )
                .await?
                {
                    return Ok(false);
                }
            }
        }
    }
}

async fn scan_from(
    session: &ReaderSession<'_>,
    at: Timestamp,
    after_key: &mut Option<String>,
    key_fields: &DocumentKeyFields,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool, ReadFailure> {
    let namespace = &session.namespace;
    let mut snapshot = snapshot_session(session.db, at)
        .await
        .map_err(|error| classify_stream_error(&error, namespace))?;
    // `min` with the `_id` index hint resumes in index order across BSON types; `$gt` would
    // compare only within one type bracket and skip documents with other `_id` types.
    let collection = session
        .db
        .collection::<RawDocumentBuf>(&session.config.collection);
    let mut find = collection
        .find(doc! {})
        .sort(doc! { "_id": 1 })
        .hint(Hint::Keys(doc! { "_id": 1 }))
        .batch_size(session.config.cursor_batch_size());
    let mut last_integer = None;
    if let Some(key) = after_key.as_deref() {
        let value: serde_json::Value = serde_json::from_str(key).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB snapshot resume key is invalid: {error}"
            ))
        })?;
        let id = Bson::try_from(value).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB snapshot resume key is not Extended JSON: {error}"
            ))
        })?;
        last_integer = RawBson::try_from(id.clone())
            .ok()
            .and_then(|id| integer(id.as_raw_bson_ref()));
        find = find.min(doc! { "_id": id });
    }
    let mut cursor = find
        .session(&mut snapshot)
        .await
        .map_err(|error| classify_stream_error(&error, namespace))?;
    let mut stream = cursor.stream(&mut snapshot);
    let mut skip_resume_key = after_key.is_some();
    while let Some(next) = stream.next().await {
        if reader_stopping(shutdown_rx) {
            return Ok(false);
        }
        let raw = next.map_err(|error| classify_stream_error(&error, namespace))?;
        let id = document_id(&raw, namespace)?;
        let key = canonical_extjson(id)?;
        if std::mem::take(&mut skip_resume_key) && after_key.as_deref() == Some(key.as_str()) {
            continue;
        }
        let id_integer = integer(id);
        if after_key.as_deref() == Some(key.as_str())
            || (id_integer.is_some() && id_integer == last_integer)
        {
            return Err(ConnectorError::ConfigurationError(format!(
                "MongoDB CDC snapshot.mode=initial found two documents with _id {key} in \
                 {namespace}, on different shards. A copy continues after the last _id, so each \
                 must be unique: remove one of the two, then rebuild the targets with fresh \
                 pipeline state"
            ))
            .into());
        }
        last_integer = id_integer;
        let record = SnapshotRecord {
            document_key: key_fields.key_of(&raw)?,
            raw,
            key: key.clone(),
        };
        if !session
            .output
            .send(BufferedMongoPayload::Snapshot(record), shutdown_rx)
            .await?
        {
            return Ok(false);
        }
        session.output.metrics.snapshot_documents.inc();
        *after_key = Some(key);
    }
    Ok(true)
}

/// The whole number an `_id` holds: the index orders `1`, `1L` and `1.0` as equal, so shards can
/// hold one each.
fn integer(id: RawBsonRef<'_>) -> Option<i64> {
    match id {
        RawBsonRef::Int32(id) => Some(i64::from(id)),
        RawBsonRef::Int64(id) => Some(id),
        RawBsonRef::Double(id) => {
            #[allow(clippy::cast_possible_truncation)] // Checked by converting back.
            let whole = id as i64;
            #[allow(clippy::cast_precision_loss, clippy::float_cmp)]
            (whole as f64 == id).then_some(whole)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_numbers_of_every_type_compare_as_the_index_orders_them() {
        for id in [
            RawBsonRef::Int32(3),
            RawBsonRef::Int64(3),
            RawBsonRef::Double(3.0),
        ] {
            assert_eq!(integer(id), Some(3));
        }
        for id in [
            RawBsonRef::Double(3.5),
            RawBsonRef::Double(f64::NAN),
            RawBsonRef::Double(f64::INFINITY),
            RawBsonRef::String("3"),
        ] {
            assert_eq!(integer(id), None);
        }
    }
}
