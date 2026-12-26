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
use mongodb::bson::{doc, Bson, RawDocumentBuf, Timestamp};
use mongodb::options::{Hint, SessionOptions};
use mongodb::ClientSession;
use serde_json::Value;

use super::super::buffering::{BufferedMongoPayload, SnapshotRecord};
use super::super::checkpoint::SnapshotCut;
use super::super::document_key::{document_id, DocumentKeyFields};
use super::failure::{classify_stream_error, ReadFailure};
use super::reconnect::back_off;
use super::{namespace, reader_stopping, ConnectorError, MongoDbSourceConfig, ReaderSession};
use crate::mongodb::change_event::{canonical_extjson_value, index_key};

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
    if let Some(key) = after_key.as_deref() {
        let value: Value = serde_json::from_str(key).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB snapshot resume key is invalid: {error}"
            ))
        })?;
        let id = Bson::try_from(value).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "MongoDB snapshot resume key is not Extended JSON: {error}"
            ))
        })?;
        // Strings can also be equal under the collection's collation, which only the server knows.
        let copies = collection
            .count_documents(doc! { "_id": { "$eq": id.clone() } })
            .limit(2)
            .session(&mut snapshot)
            .await
            .map_err(|error| classify_stream_error(&error, namespace))?;
        if copies > 1 {
            return Err(repeated_id(key, namespace));
        }
        find = find.min(doc! { "_id": id });
    }
    let mut cursor = find
        .session(&mut snapshot)
        .await
        .map_err(|error| classify_stream_error(&error, namespace))?;
    let mut stream = cursor.stream(&mut snapshot);
    let mut last_index_key = None;
    while let Some(next) = stream.next().await {
        if reader_stopping(shutdown_rx) {
            return Ok(false);
        }
        let raw = next.map_err(|error| classify_stream_error(&error, namespace))?;
        let id = document_id(&raw, namespace)?;
        let id = canonical_extjson_value(id)?;
        let key = id.to_string();
        let index_key = Some(index_key(id));
        if index_key == last_index_key {
            return Err(repeated_id(&key, namespace));
        }
        last_index_key = index_key;
        // `min` includes the last document copied before.
        if after_key.as_deref() == Some(key.as_str()) {
            continue;
        }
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

fn repeated_id(key: &str, namespace: &str) -> ReadFailure {
    ConnectorError::ConfigurationError(format!(
        "MongoDB CDC snapshot.mode=initial found two documents with _id {key} in {namespace}, on \
         different shards. A copy continues after the last _id, so each must be unique: remove \
         one of the two, then rebuild the targets with fresh pipeline state"
    ))
    .into()
}
