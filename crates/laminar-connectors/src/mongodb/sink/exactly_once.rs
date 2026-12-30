//! What exactly-once delivery adds to the sink: the state of its epochs and publications, and what
//! the target must be for committed checkpoints to be publishable.

use std::collections::BTreeSet;

use arrow_schema::Schema;
use mongodb::bson::Document;
use mongodb::{IndexModel, Namespace};

use super::bulk::has_simple_collation;
use super::exact_commit::Publisher;
use super::is_namespace_exists;
use super::staged_epoch::StagedEpoch;
use super::{ConnectorError, MongoDbSink, MongoDbSinkConfig, WriteMode};
use crate::mongodb::schema_metadata::collection_entry;

pub(super) struct ExactlyOnce {
    pub(super) commit_collection: String,
    pub(super) staged: StagedEpoch,
    /// The writer of the last publication; absent while one runs and after one failed.
    pub(super) publisher: parking_lot::Mutex<Option<Publisher>>,
}

impl ExactlyOnce {
    /// `None` unless `config` is exactly-once.
    pub(super) fn new(config: &MongoDbSinkConfig) -> Option<Self> {
        let options = config.exactly_once.as_ref()?;
        let target = Namespace::new(&config.database, &config.collection);
        let newest_per_key = matches!(config.write_mode, WriteMode::Upsert { .. });
        Some(Self {
            commit_collection: options.commit_collection.clone(),
            staged: StagedEpoch::new(target, options.epoch_max_bytes, newest_per_key),
            publisher: parking_lot::Mutex::new(None),
        })
    }
}

/// Refuse an `_id` column that is not the whole upsert key. Publishing only the last write of each
/// key could change a document's `_id` or give two documents the same one; MongoDB refuses both.
pub(super) fn require_id_as_whole_key(
    schema: &Schema,
    key_fields: &[String],
) -> Result<(), ConnectorError> {
    if key_fields == ["_id"] || schema.field_with_name("_id").is_err() {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(format!(
        "exactly-once MongoDB upserts by {key_fields:?} cannot write '_id': a checkpoint publishes \
         only the last write of each key, so MongoDB could refuse an '_id' that changed or that \
         another document still has; make '_id' the only key field or remove that column from the \
         input"
    )))
}

impl MongoDbSink {
    /// Refuse a target whose transactions would fail once a checkpoint has committed, when the
    /// pipeline can no longer take its output back.
    pub(super) async fn require_publishable_target(
        &self,
        hello: &Document,
        db: &mongodb::Database,
        commit_collection: &str,
    ) -> Result<(), ConnectorError> {
        let has_transactions =
            hello.contains_key("setName") || hello.get_str("msg") == Ok("isdbgrid");
        if !has_transactions {
            return Err(ConnectorError::ConfigurationError(
                "exactly-once MongoDB output needs transactions, which a standalone server does \
                 not have; use a replica set or a sharded cluster"
                    .into(),
            ));
        }
        require_transactional(db, &self.config.collection).await?;
        require_transactional(db, commit_collection).await?;
        if let WriteMode::Upsert { key_fields } = &self.config.write_mode {
            self.require_publishable_upserts(db, key_fields).await?;
        }
        Ok(())
    }

    async fn require_publishable_upserts(
        &self,
        db: &mongodb::Database,
        key_fields: &[String],
    ) -> Result<(), ConnectorError> {
        let refuse = |reason: String| {
            ConnectorError::SchemaMismatch(format!(
                "exactly-once upserts into MongoDB collection '{}' {reason}",
                self.config.collection
            ))
        };
        if !self.target_has_simple_collation(db).await? {
            return Err(refuse(
                "need the simple collation, so that distinct keys never match one document".into(),
            ));
        }
        let key: BTreeSet<&str> = key_fields.iter().map(String::as_str).collect();
        let indexes = self.target_indexes(db).await?;
        if !indexes.iter().any(|index| finds_by_key(index, &key)) {
            return Err(refuse(format!(
                "need an index that starts with the key fields {key_fields:?}, with the simple \
                 collation and no partial filter; without one each write scans the collection \
                 inside the transaction"
            )));
        }
        match indexes.iter().find(|index| spans_keys(index, &key)) {
            None => Ok(()),
            Some(index) => Err(refuse(format!(
                "cannot keep the unique index {} valid: a checkpoint publishes only the last \
                 write of each key, so two keys can hold one indexed value for a moment; drop the \
                 index, or recreate it with the key fields {key_fields:?} and the simple collation",
                index.keys
            ))),
        }
    }
}

/// Create the collection of commit markers unless it exists.
pub(super) async fn create_commit_collection(
    db: &mongodb::Database,
    name: &str,
) -> Result<(), ConnectorError> {
    if let Err(error) = db.create_collection(name).await {
        if !is_namespace_exists(&error) {
            return Err(ConnectorError::ConnectionFailed(format!(
                "create MongoDB commit collection '{name}': {error}"
            )));
        }
    }
    Ok(())
}

async fn require_transactional(db: &mongodb::Database, name: &str) -> Result<(), ConnectorError> {
    use mongodb::results::{CollectionSpecification, CollectionType};

    let spec = collection_entry::<CollectionSpecification>(db, name).await?;
    let is_transactional = spec.is_none_or(|spec| {
        spec.collection_type == CollectionType::Collection && spec.options.capped != Some(true)
    });
    if is_transactional {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(format!(
        "exactly-once MongoDB output cannot use '{name}': it must be an ordinary collection that \
         is not capped, because MongoDB writes no other in a transaction"
    )))
}

/// Whether MongoDB can find a document by `key` through `index`.
fn finds_by_key(index: &IndexModel, key: &BTreeSet<&str>) -> bool {
    let leading: BTreeSet<&str> = index
        .keys
        .keys()
        .take(key.len())
        .map(String::as_str)
        .collect();
    let options = index.options.as_ref();
    let is_partial = options.is_some_and(|options| options.partial_filter_expression.is_some());
    let is_hidden = options.is_some_and(|options| options.hidden == Some(true));
    leading == *key && !is_partial && !is_hidden && has_simple_collation(index)
}

/// Whether `index` can refuse a write because of a document with another key. The index on `_id` is
/// left out: upserts write an `_id` only as their whole key.
fn spans_keys(index: &IndexModel, key: &BTreeSet<&str>) -> bool {
    let fields: BTreeSet<&str> = index.keys.keys().map(String::as_str).collect();
    let options = index.options.as_ref();
    let is_unique = options.and_then(|options| options.unique) == Some(true);
    is_unique
        && fields != BTreeSet::from(["_id"])
        && !(key.is_subset(&fields) && has_simple_collation(index))
}
