//! `MongoDB` connector configuration.
//!
//! Provides [`MongoDbSourceConfig`] for the CDC change stream source and
//! [`MongoDbSinkConfig`] for the write sink. Both support construction
//! from a generic [`ConnectorConfig`] key-value map and programmatic builders.
//!
//! User-supplied change-stream pipelines are limited to `$match` stages so they
//! cannot alter `MongoDB`'s resume token.

use std::time::Duration;

use crate::config::ConnectorConfig;
use crate::error::ConnectorError;

use super::timeseries::{CollectionKind, TimeSeriesConfig, TimeSeriesGranularity};
use super::write_model::WriteMode;

mod exactly_once;

pub use exactly_once::ExactlyOnceConfig;
pub(super) use exactly_once::DEFAULT_COMMIT_COLLECTION;

const REMOVED_SOURCE_CONFIG_KEYS: &[&str] = &[
    "batch.size",
    "max.buffered.events",
    "max.await.time.ms",
    "resume.token.store",
    "split.large.events",
    "max.poll.records",
];

const SOURCE_CONFIG_KEYS: &[&str] = &[
    "connection.uri",
    "database",
    "collection",
    "output.mode",
    "snapshot.mode",
    "full.document.mode",
    "objectid.columns",
    "document.json.column",
    "change.time.column",
    "change.time.idle.advance",
    "event.time.idle.column",
    "event.time.idle.max.lag.ms",
    "pipeline",
    "max.buffered.bytes",
    "laminar.source.name",
    "_arrow_schema",
    "_primary_key_columns",
];

pub(super) const DEFAULT_MAX_BUFFERED_BYTES: usize = 64 * 1024 * 1024;
pub(super) const MAX_PIPELINE_STAGES: usize = 64;
pub(super) const MAX_PIPELINE_JSON_BYTES: usize = 256 * 1024;
const MIN_BUFFERED_BYTES: usize = 1024 * 1024;
const MAX_BUFFERED_BYTES: usize = 4 * 1024 * 1024 * 1024;
const ESTIMATED_BUFFERED_ITEM_BYTES: usize = 64 * 1024;
const MAX_READER_CHANNEL_ITEMS: usize = 4096;
const MAX_CURSOR_BATCH_ITEMS: u32 = 1000;

const SINK_CONFIG_KEYS: &[&str] = &[
    "auto.create",
    "connection.uri",
    "database",
    "collection",
    "flush.interval.ms",
    "write.mode",
    "write.mode.key_fields",
    "replay.source.namespace",
    "timeseries.time_field",
    "timeseries.meta_field",
    "timeseries.granularity",
    "timeseries.bucket_max_span_seconds",
    "timeseries.bucket_rounding_seconds",
    "timeseries.expire_after_seconds",
    "delivery.guarantee",
    "commit.collection",
    "epoch.max.bytes",
    "sink.write.timeout.ms",
    "_arrow_schema",
];

const REMOVED_SINK_CONFIG_KEYS: &[&str] = &["batch.size", "write_concern.timeout_ms"];

/// Mode for requesting full documents on update events.
///
/// Controls the `fullDocument` option on the change stream cursor.
/// The choice has significant correctness and performance implications.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FullDocumentMode {
    /// Default: only the delta (`updateDescription`) for update events.
    /// `fullDocument` is `None` on updates.
    #[default]
    Delta,

    /// `fullDocument: "required"` — the collection must have
    /// `changeStreamPreAndPostImages` enabled. Admission fails before the
    /// change stream opens when the option is disabled.
    #[serde(rename = "required")]
    RequirePostImage,
}

str_enum!(FullDocumentMode, lowercase, ConnectorError, "unknown full document mode",
    Delta => "delta";
    RequirePostImage => "required"
);

/// What a `MongoDB` CDC source emits for each change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceOutputMode {
    /// Every captured event becomes an immutable, versioned history record.
    #[default]
    History,
    /// Full documents become keyed puts and deletes become key-only tombstones.
    Document,
    /// Full documents as a Z-set with a trailing `__weight`: an insert adds the post-image, a
    /// delete retracts the pre-image, and an update or replace retracts the pre-image then adds
    /// the post-image.
    Changelog,
    /// Each inserted document becomes one appended row of typed columns. A delete is skipped,
    /// so rows keep what was inserted, and an update or replace stops the source.
    Insert,
}

str_enum!(SourceOutputMode, lowercase, ConnectorError, "unknown output mode",
    History => "history";
    Document => "document";
    Changelog => "changelog";
    Insert => "insert"
);

impl SourceOutputMode {
    /// Whether rows are typed columns projected from documents rather than history records.
    #[must_use]
    pub fn projects_documents(self) -> bool {
        match self {
            Self::History => false,
            Self::Document | Self::Changelog | Self::Insert => true,
        }
    }
}

/// Whether a fresh source copies the existing collection before streaming changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotMode {
    /// Capture only changes made after the source first opens.
    #[default]
    Never,
    /// Copy the collection at one snapshot time, then stream every change after that time.
    Initial,
}

str_enum!(SnapshotMode, lowercase, ConnectorError, "unknown snapshot mode",
    Never => "never";
    Initial => "initial"
);

/// Configuration for the `MongoDB` CDC source connector.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoDbSourceConfig {
    /// `MongoDB` connection URI (e.g., `mongodb://host:27017`).
    pub connection_uri: String,

    /// Database name.
    pub database: String,

    /// Fixed collection name.
    pub collection: String,

    /// History records, keyed document mutations, or a weighted document changelog.
    #[serde(default)]
    pub output_mode: SourceOutputMode,

    /// Changes only, or an initial collection snapshot followed by changes.
    #[serde(default)]
    pub snapshot_mode: SnapshotMode,

    /// Full document retrieval mode for update events.
    pub full_document_mode: FullDocumentMode,

    /// Projected `Utf8` columns whose BSON values must be `ObjectId`s.
    #[serde(default)]
    pub objectid_columns: Vec<String>,

    /// Projected `Utf8` column that receives the complete canonical Extended JSON document.
    #[serde(default)]
    pub document_json_column: Option<String>,

    /// Document-mode `TIMESTAMP NOT NULL` column that receives each change's server wall time,
    /// deletes included, so a watermark can follow the changes. See `change_time_idle_advance`.
    #[serde(default)]
    pub change_time_column: Option<String>,

    /// Whether the change-time column advances with the server's cluster time while the
    /// collection is quiet. Each change's time is then its wall time lifted to its cluster
    /// time's second.
    #[serde(default)]
    pub change_time_idle_advance: bool,

    /// Insert-mode document timestamp column that advances with the server's cluster time while
    /// the collection is quiet.
    #[serde(default)]
    pub event_time_idle: Option<IdleEventTime>,

    /// Additional `$match` stages applied when the change stream opens.
    #[serde(default)]
    pub pipeline: Vec<serde_json::Value>,

    /// Maximum retained decoded bytes across the reader channel and poll buffer.
    #[serde(default = "default_max_buffered_bytes")]
    pub max_buffered_bytes: usize,
}

/// A document timestamp column whose event time advances while the collection is quiet.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IdleEventTime {
    /// Projected `TIMESTAMP` column read from each inserted document.
    pub column: String,
    /// The most a document's time trails the server's cluster time when the document is
    /// written. The cluster time's second, less this lag, is the floor of the times to come; a
    /// later document below the watermark is late.
    pub max_lag_ms: u32,
}

const MAX_EVENT_TIME_IDLE_LAG_MS: u32 = 86_400_000;

fn default_max_buffered_bytes() -> usize {
    DEFAULT_MAX_BUFFERED_BYTES
}

impl Default for MongoDbSourceConfig {
    fn default() -> Self {
        Self {
            connection_uri: "mongodb://localhost:27017".to_string(),
            database: String::new(),
            collection: String::new(),
            output_mode: SourceOutputMode::default(),
            snapshot_mode: SnapshotMode::default(),
            full_document_mode: FullDocumentMode::default(),
            objectid_columns: Vec::new(),
            document_json_column: None,
            change_time_column: None,
            change_time_idle_advance: false,
            event_time_idle: None,
            pipeline: Vec::new(),
            max_buffered_bytes: default_max_buffered_bytes(),
        }
    }
}

impl MongoDbSourceConfig {
    /// Creates a new source config with required fields.
    #[must_use]
    pub fn new(connection_uri: &str, database: &str, collection: &str) -> Self {
        Self {
            connection_uri: connection_uri.to_string(),
            database: database.to_string(),
            collection: collection.to_string(),
            ..Self::default()
        }
    }

    /// Private queue capacity derived from the one public ownership budget.
    pub(crate) fn reader_channel_capacity(&self) -> usize {
        (self.max_buffered_bytes / ESTIMATED_BUFFERED_ITEM_BYTES).clamp(1, MAX_READER_CHANNEL_ITEMS)
    }

    /// Cursor batch hint derived from the one public ownership budget.
    pub(crate) fn cursor_batch_size(&self) -> u32 {
        u32::try_from(self.reader_channel_capacity())
            .unwrap_or(MAX_CURSOR_BATCH_ITEMS)
            .min(MAX_CURSOR_BATCH_ITEMS)
    }

    /// Validates the configuration.
    ///
    /// # Errors
    ///
    /// Returns `ConnectorError::ConfigurationError` for invalid settings.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        crate::config::require_non_empty(&self.connection_uri, "connection_uri")?;
        crate::config::require_non_empty(&self.database, "database")?;
        crate::config::require_non_empty(&self.collection, "collection")?;
        if self.collection == "*" {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC collection must name one fixed collection; database-wide wildcard \
                 streams cannot be bound to an immutable collection UUID"
                    .into(),
            ));
        }

        if !(MIN_BUFFERED_BYTES..=MAX_BUFFERED_BYTES).contains(&self.max_buffered_bytes) {
            return Err(ConnectorError::ConfigurationError(format!(
                "max.buffered.bytes must be between {MIN_BUFFERED_BYTES} and \
                     {MAX_BUFFERED_BYTES}"
            )));
        }

        validate_pipeline(&self.pipeline)?;
        self.validate_output_shape()
    }

    fn validate_output_shape(&self) -> Result<(), ConnectorError> {
        if self.snapshot_mode == SnapshotMode::Initial && !self.pipeline.is_empty() {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC snapshot.mode=initial cannot use a change-stream pipeline; its \
                 $match stages filter change events, not the copied documents"
                    .into(),
            ));
        }
        if self.change_time_column.is_some() {
            match self.output_mode {
                SourceOutputMode::Document => {}
                SourceOutputMode::Insert if self.snapshot_mode == SnapshotMode::Never => {}
                SourceOutputMode::Insert => {
                    return Err(ConnectorError::ConfigurationError(
                        "MongoDB CDC change.time.column in output.mode=insert requires \
                         snapshot.mode=never: a copied document carries no insert time"
                            .into(),
                    ));
                }
                SourceOutputMode::History | SourceOutputMode::Changelog => {
                    return Err(ConnectorError::ConfigurationError(
                        "MongoDB CDC change.time.column requires output.mode=document or insert"
                            .into(),
                    ));
                }
            }
        }
        if self.change_time_idle_advance && self.change_time_column.is_none() {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC change.time.idle.advance requires change.time.column: it advances \
                 that column while the collection is quiet"
                    .into(),
            ));
        }
        if let Some(idle) = &self.event_time_idle {
            self.validate_event_time_idle(idle)?;
        }
        match self.output_mode {
            SourceOutputMode::History => {
                if !self.objectid_columns.is_empty() || self.document_json_column.is_some() {
                    return Err(ConnectorError::ConfigurationError(
                        "MongoDB CDC objectid.columns and document.json.column require \
                         output.mode=document, changelog or insert"
                            .into(),
                    ));
                }
            }
            SourceOutputMode::Document | SourceOutputMode::Changelog | SourceOutputMode::Insert => {
                let mode = self.output_mode;
                // An insert event always carries the inserted document.
                if mode != SourceOutputMode::Insert
                    && self.full_document_mode != FullDocumentMode::RequirePostImage
                {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "MongoDB CDC output.mode={mode} requires full.document.mode=required: \
                         each update needs the exact post-image"
                    )));
                }
                if !self.pipeline.is_empty() {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "MongoDB CDC output.mode={mode} cannot use a change-stream pipeline; \
                         filtering changes would leave stale documents downstream or hide an \
                         update that stops an insert stream"
                    )));
                }
                if mode == SourceOutputMode::Changelog
                    && self.snapshot_mode != SnapshotMode::Initial
                {
                    return Err(ConnectorError::ConfigurationError(
                        "MongoDB CDC output.mode=changelog requires snapshot.mode=initial: a \
                         retraction of a document that was never emitted would corrupt \
                         downstream state"
                            .into(),
                    ));
                }
                let mut seen = std::collections::HashSet::new();
                for column in self
                    .objectid_columns
                    .iter()
                    .chain(self.document_json_column.iter())
                    .chain(self.change_time_column.iter())
                    .chain(self.event_time_idle.iter().map(|idle| &idle.column))
                {
                    if column.trim().is_empty() || !seen.insert(column.as_str()) {
                        return Err(ConnectorError::ConfigurationError(format!(
                            "MongoDB CDC projection column '{column}' is empty or listed twice"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// The document timestamp column `event.time.idle.column` names, when set.
    #[must_use]
    pub(crate) fn event_time_idle_column(&self) -> Option<&str> {
        self.event_time_idle
            .as_ref()
            .map(|idle| idle.column.as_str())
    }

    fn validate_event_time_idle(&self, idle: &IdleEventTime) -> Result<(), ConnectorError> {
        if self.output_mode != SourceOutputMode::Insert || self.snapshot_mode != SnapshotMode::Never
        {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC event.time.idle.column requires output.mode=insert with \
                 snapshot.mode=never: only an insert stream drops late rows, and a copied \
                 document can carry any earlier time"
                    .into(),
            ));
        }
        if self.change_time_idle_advance {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB CDC event.time.idle.column cannot be combined with \
                 change.time.idle.advance: a source advances one event-time column"
                    .into(),
            ));
        }
        if idle.max_lag_ms > MAX_EVENT_TIME_IDLE_LAG_MS {
            return Err(ConnectorError::ConfigurationError(format!(
                "MongoDB CDC event.time.idle.max.lag.ms must be at most \
                 {MAX_EVENT_TIME_IDLE_LAG_MS} (one day), got {}",
                idle.max_lag_ms
            )));
        }
        Ok(())
    }

    /// Parses configuration from a generic [`ConnectorConfig`].
    ///
    /// # Errors
    ///
    /// Returns `ConnectorError` if required keys are missing or invalid.
    pub fn from_config(config: &ConnectorConfig) -> Result<Self, ConnectorError> {
        if let Some(key) = REMOVED_SOURCE_CONFIG_KEYS
            .iter()
            .find(|key| config.get(key).is_some())
        {
            let reason = if *key == "max.buffered.events" {
                "retained ownership is bounded by max.buffered.bytes instead"
            } else {
                "the connector did not execute it"
            };
            return Err(ConnectorError::ConfigurationError(format!(
                "MongoDB CDC property '{key}' is not supported: {reason}"
            )));
        }

        config.reject_unknown_properties(SOURCE_CONFIG_KEYS, "MongoDB CDC")?;

        let mut cfg = Self {
            connection_uri: config.require("connection.uri")?.to_string(),
            database: config.require("database")?.to_string(),
            collection: config.require("collection")?.to_string(),
            ..Self::default()
        };

        if let Some(mode) = config.get_parsed::<SourceOutputMode>("output.mode")? {
            cfg.output_mode = mode;
        }
        if let Some(mode) = config.get_parsed::<SnapshotMode>("snapshot.mode")? {
            cfg.snapshot_mode = mode;
        }
        if let Some(mode) = config.get_parsed::<FullDocumentMode>("full.document.mode")? {
            cfg.full_document_mode = mode;
        }
        if let Some(columns) = config.get("objectid.columns") {
            cfg.objectid_columns = columns.split(',').map(|c| c.trim().to_string()).collect();
        }
        cfg.document_json_column = config
            .get("document.json.column")
            .map(|column| column.trim().to_string());
        cfg.change_time_column = config
            .get("change.time.column")
            .map(|column| column.trim().to_string());
        cfg.change_time_idle_advance = config
            .get_parsed::<bool>("change.time.idle.advance")?
            .unwrap_or(false);
        cfg.event_time_idle =
            match (
                config.get("event.time.idle.column"),
                config.get_parsed::<u32>("event.time.idle.max.lag.ms")?,
            ) {
                (Some(column), Some(max_lag_ms)) => Some(IdleEventTime {
                    column: column.trim().to_string(),
                    max_lag_ms,
                }),
                (None, None) => None,
                _ => return Err(ConnectorError::ConfigurationError(
                    "MongoDB CDC event.time.idle.column and event.time.idle.max.lag.ms are set \
                     together: the lag bounds how far that column trails the server's clock"
                        .into(),
                )),
            };
        if let Some(pipeline) = config.get("pipeline") {
            cfg.pipeline = parse_pipeline_property(pipeline)?;
        }
        if let Some(max) = config.get_parsed::<usize>("max.buffered.bytes")? {
            cfg.max_buffered_bytes = max;
        }

        cfg.validate()?;
        Ok(cfg)
    }
}

fn canonicalize_json(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(canonicalize_json).collect())
        }
        serde_json::Value::Object(object) => {
            let mut fields: Vec<_> = object.into_iter().collect();
            fields.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            serde_json::Value::Object(
                fields
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize_json(value)))
                    .collect(),
            )
        }
        scalar => scalar,
    }
}

pub(crate) fn canonical_pipeline_json(pipeline: &[serde_json::Value]) -> String {
    let canonical = canonicalize_json(serde_json::Value::Array(pipeline.to_vec()));
    serde_json::to_string(&canonical).expect("serde_json::Value serialization cannot fail")
}

fn normalized_pipeline(
    pipeline: &[serde_json::Value],
) -> Result<Vec<serde_json::Value>, ConnectorError> {
    if pipeline.len() > MAX_PIPELINE_STAGES {
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB CDC pipeline has {} stages; the maximum is {MAX_PIPELINE_STAGES}",
            pipeline.len()
        )));
    }

    let encoded = serde_json::to_vec(pipeline).map_err(|error| {
        ConnectorError::ConfigurationError(format!(
            "MongoDB CDC pipeline cannot be encoded as JSON: {error}"
        ))
    })?;
    if encoded.len() > MAX_PIPELINE_JSON_BYTES {
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB CDC pipeline is {} bytes; the maximum is {MAX_PIPELINE_JSON_BYTES}",
            encoded.len()
        )));
    }

    let canonical: Vec<_> = pipeline.iter().cloned().map(canonicalize_json).collect();
    for (i, stage) in canonical.iter().enumerate() {
        let obj = stage.as_object().ok_or_else(|| {
            ConnectorError::ConfigurationError(format!("pipeline stage {i} must be a JSON object"))
        })?;
        if obj.len() != 1 || !obj.contains_key("$match") {
            return Err(ConnectorError::ConfigurationError(format!(
                "pipeline stage {i} is unsafe: MongoDB CDC only supports $match stages because \
                 projection/replacement stages can alter the resume token"
            )));
        }
        if !obj["$match"].is_object() {
            return Err(ConnectorError::ConfigurationError(format!(
                "pipeline stage {i} must contain a JSON object as $match"
            )));
        }
        mongodb::bson::to_document(stage).map_err(|error| {
            ConnectorError::ConfigurationError(format!(
                "pipeline stage {i} cannot be represented as BSON: {error}"
            ))
        })?;
    }

    let canonical_bytes = canonical_pipeline_json(&canonical).len();
    if canonical_bytes > MAX_PIPELINE_JSON_BYTES {
        return Err(ConnectorError::ConfigurationError(format!(
            "canonical MongoDB CDC pipeline is {canonical_bytes} bytes; the maximum is \
             {MAX_PIPELINE_JSON_BYTES}"
        )));
    }
    Ok(canonical)
}

fn parse_pipeline_property(raw: &str) -> Result<Vec<serde_json::Value>, ConnectorError> {
    if raw.len() > MAX_PIPELINE_JSON_BYTES {
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB CDC pipeline property is {} bytes; the maximum is \
             {MAX_PIPELINE_JSON_BYTES}",
            raw.len()
        )));
    }
    let value: serde_json::Value = serde_json::from_str(raw).map_err(|error| {
        ConnectorError::ConfigurationError(format!(
            "MongoDB CDC pipeline must be valid JSON: {error}"
        ))
    })?;
    let serde_json::Value::Array(pipeline) = value else {
        return Err(ConnectorError::ConfigurationError(
            "MongoDB CDC pipeline must be a JSON array".into(),
        ));
    };
    normalized_pipeline(&pipeline)
}

/// Restrict change-stream pipelines to bounded `$match` stages.
fn validate_pipeline(pipeline: &[serde_json::Value]) -> Result<(), ConnectorError> {
    normalized_pipeline(pipeline).map(|_| ())
}

impl MongoDbSourceConfig {
    pub(crate) fn normalize_pipeline(&mut self) -> Result<(), ConnectorError> {
        self.pipeline = normalized_pipeline(&self.pipeline)?;
        Ok(())
    }
}

fn validate_sink_properties(config: &ConnectorConfig) -> Result<(), ConnectorError> {
    if let Some(key) = REMOVED_SINK_CONFIG_KEYS
        .iter()
        .find(|key| config.get(key).is_some())
    {
        let replacement = match *key {
            "batch.size" => "fixed memory and MongoDB wire limits govern batching",
            "write_concern.timeout_ms" => {
                "sink.write.timeout.ms governs the complete write deadline"
            }
            _ => unreachable!("removed sink key must have a migration message"),
        };
        return Err(ConnectorError::ConfigurationError(format!(
            "MongoDB sink property '{key}' is not supported; {replacement}"
        )));
    }
    config.reject_unknown_properties(SINK_CONFIG_KEYS, "MongoDB sink")?;

    Ok(())
}

fn replay_source_namespace(
    config: &ConnectorConfig,
    write_mode: &WriteMode,
) -> Result<Option<String>, ConnectorError> {
    let Some(namespace) = config.get("replay.source.namespace") else {
        return Ok(None);
    };
    if !matches!(write_mode, WriteMode::CdcReplay) {
        return Err(ConnectorError::ConfigurationError(
            "MongoDB sink property 'replay.source.namespace' is only valid for \
             write.mode=cdc_replay"
                .into(),
        ));
    }
    match namespace.split_once('.') {
        Some((database, collection)) if !database.is_empty() && !collection.is_empty() => {
            Ok(Some(namespace.to_string()))
        }
        _ => Err(ConnectorError::ConfigurationError(format!(
            "replay.source.namespace '{namespace}' must be '<database>.<collection>'"
        ))),
    }
}

/// Configuration for the `MongoDB` sink connector.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoDbSinkConfig {
    /// `MongoDB` connection URI.
    pub connection_uri: String,

    /// Target database name.
    pub database: String,

    /// Target collection name.
    pub collection: String,

    /// Whether the target is a standard or time series collection.
    #[serde(default)]
    pub collection_kind: CollectionKind,

    /// Explicit permission to create a missing standard collection during preparation.
    #[serde(default)]
    pub auto_create: bool,

    /// Write operation mode.
    #[serde(default)]
    pub write_mode: WriteMode,

    /// Maximum time between flushes in milliseconds.
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,

    /// `database.collection` whose history records `cdc_replay` applies to this target.
    /// Defaults to the target namespace itself.
    #[serde(default)]
    pub replay_source_namespace: Option<String>,

    /// Present when the pipeline delivers exactly-once.
    #[serde(default)]
    pub exactly_once: Option<ExactlyOnceConfig>,
}

fn default_flush_interval_ms() -> u64 {
    250
}

impl Default for MongoDbSinkConfig {
    fn default() -> Self {
        Self {
            connection_uri: "mongodb://localhost:27017".to_string(),
            database: String::new(),
            collection: String::new(),
            collection_kind: CollectionKind::default(),
            auto_create: false,
            write_mode: WriteMode::default(),
            flush_interval_ms: default_flush_interval_ms(),
            replay_source_namespace: None,
            exactly_once: None,
        }
    }
}

impl MongoDbSinkConfig {
    /// Creates a new sink config with required fields.
    #[must_use]
    pub fn new(connection_uri: &str, database: &str, collection: &str) -> Self {
        Self {
            connection_uri: connection_uri.to_string(),
            database: database.to_string(),
            collection: collection.to_string(),
            ..Self::default()
        }
    }

    /// Returns the flush interval as a `Duration`.
    #[must_use]
    pub fn flush_interval(&self) -> Duration {
        Duration::from_millis(self.flush_interval_ms)
    }

    /// Validates the configuration.
    ///
    /// # Errors
    ///
    /// Returns `ConnectorError::ConfigurationError` for invalid settings.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        crate::config::require_non_empty(&self.connection_uri, "connection_uri")?;
        crate::config::require_non_empty(&self.database, "database")?;
        crate::config::require_non_empty(&self.collection, "collection")?;
        if self.collection == "*" {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB sink collection must name one fixed destination".into(),
            ));
        }

        if self.flush_interval_ms == 0 {
            return Err(ConnectorError::ConfigurationError(
                "flush_interval_ms must be > 0".to_string(),
            ));
        }
        if let WriteMode::Upsert { key_fields } = &self.write_mode {
            let mut unique = std::collections::HashSet::with_capacity(key_fields.len());
            for key in key_fields {
                if key.trim().is_empty() {
                    return Err(ConnectorError::ConfigurationError(
                        "write.mode.key_fields must not contain empty fields".to_string(),
                    ));
                }
                if matches!(key.as_str(), "_op" | "__weight") {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "write.mode.key_fields cannot use engine metadata field '{key}'"
                    )));
                }
                if key.starts_with('$') || key.contains('.') {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "write.mode.key_fields entry '{key}' must be a top-level MongoDB field and cannot start with '$' or contain '.'"
                    )));
                }
                if !unique.insert(key.as_str()) {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "write.mode.key_fields contains duplicate field '{key}'"
                    )));
                }
            }
            if unique.is_empty() {
                return Err(ConnectorError::ConfigurationError(
                    "write.mode.key_fields must contain at least one field".to_string(),
                ));
            }
        }

        // Time series collections only support Insert mode.
        if let CollectionKind::TimeSeries(time_series) = &self.collection_kind {
            time_series.validate()?;
            super::write_model::validate_timeseries_write_mode(&self.write_mode)?;
        }

        let Some(exactly_once) = &self.exactly_once else {
            return Ok(());
        };
        if matches!(self.collection_kind, CollectionKind::TimeSeries(_)) {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB does not write time series collections in a transaction, which \
                 exactly-once delivery needs; write to an ordinary collection or run the pipeline \
                 at-least-once"
                    .into(),
            ));
        }
        exactly_once.validate(&self.collection)
    }

    /// Parses configuration from a generic [`ConnectorConfig`].
    ///
    /// # Errors
    ///
    /// Returns `ConnectorError` if required keys are missing or invalid.
    pub fn from_config(config: &ConnectorConfig) -> Result<Self, ConnectorError> {
        validate_sink_properties(config)?;

        let mut cfg = Self {
            connection_uri: config.require("connection.uri")?.to_string(),
            database: config.require("database")?.to_string(),
            collection: config.require("collection")?.to_string(),
            ..Self::default()
        };

        cfg.exactly_once = ExactlyOnceConfig::from_config(config)?;
        cfg.auto_create = config.get_parsed::<bool>("auto.create")?.unwrap_or(false);
        if let Some(interval) = config.get_parsed::<u64>("flush.interval.ms")? {
            cfg.flush_interval_ms = interval;
        }
        if let Some(mode) = config.get("write.mode") {
            cfg.write_mode = match mode {
                "insert" => WriteMode::Insert,
                "cdc_replay" | "cdc-replay" => WriteMode::CdcReplay,
                "upsert" => {
                    let keys = config
                        .require("write.mode.key_fields")?
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .collect();
                    WriteMode::Upsert { key_fields: keys }
                }
                other => {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "unknown write.mode: {other}"
                    )));
                }
            };
        }

        cfg.replay_source_namespace = replay_source_namespace(config, &cfg.write_mode)?;
        if config.get("write.mode.key_fields").is_some()
            && !matches!(&cfg.write_mode, WriteMode::Upsert { .. })
        {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB sink property 'write.mode.key_fields' is only valid for write.mode=upsert"
                    .to_string(),
            ));
        }
        if let Some(time_field) = config.get("timeseries.time_field") {
            if time_field.trim().is_empty() {
                return Err(ConnectorError::ConfigurationError(
                    "timeseries.time_field must not be empty".to_string(),
                ));
            }
            let meta_field = config
                .get("timeseries.meta_field")
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(String::from);
            let granularity = if let Some(gran_str) = config.get("timeseries.granularity") {
                match gran_str.to_lowercase().as_str() {
                    "seconds" => TimeSeriesGranularity::Seconds,
                    "minutes" => TimeSeriesGranularity::Minutes,
                    "hours" => TimeSeriesGranularity::Hours,
                    "custom" => {
                        let span =
                            config.require_parsed::<u32>("timeseries.bucket_max_span_seconds")?;
                        let rounding =
                            config.require_parsed::<u32>("timeseries.bucket_rounding_seconds")?;
                        TimeSeriesGranularity::custom(span, rounding)?
                    }
                    other => {
                        return Err(ConnectorError::ConfigurationError(format!(
                            "unknown timeseries granularity: {other}"
                        )));
                    }
                }
            } else {
                TimeSeriesGranularity::Seconds
            };

            let expire_after_seconds =
                config.get_parsed::<u64>("timeseries.expire_after_seconds")?;

            cfg.collection_kind = CollectionKind::TimeSeries(TimeSeriesConfig {
                time_field: time_field.to_string(),
                meta_field,
                granularity,
                expire_after_seconds,
            });
        } else if let Some(key) = [
            "timeseries.meta_field",
            "timeseries.granularity",
            "timeseries.bucket_max_span_seconds",
            "timeseries.bucket_rounding_seconds",
            "timeseries.expire_after_seconds",
        ]
        .into_iter()
        .find(|key| config.get(key).is_some())
        {
            return Err(ConnectorError::ConfigurationError(format!(
                "MongoDB sink property '{key}' requires 'timeseries.time_field'"
            )));
        }

        if !matches!(
            &cfg.collection_kind,
            CollectionKind::TimeSeries(TimeSeriesConfig {
                granularity: TimeSeriesGranularity::Custom { .. },
                ..
            })
        ) {
            if let Some(key) = [
                "timeseries.bucket_max_span_seconds",
                "timeseries.bucket_rounding_seconds",
            ]
            .into_iter()
            .find(|key| config.get(key).is_some())
            {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB sink property '{key}' is only valid for timeseries.granularity=custom"
                )));
            }
        }

        cfg.validate()?;
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests;
