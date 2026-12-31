//! `MongoDB` sink connector implementation.
//!
//! Implements [`SinkConnector`] for writing Arrow `RecordBatch` data to
//! `MongoDB` collections. Supports insert, upsert, and CDC replay
//! write modes, with optional time series collection support.
//!
//! Writes are bounded by fixed retained-memory and bulk limits and flushed when
//! a bound is reached, `flush_interval` elapses, or shutdown begins.
//! Keyed and CDC flushes use one ordered `MongoDB` 8+ bulk operation, preserving
//! input order without a network round trip per row.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use async_trait::async_trait;
use tracing::{debug, info};

use crate::changelog::collapse_changelog;
use crate::config::{ConnectorConfig, ConnectorState};
use crate::connector::{
    ConnectorTaskOwner, ConnectorTaskTracker, CoordinatedCommitter, SinkConnector, SinkConsistency,
    SinkContract, SinkInputMode, SinkTopology, WriteResult,
};
use crate::error::ConnectorError;
use laminar_core::changelog::WEIGHT_COLUMN;

use super::config::MongoDbSinkConfig;
use super::metrics::MongoDbSinkMetrics;
use super::timeseries::CollectionKind;
use super::write_model::WriteMode;

// One budget covers retained Arrow, materialized BSON/write models, conversion scratch, and the
// driver's command serialization. The multiplier reserves space for the materialized document,
// the encoded command, and conversion/driver scratch instead of pretending those allocations are
// independent. These are implementation limits, not user tuning knobs.
const MAX_BUFFERED_RETAINED_BYTES: usize = 16 * 1024 * 1024;
const MAX_SINK_WORKING_SET_BYTES: usize = 64 * 1024 * 1024;
const MAX_STANDARD_DOCUMENT_BYTES: usize = 16 * 1024 * 1024;
const MAX_TIMESERIES_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;
const MAX_DOCUMENTS_PER_FLUSH: usize = 1_000;
const MATERIALIZED_BYTE_CHARGE: usize = 3;
const WRITE_MODEL_OVERHEAD_BYTES: usize = 256;
const CDC_ROW_OVERHEAD_BYTES: usize = 512;
const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_WRITE_TIMEOUT: Duration = Duration::from_millis(100);
const MAX_DRIVER_TIMEOUT_HEADROOM: Duration = Duration::from_secs(1);
const NAMESPACE_NOT_FOUND_CODE: i32 = 26;
const NAMESPACE_EXISTS_CODE: i32 = 48;

mod bulk;
mod cdc;
mod commit_marker;
pub(super) mod conversion;
mod exact_commit;
mod exactly_once;
mod failure;
mod lifecycle;
mod schema_resolution;
mod staged_epoch;
mod validation;

#[cfg(test)]
use bulk::{await_mongo_sink_operation, MongoOperationOutcome};
use bulk::{cdc_bulk_models, CdcWrite, RowWrite};
use conversion::{
    account_bson_document, accumulate_write_result, bson_type, bson_value_count, cdc_row_value,
    checked_converted_total, clamp_client_timeout, encoded_document_size, ensure_working_set,
    json_to_bson, json_to_bson_document, mongo_partial_batch_error, requires_preflush,
    retained_batch_bytes, row_to_document, upsert_filter, validate_cdc_document_key,
    validate_cdc_replacement_key,
};
#[cfg(test)]
use conversion::{arrow_value_to_bson, timestamp_millis, working_set_charge};
use exactly_once::ExactlyOnce;
#[cfg(test)]
use failure::{
    classify_mongo_bulk_facts, mongo_bulk_failure_facts, MongoBulkDisposition,
    MongoBulkFailureFacts, MongoBulkFailureShape,
};
use failure::{classify_mongo_bulk_failure, MongoBulkFailure};
pub(super) use validation::harden_mongodb_tls;
#[cfg(test)]
use validation::is_namespace_exists_code;
use validation::{is_namespace_exists, is_namespace_not_found, validate_existing_timeseries_spec};

/// Writes Arrow record batches to a `MongoDB` collection.
///
/// Supports standard and time series collections in insert, upsert, and CDC replay modes.
pub struct MongoDbSink {
    config: MongoDbSinkConfig,
    schema: SchemaRef,
    binding: Option<crate::schema::resolution::SchemaBinding>,
    state: ConnectorState,
    buffer: Vec<RecordBatch>,
    buffered_rows: usize,
    buffered_retained_bytes: usize,
    write_timeout: Duration,
    metrics: MongoDbSinkMetrics,

    /// Admission authority and terminal observer for bulk operations owned by this generation.
    task_owner: ConnectorTaskOwner,
    task_tracker: ConnectorTaskTracker,

    client: Option<mongodb::Client>,
    collection: Option<mongodb::Collection<mongodb::bson::Document>>,
    /// Writers on other cluster nodes upsert other keys of the collection at the same time.
    shared_by_key: bool,
    /// Present when writes wait for their checkpoint to commit.
    exactly_once: Option<ExactlyOnce>,
}

impl MongoDbSink {
    /// Creates a new `MongoDB` sink connector.
    #[must_use]
    pub fn new(
        schema: SchemaRef,
        config: MongoDbSinkConfig,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let (task_owner, task_tracker) = ConnectorTaskOwner::new();
        let metrics = MongoDbSinkMetrics::new(registry);
        let exactly_once = ExactlyOnce::new(&config);
        Self {
            config,
            schema,
            binding: None,
            state: ConnectorState::Created,
            buffer: Vec::with_capacity(4),
            buffered_rows: 0,
            buffered_retained_bytes: 0,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            metrics,
            task_owner,
            task_tracker,
            client: None,
            collection: None,
            shared_by_key: false,
            exactly_once,
        }
    }

    /// Creates a new sink from a generic [`ConnectorConfig`].
    ///
    /// # Errors
    ///
    /// Returns `ConnectorError` if the configuration is invalid.
    pub fn from_config(
        schema: SchemaRef,
        config: &ConnectorConfig,
    ) -> Result<Self, ConnectorError> {
        let mongo_config = MongoDbSinkConfig::from_config(config)?;
        Self::validate_schema(&schema, &mongo_config)?;
        let mut sink = Self::new(schema, mongo_config, None);
        sink.write_timeout = Self::configured_write_timeout(config)?;
        Ok(sink)
    }

    pub(crate) fn from_connector_config(
        config: &ConnectorConfig,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, ConnectorError> {
        let (sink_config, schema, write_timeout) = Self::decode_connector_config(config)?;
        let mut sink = Self::new(schema, sink_config, registry);
        sink.write_timeout = write_timeout;
        Ok(sink)
    }

    fn decode_connector_config(
        config: &ConnectorConfig,
    ) -> Result<(MongoDbSinkConfig, SchemaRef, Duration), ConnectorError> {
        let sink_config = MongoDbSinkConfig::from_config(config)?;
        if config.get("_arrow_schema").is_none() {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB sink requires the engine-injected '_arrow_schema'".into(),
            ));
        }
        let schema = config.arrow_schema().ok_or_else(|| {
            ConnectorError::ConfigurationError(
                "invalid MongoDB sink '_arrow_schema' encoding".into(),
            )
        })?;
        Self::validate_schema(&schema, &sink_config)?;
        let write_timeout = Self::configured_write_timeout(config)?;
        Ok((sink_config, schema, write_timeout))
    }

    /// The configuration and input schema in `config`, or this sink's own if `config` is empty.
    fn config_for(
        &self,
        config: &ConnectorConfig,
    ) -> Result<(MongoDbSinkConfig, SchemaRef), ConnectorError> {
        if config.properties().is_empty() {
            return Ok((self.config.clone(), Arc::clone(&self.schema)));
        }
        let (sink_config, schema, _) = Self::decode_connector_config(config)?;
        Ok((sink_config, schema))
    }

    fn configured_write_timeout(config: &ConnectorConfig) -> Result<Duration, ConnectorError> {
        let timeout = config
            .get_parsed::<u64>("sink.write.timeout.ms")?
            .map_or(DEFAULT_WRITE_TIMEOUT, Duration::from_millis);
        if timeout < MIN_WRITE_TIMEOUT {
            return Err(ConnectorError::ConfigurationError(format!(
                "MongoDB sink.write.timeout.ms must be at least {}",
                MIN_WRITE_TIMEOUT.as_millis()
            )));
        }
        Ok(timeout)
    }

    fn driver_timeout(&self) -> Duration {
        let headroom = (self.write_timeout / 5).min(MAX_DRIVER_TIMEOUT_HEADROOM);
        self.write_timeout.checked_sub(headroom).unwrap()
    }

    /// A cluster needs the rows of each document to come from one node. MongoDB stores a timestamp
    /// in milliseconds, so two key values that differ below a millisecond would share one document
    /// while the engine places them on different nodes.
    fn require_exact_upsert_keys(
        schema: &SchemaRef,
        key_fields: &[String],
    ) -> Result<(), ConnectorError> {
        for key in key_fields {
            let Ok(field) = schema.field_with_name(key) else {
                continue;
            };
            if matches!(
                field.data_type(),
                DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
            ) {
                return Err(ConnectorError::SchemaMismatch(format!(
                    "MongoDB upsert key field '{key}' is a {:?}, which MongoDB stores in \
                     milliseconds: rows that differ below a millisecond would share a document \
                     that several cluster nodes write; cast the key to milliseconds",
                    field.data_type()
                )));
            }
        }
        Ok(())
    }

    fn validate_upsert_keys(
        schema: &SchemaRef,
        key_fields: &[String],
    ) -> Result<(), ConnectorError> {
        for key in key_fields {
            let field = schema.field_with_name(key).map_err(|_| {
                ConnectorError::ConfigurationError(format!(
                    "upsert key field '{key}' is not present in MongoDB sink schema"
                ))
            })?;
            // An equality filter on a list also matches the items of other lists.
            if field.data_type().is_nested() {
                return Err(ConnectorError::ConfigurationError(format!(
                    "upsert key field '{key}' must not be a nested value"
                )));
            }
            if field.is_nullable() {
                return Err(ConnectorError::ConfigurationError(format!(
                    "upsert key field '{key}' must be non-nullable"
                )));
            }
        }
        Ok(())
    }

    fn validate_schema(
        schema: &SchemaRef,
        config: &MongoDbSinkConfig,
    ) -> Result<(), ConnectorError> {
        if schema.fields().is_empty() {
            return Err(ConnectorError::ConfigurationError(
                "MongoDB sink schema must contain at least one field".into(),
            ));
        }

        let mut names = std::collections::HashSet::with_capacity(schema.fields().len());
        for field in schema.fields() {
            if !names.insert(field.name()) {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB sink schema contains duplicate field '{}'",
                    field.name()
                )));
            }
            let Some(bson_type) = bson_type(field.data_type()) else {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB sink field '{}' has unsupported Arrow type {:?}; cast it in the \
                     query (a DECIMAL may have at most 34 digits)",
                    field.name(),
                    field.data_type()
                )));
            };
            if bson_type == "array" && field.name() == "_id" {
                return Err(ConnectorError::ConfigurationError(
                    "MongoDB sink field '_id' must not be a list".into(),
                ));
            }
        }

        match &config.write_mode {
            WriteMode::Upsert { key_fields } => {
                Self::validate_upsert_keys(schema, key_fields)?;
                if config.exactly_once.is_some() {
                    exactly_once::require_id_as_whole_key(schema, key_fields)?;
                }
            }
            WriteMode::CdcReplay => {
                for field in conversion::CDC_REPLAY_FIELDS {
                    match schema.field_with_name(field) {
                        Ok(schema_field) if schema_field.data_type() == &DataType::Utf8 => {}
                        Ok(schema_field) => {
                            return Err(ConnectorError::ConfigurationError(format!(
                                "MongoDB CDC replay field '{field}' must be Utf8 (a SQL string \
                                 cast produces Utf8View), got {:?}",
                                schema_field.data_type()
                            )));
                        }
                        Err(_) => {
                            return Err(ConnectorError::ConfigurationError(format!(
                                "MongoDB CDC replay input must be MongoDB history records \
                                 (output.mode=history); missing '{field}'"
                            )));
                        }
                    }
                }
                for field in ["operation", "database"] {
                    if schema
                        .field_with_name(field)
                        .is_ok_and(arrow_schema::Field::is_nullable)
                    {
                        return Err(ConnectorError::ConfigurationError(format!(
                            "MongoDB CDC replay field '{field}' must be non-nullable"
                        )));
                    }
                }
                // History records are immutable facts. A weighted changelog would carry
                // retractions that replay cannot apply faithfully.
                if let Some(field) = schema.fields().iter().find(|field| {
                    field.name().eq_ignore_ascii_case(WEIGHT_COLUMN)
                        || field.name().eq_ignore_ascii_case("_op")
                }) {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "MongoDB CDC replay consumes append-only history records; input column \
                         '{}' marks a changelog it cannot apply",
                        field.name()
                    )));
                }
            }
            WriteMode::Insert => {}
        }

        if let CollectionKind::TimeSeries(time_series) = &config.collection_kind {
            let time_field = schema
                .field_with_name(&time_series.time_field)
                .map_err(|_| {
                    ConnectorError::ConfigurationError(format!(
                        "time series field '{}' is not present in MongoDB sink schema",
                        time_series.time_field
                    ))
                })?;
            if !matches!(time_field.data_type(), DataType::Timestamp(..)) {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB time series field '{}' must be an Arrow Timestamp",
                    time_series.time_field
                )));
            }
            if time_field.is_nullable() {
                return Err(ConnectorError::ConfigurationError(format!(
                    "MongoDB time series field '{}' must be non-nullable",
                    time_series.time_field
                )));
            }
            if let Some(meta_field) = &time_series.meta_field {
                if schema.field_with_name(meta_field).is_err() {
                    return Err(ConnectorError::ConfigurationError(format!(
                        "time series metadata field '{meta_field}' is not present in MongoDB sink schema"
                    )));
                }
            }
        }

        Ok(())
    }

    /// Install the options and the schema of `config`, or keep those that the sink was built with
    /// when `config` has none.
    fn configure(&mut self, config: &ConnectorConfig) -> Result<(), ConnectorError> {
        if config.properties().is_empty() {
            self.config.validate()?;
            return Self::validate_schema(&self.schema, &self.config);
        }
        let (sink_config, schema, write_timeout) = Self::decode_connector_config(config)?;
        self.exactly_once = ExactlyOnce::new(&sink_config);
        self.config = sink_config;
        self.schema = schema;
        self.write_timeout = write_timeout;
        Ok(())
    }

    /// Returns a reference to the sink configuration.
    #[must_use]
    pub fn config(&self) -> &MongoDbSinkConfig {
        &self.config
    }

    /// Returns the number of buffered rows.
    #[must_use]
    pub fn buffered_rows(&self) -> usize {
        self.buffered_rows
    }

    fn retain_batch(&mut self, batch: RecordBatch, retained_bytes: usize) {
        self.buffered_rows = self.buffered_rows.saturating_add(batch.num_rows());
        self.buffered_retained_bytes = self.buffered_retained_bytes.saturating_add(retained_bytes);
        self.buffer.push(batch);
    }

    fn take_buffer(&mut self) -> (Vec<RecordBatch>, usize) {
        let retained_bytes = self.buffered_retained_bytes;
        self.buffered_rows = 0;
        self.buffered_retained_bytes = 0;
        (std::mem::take(&mut self.buffer), retained_bytes)
    }

    /// Converts CDC rows one at a time and drops each JSON staging value before advancing.
    fn batches_to_cdc_writes(
        batches: &[RecordBatch],
        retained_bytes: usize,
        working_set_limit: usize,
        expected_namespace: &str,
    ) -> Result<(Vec<CdcWrite>, u64), ConnectorError> {
        let row_count = batches.iter().map(RecordBatch::num_rows).sum();
        let mut writes = Vec::with_capacity(row_count);
        let mut encoded_bytes = 0;

        for batch in batches {
            for row_idx in 0..batch.num_rows() {
                let (value, staging_bytes) = cdc_row_value(batch, row_idx)?;
                ensure_working_set(
                    retained_bytes,
                    encoded_bytes,
                    writes.len().saturating_add(1),
                    staging_bytes,
                    working_set_limit,
                    "MongoDB CDC flush",
                )?;
                let (mut row_writes, row_bytes) = Self::prepare_cdc_writes(
                    std::slice::from_ref(&value),
                    usize::MAX,
                    expected_namespace,
                )?;
                let row_bytes = usize::try_from(row_bytes).map_err(|_| {
                    ConnectorError::ConfigurationError(
                        "MongoDB CDC encoded byte count exceeds this platform".into(),
                    )
                })?;
                encoded_bytes = checked_converted_total(
                    encoded_bytes,
                    row_bytes,
                    usize::MAX,
                    "MongoDB CDC flush",
                )?;
                let write = row_writes.pop().ok_or_else(|| {
                    ConnectorError::Internal("MongoDB CDC row produced no write disposition".into())
                })?;
                ensure_working_set(
                    retained_bytes,
                    encoded_bytes,
                    writes.len().saturating_add(1),
                    staging_bytes,
                    working_set_limit,
                    "MongoDB CDC flush",
                )?;
                writes.push(write);
            }
        }

        Ok((writes, encoded_bytes))
    }

    /// Arrow batches → BSON documents directly (no `serde_json::Value` hop), for the
    /// insert/upsert paths. Starts at `first_row` and stops before the row that would overfill
    /// the working set, or fails if that is the first one. Returns `(writes, byte_estimate)`.
    fn batches_to_row_writes(
        batches: &[RecordBatch],
        key_fields: &[String],
        first_row: usize,
        retained_bytes: usize,
        working_set_limit: usize,
        document_limit: usize,
    ) -> Result<(Vec<RowWrite>, u64), ConnectorError> {
        let mut writes = Vec::new();
        let mut encoded_bytes: u64 = 0;
        let mut value_bytes = 0_usize;
        let rows = batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(move |row| (batch, row)));
        for (batch, row) in rows.skip(first_row) {
            let columns = batch.columns();
            let values: usize = columns.iter().map(|col| bson_value_count(col, row)).sum();
            value_bytes += values * std::mem::size_of::<mongodb::bson::Bson>();
            let fits = |encoded_bytes| {
                let checked = ensure_working_set(
                    retained_bytes,
                    encoded_bytes,
                    writes.len() + 1,
                    value_bytes,
                    working_set_limit,
                    "MongoDB sink flush",
                );
                match checked {
                    Err(error) if writes.is_empty() => Err(error),
                    checked => Ok(checked.is_ok()),
                }
            };
            if !fits(encoded_bytes)? {
                break;
            }
            let document = row_to_document(batch.schema_ref().fields(), columns, row)?;
            let filter = upsert_filter(&document, key_fields)?;
            let document_bytes =
                encoded_document_size(&document, document_limit, "MongoDB sink document")?;
            let mut with_row = checked_converted_total(
                encoded_bytes,
                document_bytes,
                usize::MAX,
                "MongoDB sink flush",
            )?;
            if !filter.is_empty() {
                account_bson_document(&mut with_row, &filter, usize::MAX, "MongoDB upsert filter")?;
            }
            if !fits(with_row)? {
                break;
            }
            encoded_bytes = with_row;
            writes.push(RowWrite { filter, document });
        }
        Ok((writes, encoded_bytes))
    }

    /// Writes the pending insert or upsert rows, in several bulk writes if their documents do
    /// not fit the working set at once.
    async fn write_pending_rows(
        &mut self,
        pending: &mut Vec<RecordBatch>,
    ) -> Result<WriteResult, ConnectorError> {
        let from_changelog = Self::collapse_changelog_buffer_for_upsert(&self.config, pending)?;
        let key_fields = match &self.config.write_mode {
            WriteMode::Upsert { key_fields } => key_fields.clone(),
            WriteMode::Insert | WriteMode::CdcReplay => Vec::new(),
        };
        let document_limit = match &self.config.collection_kind {
            CollectionKind::TimeSeries(_) => MAX_TIMESERIES_DOCUMENT_BYTES,
            CollectionKind::Standard => MAX_STANDARD_DOCUMENT_BYTES,
        };
        let retained_bytes = pending.iter().fold(0_usize, |total, batch| {
            total.saturating_add(retained_batch_bytes(batch))
        });
        let rows: usize = pending.iter().map(RecordBatch::num_rows).sum();
        let mut written = WriteResult::new(0, 0);
        while written.records_written < rows {
            let (writes, bytes) = Self::batches_to_row_writes(
                pending,
                &key_fields,
                written.records_written,
                retained_bytes,
                MAX_SINK_WORKING_SET_BYTES,
                document_limit,
            )
            .map_err(|error| self.partial_batch_error(&written, error))?;
            let flushed = WriteResult::new(writes.len(), bytes);
            self.execute_row_writes(writes, from_changelog)
                .await
                .map_err(|error| self.partial_batch_error(&written, error))?;
            accumulate_write_result(&mut written, &flushed);
        }
        Ok(written)
    }

    /// `error` after `written` records, which a failed epoch of an exactly-once sink discards.
    fn partial_batch_error(&self, written: &WriteResult, error: ConnectorError) -> ConnectorError {
        if self.exactly_once.is_some() {
            return error;
        }
        mongo_partial_batch_error(written, error)
    }

    /// Fails if the target's identity or validator changed since the sink opened.
    async fn require_unchanged_target(&mut self) -> Result<(), ConnectorError> {
        if let Some(expected) = &self.binding {
            let client = self.client.as_ref().ok_or_else(|| {
                ConnectorError::ConnectionFailed("MongoDB activated client is absent".into())
            })?;
            let current = tokio::time::timeout(
                self.write_timeout,
                schema_resolution::inspect(
                    &client.database(&self.config.database),
                    &ConnectorConfig::new("mongodb"),
                    &self.config,
                    self.schema.clone(),
                ),
            )
            .await
            .map_err(|_| {
                ConnectorError::Timeout(
                    u64::try_from(self.write_timeout.as_millis()).unwrap_or(u64::MAX),
                )
            })??;
            if expected.value.is_some() && expected.value != current.value {
                return Err(ConnectorError::SchemaMismatch("MongoDB collection identity or validator drifted before flush; restart with a migrated contract".into()));
            }
            self.binding = Some(current);
        }
        Ok(())
    }

    /// Internal flush that returns a [`WriteResult`] with actual counts.
    ///
    /// Both `write_batch` (on auto-flush) and `flush` delegate here.
    async fn flush_inner(&mut self) -> Result<WriteResult, ConnectorError> {
        if self.buffer.is_empty() {
            return Ok(WriteResult::new(0, 0));
        }
        // An exactly-once sink checks once per checkpoint instead, before it commits.
        if self.exactly_once.is_none() {
            self.require_unchanged_target().await?;
        }
        // Drain before any await. A timeout makes the bulk-write outcome unknown, retires this
        // connector generation, and replays from the last durable engine checkpoint.
        let (mut pending, retained_bytes) = self.take_buffer();
        let written = if matches!(self.config.write_mode, WriteMode::CdcReplay) {
            let target = format!("{}.{}", self.config.database, self.config.collection);
            let source = self
                .config
                .replay_source_namespace
                .as_deref()
                .unwrap_or(&target);
            match Self::batches_to_cdc_writes(
                &pending,
                retained_bytes,
                MAX_SINK_WORKING_SET_BYTES,
                source,
            ) {
                Ok((writes, bytes)) => {
                    let count = writes.len();
                    pending.clear();
                    self.execute_cdc_writes(writes)
                        .await
                        .map(|()| WriteResult::new(count, bytes))
                }
                Err(error) => Err(error),
            }
        } else {
            self.write_pending_rows(&mut pending).await
        };

        pending.clear();
        self.buffer = pending;

        let written = written?;
        // The committer records what an exactly-once sink publishes.
        if self.exactly_once.is_none() {
            self.metrics
                .record_flush(written.records_written as u64, written.bytes_written);
        }
        Ok(written)
    }

    /// Collapse a Z-set changelog buffer (an incremental MV: rows carry `__weight`) into a single
    /// key-unique `{U,D}` batch before upsert, so retract+insert nets per key and a removed group
    /// becomes a delete. No-op unless the write mode is upsert and the buffer is a Z-set changelog.
    /// `Ok(true)` if the buffer was a Z-set changelog and got collapsed; `Ok(false)` for a plain
    /// (non-changelog) upsert, so the caller doesn't interpret `_op` on rows we didn't produce.
    fn collapse_changelog_buffer_for_upsert(
        config: &MongoDbSinkConfig,
        buffer: &mut Vec<RecordBatch>,
    ) -> Result<bool, ConnectorError> {
        let key_fields = match &config.write_mode {
            WriteMode::Upsert { key_fields } => key_fields.clone(),
            _ => return Ok(false),
        };
        // Gate on buffer[0] — it supplies the concat schema (concat requires all batches match it);
        // `any` could pass on a later batch's weight while buffer[0] lacks it, failing the concat.
        let Some(first) = buffer.first() else {
            return Ok(false);
        };
        if first.schema().index_of(WEIGHT_COLUMN).is_err() {
            return Ok(false);
        }
        let schema = first.schema();
        let combined = arrow_select::concat::concat_batches(&schema, buffer.iter())
            .map_err(|e| ConnectorError::Internal(format!("concat changelog: {e}")))?;
        *buffer = vec![collapse_changelog(&combined, &key_fields)?];
        Ok(true)
    }

    async fn write_batch_with_retained_limit(
        &mut self,
        batch: &RecordBatch,
        retained_limit: usize,
    ) -> Result<WriteResult, ConnectorError> {
        if self.state != ConnectorState::Running {
            return Err(ConnectorError::InvalidState {
                expected: ConnectorState::Running.to_string(),
                actual: self.state.to_string(),
            });
        }
        if batch.schema().as_ref() != self.schema.as_ref() {
            return Err(ConnectorError::SchemaMismatch(format!(
                "MongoDB sink expected {:?}, got {:?}",
                self.schema,
                batch.schema()
            )));
        }

        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(WriteResult::new(0, 0));
        }

        let retained_bytes = retained_batch_bytes(batch);
        // Reject a single oversized input before flushing or otherwise mutating existing state.
        let _ = requires_preflush(0, retained_bytes, retained_limit)?;

        let mut offset = 0;
        let mut result = WriteResult::new(0, 0);
        while offset < rows {
            let available_rows = MAX_DOCUMENTS_PER_FLUSH - self.buffered_rows;
            let chunk_rows = available_rows.min(rows - offset);
            let chunk = batch.slice(offset, chunk_rows);
            let chunk_retained_bytes = retained_batch_bytes(&chunk);

            if requires_preflush(
                self.buffered_retained_bytes,
                chunk_retained_bytes,
                retained_limit,
            )? {
                let flushed = self
                    .flush_inner()
                    .await
                    .map_err(|error| self.partial_batch_error(&result, error))?;
                accumulate_write_result(&mut result, &flushed);
            }

            self.retain_batch(chunk, chunk_retained_bytes);
            offset += chunk_rows;
            if self.buffered_rows == MAX_DOCUMENTS_PER_FLUSH {
                let flushed = self
                    .flush_inner()
                    .await
                    .map_err(|error| self.partial_batch_error(&result, error))?;
                accumulate_write_result(&mut result, &flushed);
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests;
