//! File source connector implementing [`SourceConnector`].
//!
//! Watches a local directory or lists an object-store directory for new files, decodes them
//! using the configured format (CSV, JSON, text, Parquet), and produces `RecordBatch`es.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use tracing::{debug, info};

use crate::checkpoint::SourceCheckpoint;
use crate::config::ConnectorConfig;
use crate::connector::split_ownership::{OwnershipChange, SplitAssignment, SPLIT_ROUTE};
use crate::connector::{
    ConnectorTaskGuard, ConnectorTaskOwner, ConnectorTaskTracker, SourceBatch,
    SourceChannelPlacement, SourceConnector, SourceConsistency, SourceContract, SourceDrainRequest,
    SourceDrainSettlement, SourceInputMode, SourceLocality, SourcePosition, SourceStart,
    SourceTopology,
};
use crate::error::ConnectorError;
use crate::schema::traits::FormatDecoder;
use crate::schema::types::RawRecord;

use super::config::{FileFormat, FileSourceConfig};
#[cfg(feature = "fpml")]
use super::decoding::start_fpml_decoder;
use super::decoding::{append_metadata_column, build_decoder_and_schema};
use super::discovery::{DiscoveredFile, DiscoveryConfig, FileDiscoveryEngine};
use super::ingestion_position::{ingestion_checkpoint, restore_ingestion_position, FileProgress};
use super::manifest::FileIngestionManifest;
use super::remote::{ListingFilter, ObjectStoreReader};
use super::split::SplitObjects;

const DISCOVERY_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[async_trait]
pub(super) trait FileReader: Send + Sync {
    async fn read(
        &self,
        path: &str,
        task_guard: ConnectorTaskGuard,
    ) -> Result<Vec<u8>, ConnectorError>;
}

struct LocalFileReader;

#[async_trait]
impl FileReader for LocalFileReader {
    async fn read(
        &self,
        path: &str,
        task_guard: ConnectorTaskGuard,
    ) -> Result<Vec<u8>, ConnectorError> {
        read_file_bytes(path, task_guard).await
    }
}

#[derive(Debug, Clone)]
struct PendingFile {
    discovered: DiscoveredFile,
    resume: Option<FileProgress>,
}

impl PendingFile {
    /// The rest of a file a checkpoint recorded as read part way.
    fn resume(progress: FileProgress) -> Self {
        Self {
            discovered: DiscoveredFile {
                path: progress.path.clone(),
                size: progress.size,
                modified_ms: progress.modified_ms,
            },
            resume: Some(progress),
        }
    }
}

#[derive(Debug)]
struct DecodedFile {
    discovered: DiscoveredFile,
    content_sha256: String,
    records: RecordBatch,
    next_row: usize,
}

/// AutoLoader-style file source connector.
///
/// Watches a local directory or lists an object-store directory for new files, infers schema
/// for a local directory if needed, and produces `RecordBatch`es via `poll_batch()`.
pub struct FileSource {
    /// Parsed configuration.
    config: Option<FileSourceConfig>,
    /// Output Arrow schema (resolved in `start()`).
    schema: SchemaRef,
    schema_contract: Option<String>,
    /// Format decoder (created in `start()`); shared with the blocking decode task.
    decoder: Option<Arc<dyn FormatDecoder>>,
    /// Registry for decoder metrics.
    #[cfg_attr(not(feature = "fpml"), allow(dead_code))]
    registry: Option<prometheus::Registry>,
    /// File discovery engine (started in `start()` after cursor validation).
    discovery: Option<FileDiscoveryEngine>,
    /// File ingestion manifest (tracks processed files) without `splits`.
    manifest: FileIngestionManifest,
    /// With `splits`: the channels this node reads and what each has read.
    split: Option<SplitObjects>,
    /// Cluster ownership, installed before `start` for a source with `splits`.
    assignment: Option<SplitAssignment>,
    /// Discovered files staged in connector-owned memory. The front entry is
    /// retained across cancellation until it has been published or rejected.
    pending_files: VecDeque<PendingFile>,
    /// Decoded file being emitted in `max_records`-bounded slices.
    current_file: Option<DecodedFile>,
    /// File bytes provider. Local filesystem I/O in production; injectable in tests.
    reader: Arc<dyn FileReader>,
    /// Replaces the store a remote `path` names; tests install an in-memory one.
    remote_store: Option<Arc<dyn object_store::ObjectStore>>,
    /// Whether the connector has started.
    is_open: bool,
    /// A failed, timed-out, or cancelled shutdown permanently retires this instance.
    restart_forbidden: bool,
    /// Admission authority for background and blocking work owned by this generation.
    task_owner: ConnectorTaskOwner,
    /// Terminal observer handed to the runtime before this generation is dropped.
    task_tracker: ConnectorTaskTracker,
}

impl FileSource {
    /// Creates a new file source with a placeholder schema.
    #[must_use]
    pub fn new() -> Self {
        Self::with_registry(None)
    }

    /// Creates a new file source with an optional Prometheus registry.
    #[must_use]
    pub fn with_registry(registry: Option<&prometheus::Registry>) -> Self {
        let empty_schema = Arc::new(Schema::empty());
        let (task_owner, task_tracker) = ConnectorTaskOwner::new();
        Self {
            config: None,
            schema: empty_schema,
            schema_contract: None,
            decoder: None,
            registry: registry.cloned(),
            discovery: None,
            manifest: FileIngestionManifest::new(),
            split: None,
            assignment: None,
            pending_files: VecDeque::new(),
            current_file: None,
            reader: Arc::new(LocalFileReader),
            remote_store: None,
            is_open: false,
            restart_forbidden: false,
            task_owner,
            task_tracker,
        }
    }

    /// A source that reads a remote `path` from `store`.
    #[cfg(test)]
    pub(super) fn with_object_store(store: Arc<dyn object_store::ObjectStore>) -> Self {
        let mut source = Self::new();
        source.remote_store = Some(store);
        source
    }

    async fn close_until(&mut self, deadline: tokio::time::Instant) -> Result<(), ConnectorError> {
        let Some(discovery) = self.discovery.as_mut() else {
            if self.is_open {
                self.restart_forbidden = true;
                return Err(ConnectorError::InvalidState {
                    expected: "running discovery task".into(),
                    actual: "open source without discovery task".into(),
                });
            }
            return Ok(());
        };

        // This latch deliberately flips before the await: cancellation of the
        // close future must not make the partially closed instance reusable.
        let was_restart_forbidden = self.restart_forbidden;
        self.restart_forbidden = true;
        discovery.abort_and_join_until(deadline).await?;

        self.discovery = None;
        self.decoder = None;
        self.pending_files.clear();
        self.current_file = None;
        self.is_open = false;
        self.restart_forbidden = was_restart_forbidden;
        info!("file source closed");
        Ok(())
    }
}

impl Default for FileSource {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for FileSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSource")
            .field("is_open", &self.is_open)
            .field("restart_forbidden", &self.restart_forbidden)
            .field("schema_fields", &self.schema.fields().len())
            .field("manifest_count", &self.manifest.processed_count())
            .field("pending_files", &self.pending_files.len())
            .field("has_current_file", &self.current_file.is_some())
            .finish()
    }
}

#[async_trait]
impl SourceConnector for FileSource {
    fn terminal_task_tracker(&self) -> Option<ConnectorTaskTracker> {
        Some(self.task_tracker.clone())
    }

    async fn resolve_schema(
        &mut self,
        config: &ConnectorConfig,
        explicit: Option<SchemaRef>,
    ) -> Result<crate::schema::resolution::SchemaBinding, ConnectorError> {
        super::schema_resolution::resolve(config, explicit).await
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        if self.is_open || self.discovery.is_some() || self.restart_forbidden {
            return Err(ConnectorError::InvalidState {
                expected: "new or cleanly closed file source".into(),
                actual: if self.restart_forbidden {
                    "retired file source generation".into()
                } else {
                    "file source already open".into()
                },
            });
        }

        let (mut config, position, _) = request.into_parts();
        let saved = match &position {
            SourcePosition::Resume { checkpoint, .. } => checkpoint
                .get_metadata("schema.contract")
                .map(str::to_owned),
            _ => None,
        };
        let resumed = !matches!(position, SourcePosition::Initial);
        #[cfg_attr(not(feature = "fpml"), allow(unused_mut))]
        let mut src_config = FileSourceConfig::from_connector_config(&config)?;
        // Validate cursor evidence before metadata I/O. Never repair corrupt progress by discovery.
        let (manifest, progress, split) = match src_config.splits {
            Some(count) => {
                let source_name = config
                    .get("laminar.source.name")
                    .filter(|name| !name.is_empty())
                    .unwrap_or("files");
                let split =
                    SplitObjects::restore(source_name, count, &position, self.assignment.clone())?;
                (FileIngestionManifest::new(), None, Some(split))
            }
            None if self.assignment.is_some() => {
                return Err(ConnectorError::ConfigurationError(
                    "a files source without splits cannot take a cluster vnode assignment".into(),
                ));
            }
            None => {
                let (manifest, progress) =
                    restore_ingestion_position(position, src_config.remote.is_some())?;
                (manifest, progress, None)
            }
        };
        self.prepare_reader_contract(&mut config, saved, resumed, &src_config)
            .await?;
        let format = src_config
            .format
            .or_else(|| FileFormat::from_extension(&src_config.path))
            .ok_or_else(|| {
                ConnectorError::ConfigurationError(
                    "cannot detect file format; specify format explicitly".into(),
                )
            })?;
        let committed = config
            .schema_binding()
            .map(|binding| Arc::new(binding.logical.clone()));
        if let Some(schema) = &committed {
            let payload = if src_config.include_metadata {
                Arc::new(
                    schema
                        .project(&(0..schema.fields().len().saturating_sub(1)).collect::<Vec<_>>())
                        .map_err(|error| ConnectorError::SchemaMismatch(error.to_string()))?,
                )
            } else {
                Arc::clone(schema)
            };
            config.set(
                "_arrow_schema",
                crate::config::encode_arrow_schema_ipc(&payload),
            );
        }
        // Build decoder and resolve schema.
        let (decoder, schema) = match format {
            #[cfg(feature = "fpml")]
            FileFormat::Fpml => {
                let guard =
                    self.task_owner
                        .track()
                        .ok_or_else(|| ConnectorError::InvalidState {
                            expected: "live file task owner".into(),
                            actual: "retired".into(),
                        })?;
                start_fpml_decoder(&mut src_config, &config, self.registry.clone(), guard).await?
            }
            _ => build_decoder_and_schema(format, &src_config, &config)?,
        };

        let final_schema = match committed {
            Some(schema) => schema,
            None => super::schema_resolution::output_schema(&schema, src_config.include_metadata)?,
        };

        self.split = split;
        let discovery = self.start_discovery(&src_config, &config, &manifest)?;

        self.config = Some(src_config);
        self.schema = final_schema;
        self.decoder = Some(decoder);
        self.discovery = Some(discovery);
        self.manifest = manifest;
        self.pending_files.clear();
        self.current_file = None;
        if let Some(progress) = progress {
            self.pending_files.push_back(PendingFile::resume(progress));
        }
        self.queue_unfinished_objects();
        self.is_open = true;

        info!(
            "file source opened: format={format:?}, schema_fields={}",
            self.schema.fields().len()
        );
        Ok(())
    }

    async fn poll_batch(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        if max_records == 0 {
            return Err(ConnectorError::ConfigurationError(
                "file source poll max_records must be greater than zero".into(),
            ));
        }

        let config = self
            .config
            .clone()
            .ok_or_else(|| ConnectorError::InvalidState {
                expected: "started".into(),
                actual: "closed".into(),
            })?;
        if self.decoder.is_none() {
            return Err(ConnectorError::InvalidState {
                expected: "decoder ready".into(),
                actual: "no decoder".into(),
            });
        }
        if let Some(split) = &self.split {
            if split.is_draining() || !split.ready()? {
                return Ok(None);
            }
        }

        loop {
            if let Some(mut decoded) = self.current_file.take() {
                let rows_left = decoded.records.num_rows() - decoded.next_row;
                let row_count = rows_left.min(max_records);
                let result = decoded.records.slice(decoded.next_row, row_count);
                decoded.next_row += row_count;

                if decoded.next_row == decoded.records.num_rows() {
                    self.complete_file(decoded.discovered.path)?;
                } else {
                    self.current_file = Some(decoded);
                }

                // No await is permitted between advancing the row/file cursor
                // above and returning the corresponding zero-copy slice.
                return Ok(Some(self.bind_cursor(SourceBatch::new(result))));
            }

            if self.pending_files.is_empty() {
                let discovery =
                    self.discovery
                        .as_mut()
                        .ok_or_else(|| ConnectorError::InvalidState {
                            expected: "discovery running".into(),
                            actual: "no discovery".into(),
                        })?;
                let discovered = match discovery.drain(config.max_files_per_poll).await {
                    Ok(discovered) => discovered,
                    Err(error) => {
                        self.restart_forbidden = true;
                        return Err(error);
                    }
                };
                self.pending_files
                    .extend(discovered.into_iter().map(|discovered| PendingFile {
                        discovered,
                        resume: None,
                    }));
            }

            let Some(pending) = self.pending_files.front().cloned() else {
                return Ok(None);
            };

            if !self.is_unread(&pending.discovered.path) {
                self.pending_files.pop_front();
                continue;
            }

            let decoded = self.load_file(&pending, &config).await?;
            self.pending_files.pop_front();
            if decoded.records.num_rows() == 0 {
                debug!(
                    "file source: empty batch from '{}'",
                    pending.discovered.path
                );
                self.complete_file(pending.discovered.path)?;
                return Ok(None);
            }
            self.current_file = Some(decoded);
            // Loop once without awaiting to publish the first bounded slice.
        }
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        let reading = self.current_file.as_ref().map(|file| FileProgress {
            path: file.discovered.path.clone(),
            size: file.discovered.size,
            modified_ms: file.discovered.modified_ms,
            content_sha256: file.content_sha256.clone(),
            next_row: u64::try_from(file.next_row)
                .expect("Arrow record counts are representable as u64"),
        });
        let schema_contract = self.schema_contract.as_deref();
        match &self.split {
            Some(split) => split.checkpoint(reading.as_ref(), schema_contract),
            None => ingestion_checkpoint(&self.manifest, reading.as_ref(), schema_contract),
        }
    }

    fn try_checkpoint(&self) -> Result<Option<SourceCheckpoint>, ConnectorError> {
        match &self.split {
            Some(split) if !split.ready()? => Ok(None),
            _ => Ok(Some(self.checkpoint())),
        }
    }

    fn checkpoint_ready(&self) -> Result<bool, ConnectorError> {
        self.split.as_ref().map_or(Ok(true), SplitObjects::ready)
    }

    fn drive_control_plane(&mut self) {
        if let Some(split) = &mut self.split {
            let change = split.drive();
            self.follow_ownership(change);
        }
    }

    fn begin_drain(
        &mut self,
        request: &SourceDrainRequest,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        self.split_mut()?.begin_drain(request.round)
    }

    fn poll_drain_ready(
        &mut self,
        round: laminar_core::checkpoint::AssignmentDrainId,
    ) -> Result<bool, ConnectorError> {
        self.split_mut()?.drain_ready(round)
    }

    async fn finish_drain(
        &mut self,
        settlement: SourceDrainSettlement,
        _deadline: tokio::time::Instant,
    ) -> Result<(), ConnectorError> {
        let change = self.split_mut()?.finish_drain(&settlement)?;
        self.follow_ownership(change);
        Ok(())
    }

    fn set_vnode_assignment(
        &mut self,
        source_identity: &str,
        registry: Arc<laminar_core::state::VnodeRegistry>,
        self_id: laminar_core::state::NodeId,
    ) -> Result<(), ConnectorError> {
        self.assignment = Some(SplitAssignment::new(source_identity, registry, self_id)?);
        Ok(())
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        self.close_until(tokio::time::Instant::now() + DISCOVERY_CLOSE_TIMEOUT)
            .await
    }

    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        // Replayability is backed by an exact processed-path inventory plus an exact file/row
        // cursor for a partially emitted file. An object-store directory is reachable from every
        // node; a local one only from the node whose disk holds it.
        //
        // Exactly-once rests on that cursor being exact after every batch: a poll advances it
        // with the slice it returns, the inventory is a set rather than a read-order mark, and a
        // partly read file whose size or content changed fails its read instead of resuming.
        let is_remote = config
            .get("path")
            .map(|path| super::remote::RemoteDirectory::parse(path, config.get("glob_pattern")))
            .transpose()?
            .flatten()
            .is_some();
        let locality = if is_remote {
            SourceLocality::Portable
        } else {
            SourceLocality::LocalFiles
        };
        let splits = super::config::configured_splits(config, is_remote)?;
        let topology = if splits.is_some() {
            SourceTopology::Splittable
        } else {
            SourceTopology::Singleton
        };
        let contract = SourceContract::new(
            SourceConsistency::Replayable,
            topology,
            SourceInputMode::AppendOnly,
        )
        .with_locality(locality)
        .with_exact_delivery_certification();
        // Only a split source runs across nodes, and `splits` needs an object-store directory.
        Ok(match splits {
            Some(channels) => contract
                .with_placement(SourceChannelPlacement {
                    channels,
                    route: SPLIT_ROUTE,
                })
                .with_cluster_exact_delivery_certification(),
            None => contract,
        })
    }
}

impl FileSource {
    /// Whether this node reads the file at `path` and has not read it whole.
    fn is_unread(&self, path: &str) -> bool {
        match &self.split {
            Some(split) => split.is_unread(path),
            None => !self.manifest.contains(path),
        }
    }

    fn complete_file(&mut self, path: String) -> Result<(), ConnectorError> {
        if let Some(split) = &mut self.split {
            return split.complete(path);
        }
        self.manifest.insert(path);
        Ok(())
    }

    /// In a cluster every batch carries the exact cursor after it.
    fn bind_cursor(&self, batch: SourceBatch) -> SourceBatch {
        match &self.split {
            Some(split) if split.is_cluster() => batch.with_checkpoint(self.checkpoint()),
            _ => batch,
        }
    }

    fn split_mut(&mut self) -> Result<&mut SplitObjects, ConnectorError> {
        self.split.as_mut().ok_or_else(|| {
            ConnectorError::ConfigurationError("only a files source with splits drains".into())
        })
    }

    /// Forget the files of channels this node gave up, and finish the partly read objects of the
    /// channels it took over before any new object.
    fn follow_ownership(&mut self, change: OwnershipChange) {
        let Some(split) = self
            .split
            .as_ref()
            .filter(|_| change == OwnershipChange::Moved)
        else {
            return;
        };
        self.pending_files
            .retain(|file| split.owns(&file.discovered.path));
        if self
            .current_file
            .as_ref()
            .is_some_and(|file| !split.owns(&file.discovered.path))
        {
            self.current_file = None;
        }
        self.queue_unfinished_objects();
    }

    /// Queue every owned channel's partly read object ahead of new objects, unless it is already
    /// being read or queued.
    fn queue_unfinished_objects(&mut self) {
        let Some(split) = &self.split else {
            return;
        };
        let reading = self
            .current_file
            .as_ref()
            .map(|file| file.discovered.path.as_str());
        let unfinished: Vec<FileProgress> = split
            .unfinished()
            .filter(|progress| {
                Some(progress.path.as_str()) != reading
                    && !self.pending_files.iter().any(|file| {
                        file.resume
                            .as_ref()
                            .is_some_and(|queued| queued.path == progress.path)
                    })
            })
            .cloned()
            .collect();
        for progress in unfinished.into_iter().rev() {
            self.pending_files.push_front(PendingFile::resume(progress));
        }
    }

    async fn prepare_reader_contract(
        &mut self,
        config: &mut ConnectorConfig,
        saved: Option<String>,
        resumed: bool,
        src_config: &FileSourceConfig,
    ) -> Result<(), ConnectorError> {
        if let Some(saved) = saved {
            if saved.len() > laminar_core::schema_binding::MAX_SCHEMA_BINDING_BYTES {
                return Err(ConnectorError::SchemaMismatch(
                    "file checkpoint schema exceeds its bound".into(),
                ));
            }
            let binding: crate::schema::resolution::SchemaBinding = serde_json::from_str(&saved)
                .map_err(|_| {
                    ConnectorError::SchemaMismatch(
                        "file checkpoint reader contract is malformed".into(),
                    )
                })?;
            if config
                .schema_binding()
                .is_some_and(|committed| committed != &binding)
            {
                return Err(ConnectorError::SchemaMismatch(
                    "file checkpoint belongs to a different schema contract".into(),
                ));
            }
            config.set_schema_binding(binding)?;
        }
        if config.schema_binding().is_none() {
            if resumed
                && config.arrow_schema().is_none()
                && src_config.format != Some(FileFormat::Text)
            {
                return Err(ConnectorError::SchemaMismatch("legacy file recovery needs explicit fields or a saved reader contract; metadata/inference cannot run on resume".into()));
            }
            let binding = self.resolve_schema(config, config.arrow_schema()).await?;
            config.set_schema_binding(binding)?;
        }
        self.schema_contract = config
            .schema_binding()
            .map(laminar_core::schema_binding::SchemaBinding::canonical_bytes)
            .transpose()
            .map_err(crate::schema::resolution::binding_error)?
            .map(String::from_utf8)
            .transpose()
            .map_err(|_| ConnectorError::Internal("schema encoding is not UTF8".into()))?;

        Ok(())
    }

    /// Starts listing the source directory, skipping the files `manifest` holds. A remote
    /// directory also switches the reader to its object store.
    fn start_discovery(
        &mut self,
        src_config: &FileSourceConfig,
        config: &ConnectorConfig,
        manifest: &FileIngestionManifest,
    ) -> Result<FileDiscoveryEngine, ConnectorError> {
        let known = Arc::new(manifest.snapshot_for_dedup());
        let discovery_guard = self
            .task_owner
            .track()
            .expect("live file source cannot have a retired task owner");
        let Some(directory) = &src_config.remote else {
            self.reader = Arc::new(LocalFileReader);
            let initial_scan_guard = self
                .task_owner
                .track()
                .expect("live file source cannot have a retired task owner");
            return Ok(FileDiscoveryEngine::start(
                DiscoveryConfig {
                    path: src_config.path.clone(),
                    poll_interval: src_config.poll_interval,
                    stabilisation_delay: src_config.stabilisation_delay,
                    glob_pattern: src_config.glob_pattern.clone(),
                },
                known,
                discovery_guard,
                initial_scan_guard,
            ));
        };
        let store = match &self.remote_store {
            Some(store) => Arc::clone(store),
            None => directory.connect(&config.properties_with_prefix("storage."))?,
        };
        self.reader = Arc::new(ObjectStoreReader::new(
            Arc::clone(&store),
            u64::try_from(src_config.max_file_bytes).unwrap_or(u64::MAX),
        ));
        let filter = match &self.split {
            Some(split) => ListingFilter::OwnedChannels {
                splits: split.count(),
                owned: split.watch_owned_channels(),
            },
            None => ListingFilter::Unprocessed(known),
        };
        Ok(FileDiscoveryEngine::start_remote(
            store,
            directory.clone(),
            src_config.poll_interval,
            filter,
            discovery_guard,
        ))
    }

    async fn load_file(
        &mut self,
        pending: &PendingFile,
        config: &FileSourceConfig,
    ) -> Result<DecodedFile, ConnectorError> {
        if pending.discovered.size > config.max_file_bytes as u64 {
            return Err(ConnectorError::ConfigurationError(format!(
                "file '{}' size {} exceeds max_file_bytes {}",
                pending.discovered.path, pending.discovered.size, config.max_file_bytes
            )));
        }

        let read_guard = self
            .task_owner
            .track()
            .ok_or_else(|| ConnectorError::InvalidState {
                expected: "live file task owner".into(),
                actual: "retired".into(),
            })?;
        let bytes = Arc::clone(&self.reader)
            .read(&pending.discovered.path, read_guard)
            .await?;
        if bytes.len() > config.max_file_bytes {
            return Err(ConnectorError::ConfigurationError(format!(
                "file '{}' actual size {} exceeds max_file_bytes {}",
                pending.discovered.path,
                bytes.len(),
                config.max_file_bytes
            )));
        }
        if u64::try_from(bytes.len()).ok() != Some(pending.discovered.size) {
            return Err(ConnectorError::ReadError(format!(
                "file '{}' changed size after discovery (expected {}, read {})",
                pending.discovered.path,
                pending.discovered.size,
                bytes.len()
            )));
        }

        let content_sha256 = sha256_hex(&bytes);
        let next_row = if let Some(progress) = &pending.resume {
            if progress.content_sha256 != content_sha256 {
                return Err(ConnectorError::ConfigurationError(format!(
                    "file '{}' changed content since its checkpointed partial read",
                    pending.discovered.path
                )));
            }
            usize::try_from(progress.next_row).map_err(|_| {
                ConnectorError::ConfigurationError(format!(
                    "file '{}' checkpoint row {} exceeds this runtime's address space",
                    pending.discovered.path, progress.next_row
                ))
            })?
        } else {
            0
        };

        let decoder =
            Arc::clone(
                self.decoder
                    .as_ref()
                    .ok_or_else(|| ConnectorError::InvalidState {
                        expected: "prepared file decoder".into(),
                        actual: "missing".into(),
                    })?,
            );
        let decode_guard = self
            .task_owner
            .track()
            .ok_or_else(|| ConnectorError::InvalidState {
                expected: "live file task owner".into(),
                actual: "retired".into(),
            })?;
        // Decoding (XML Schema validation in particular) is CPU-bound; keep it off the runtime.
        let mut records = tokio::task::spawn_blocking(move || {
            let _decode_guard = decode_guard;
            decoder.decode_batch(&[RawRecord::new(bytes)])
        })
        .await
        .map_err(|error| ConnectorError::ReadError(format!("file decode worker failed: {error}")))?
        .map_err(ConnectorError::from)?;
        if config.include_metadata {
            records = append_metadata_column(
                &records,
                &pending.discovered.path,
                pending.discovered.size,
                pending.discovered.modified_ms,
            )?;
        }
        records = crate::schema::resolution::project_batch(&records, &self.schema)?;
        if pending.resume.is_some() && next_row >= records.num_rows() {
            return Err(ConnectorError::ConfigurationError(format!(
                "file '{}' checkpoint row {} is outside decoded row count {}",
                pending.discovered.path,
                next_row,
                records.num_rows()
            )));
        }

        Ok(DecodedFile {
            discovered: pending.discovered.clone(),
            content_sha256,
            records,
            next_row,
        })
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    format!("{:x}", Sha256::digest(bytes))
}

async fn read_file_bytes(
    path: &str,
    task_guard: ConnectorTaskGuard,
) -> Result<Vec<u8>, ConnectorError> {
    let read_path = path.to_owned();
    let error_path = read_path.clone();
    tokio::task::spawn_blocking(move || {
        let _task_guard = task_guard;
        std::fs::read(read_path)
    })
    .await
    .map_err(|e| ConnectorError::ReadError(format!("file read worker failed: {e}")))?
    .map_err(|e| ConnectorError::ReadError(format!("cannot read file '{error_path}': {e}")))
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field};

    use super::super::test_support::{next_lines, put_object, read_lines, resume_from};

    use super::super::ingestion_position::{
        CHECKPOINT_VERSION_METADATA, FILE_CHECKPOINT_CONNECTOR, FILE_CHECKPOINT_VERSION,
    };
    use super::*;
    use crate::connector::{DeliveryGuarantee, SourcePosition, SourceStart};
    use laminar_core::checkpoint::CheckpointAttempt;
    use std::collections::BTreeMap;
    use tokio::sync::Notify;

    struct TestFileReader {
        files: BTreeMap<String, Vec<u8>>,
        blocked_path: Option<String>,
        read_started: Notify,
        release_read: Notify,
    }

    struct BlockingChildFileReader {
        bytes: Vec<u8>,
        started: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    #[async_trait]
    impl FileReader for TestFileReader {
        async fn read(
            &self,
            path: &str,
            _task_guard: ConnectorTaskGuard,
        ) -> Result<Vec<u8>, ConnectorError> {
            if self.blocked_path.as_deref() == Some(path) {
                self.read_started.notify_one();
                self.release_read.notified().await;
            }
            self.files
                .get(path)
                .cloned()
                .ok_or_else(|| ConnectorError::ReadError(format!("missing test file '{path}'")))
        }
    }

    #[async_trait]
    impl FileReader for BlockingChildFileReader {
        async fn read(
            &self,
            _path: &str,
            task_guard: ConnectorTaskGuard,
        ) -> Result<Vec<u8>, ConnectorError> {
            let started = self.started.lock().unwrap().take().unwrap();
            let release = self.release.lock().unwrap().take().unwrap();
            let bytes = self.bytes.clone();
            tokio::task::spawn_blocking(move || {
                let _task_guard = task_guard;
                let _ = started.send(());
                let _ = release.recv();
                bytes
            })
            .await
            .map_err(|e| ConnectorError::ReadError(format!("test file worker failed: {e}")))
        }
    }

    fn start_request(config: ConnectorConfig, position: SourcePosition) -> SourceStart {
        SourceStart::new(config, position, DeliveryGuarantee::AtLeastOnce).unwrap()
    }

    async fn started_text_source(
        directory: &std::path::Path,
        position: SourcePosition,
    ) -> FileSource {
        let config = text_source_config(directory);
        let mut source = FileSource::new();
        source.start(start_request(config, position)).await.unwrap();
        source
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_path_with_url_like_component_can_be_read() {
        let directory = tempfile::tempdir().unwrap();
        let nested = directory.path().join("url:").join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("data.txt"), b"local").unwrap();
        let path = format!("{}/url://nested/data.txt", directory.path().display());
        let (owner, _tracker) = ConnectorTaskOwner::new();

        let bytes = read_file_bytes(&path, owner.track().unwrap())
            .await
            .unwrap();

        assert_eq!(bytes, b"local");
    }

    fn text_source_config(directory: &std::path::Path) -> ConnectorConfig {
        let mut config = ConnectorConfig::new("files");
        config.set("path", directory.to_string_lossy().to_string());
        config.set("format", "text");
        config.set("stabilisation_delay", "60s");
        config
    }

    async fn install_blocked_discovery(source: &mut FileSource, blocked_for: std::time::Duration) {
        source
            .discovery
            .as_mut()
            .unwrap()
            .abort_and_join_until(tokio::time::Instant::now() + std::time::Duration::from_secs(1))
            .await
            .unwrap();
        let guard = source.task_owner.track().unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _guard = guard;
            let _ = started_tx.send(());
            std::thread::sleep(blocked_for);
            Ok(())
        });
        source
            .discovery
            .as_mut()
            .unwrap()
            .install_task_for_test(handle);
        started_rx.await.unwrap();
    }

    fn staged(path: &str, bytes: &[u8]) -> PendingFile {
        PendingFile {
            discovered: DiscoveredFile {
                path: path.into(),
                size: u64::try_from(bytes.len()).unwrap(),
                modified_ms: 1234,
            },
            resume: None,
        }
    }

    #[test]
    fn json_file_decoder_reads_one_row_per_line() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut config = ConnectorConfig::new("files");
        config.set("path", "/data/in");
        config.set("format", "json");
        config.set(
            "_arrow_schema",
            crate::config::encode_arrow_schema_ipc(&schema),
        );
        let src_config = FileSourceConfig::from_connector_config(&config).unwrap();
        let (decoder, _) =
            build_decoder_and_schema(FileFormat::Json, &src_config, &config).unwrap();

        let batch = decoder
            .decode_batch(&[RawRecord::new(b"{\"id\":1}\n{\"id\":2}\n".to_vec())])
            .unwrap();

        assert_eq!(batch.num_rows(), 2);
    }

    #[test]
    fn test_file_source_default() {
        let source = FileSource::new();
        assert!(!source.is_open);
        assert_eq!(source.manifest.processed_count(), 0);
    }

    #[tokio::test]
    async fn test_open_missing_path() {
        let mut source = FileSource::new();
        let config = ConnectorConfig::new("files");
        let result = source
            .start(start_request(config, SourcePosition::Initial))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_open_with_text_format() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = FileSource::new();
        let mut config = ConnectorConfig::new("files");
        config.set("path", directory.path().to_string_lossy().to_string());
        config.set("format", "text");
        let result = source
            .start(start_request(config, SourcePosition::Initial))
            .await;
        assert!(result.is_ok());
        assert!(source.is_open);
        assert_eq!(source.schema().field(0).name(), "line");
        source.close().await.unwrap();
    }

    #[tokio::test]
    async fn start_while_open_is_rejected_before_request_validation() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        let original_path = source.config.as_ref().unwrap().path.clone();

        let error = source
            .start(start_request(
                ConnectorConfig::new("files"),
                SourcePosition::Initial,
            ))
            .await
            .expect_err("an open source must reject a second start");
        assert!(matches!(error, ConnectorError::InvalidState { .. }));
        assert_eq!(source.config.as_ref().unwrap().path, original_path);
        assert!(source.is_open);
        source.close().await.unwrap();
    }

    #[tokio::test]
    async fn discovery_failure_reaches_poll_and_retires_the_instance() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing");
        let mut source = FileSource::new();
        source
            .start(start_request(
                text_source_config(&missing),
                SourcePosition::Initial,
            ))
            .await
            .unwrap();

        let error = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match source.poll_batch(10).await {
                    Ok(None) => tokio::task::yield_now().await,
                    Ok(Some(batch)) => panic!("unexpected batch with {} rows", batch.num_rows()),
                    Err(error) => break error,
                }
            }
        })
        .await
        .expect("discovery failure remained silent");
        assert!(matches!(error, ConnectorError::InvalidState { .. }));
        assert!(!error.is_transient());
        assert!(error.to_string().contains("is not a directory"));
        assert!(source.restart_forbidden);

        let retry_directory = tempfile::tempdir().unwrap();
        let retry_error = source
            .start(start_request(
                text_source_config(retry_directory.path()),
                SourcePosition::Initial,
            ))
            .await
            .expect_err("failed source instance must not restart");
        assert!(matches!(retry_error, ConnectorError::InvalidState { .. }));
    }

    #[tokio::test]
    async fn clean_close_allows_same_instance_restart() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let mut source = started_text_source(first.path(), SourcePosition::Initial).await;
        source.close().await.unwrap();

        source
            .start(start_request(
                text_source_config(second.path()),
                SourcePosition::Initial,
            ))
            .await
            .unwrap();
        assert!(source.is_open);
        assert_eq!(
            source.config.as_ref().unwrap().path.as_str(),
            second.path().to_string_lossy().as_ref()
        );
        source.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timed_out_close_retains_task_and_forbids_restart() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        install_blocked_discovery(&mut source, std::time::Duration::from_millis(250)).await;
        let terminal = source.terminal_task_tracker().unwrap();

        let error = source
            .close_until(tokio::time::Instant::now() + std::time::Duration::from_millis(5))
            .await
            .expect_err("blocked discovery must exceed the close deadline");
        assert!(matches!(error, ConnectorError::Timeout(_)));
        assert!(source.discovery.is_some());
        assert!(source.restart_forbidden);

        let restart = source
            .start(start_request(
                text_source_config(directory.path()),
                SourcePosition::Initial,
            ))
            .await;
        assert!(matches!(restart, Err(ConnectorError::InvalidState { .. })));
        drop(source);
        assert!(
            !terminal.is_terminated(),
            "timed-out close detached an active discovery task"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            terminal.wait_terminated(),
        )
        .await
        .expect("discovery task did not release its generation guard");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_close_retains_task_and_forbids_restart() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        install_blocked_discovery(&mut source, std::time::Duration::from_millis(250)).await;
        let terminal = source.terminal_task_tracker().unwrap();

        {
            let close =
                source.close_until(tokio::time::Instant::now() + std::time::Duration::from_secs(1));
            tokio::pin!(close);
            tokio::select! {
                result = &mut close => panic!("blocked close unexpectedly completed: {result:?}"),
                () = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
            }
        }

        assert!(source.discovery.is_some());
        assert!(source.restart_forbidden);
        let restart = source
            .start(start_request(
                text_source_config(directory.path()),
                SourcePosition::Initial,
            ))
            .await;
        assert!(matches!(restart, Err(ConnectorError::InvalidState { .. })));
        drop(source);
        assert!(
            !terminal.is_terminated(),
            "cancelled close detached an active discovery task"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            terminal.wait_terminated(),
        )
        .await
        .expect("discovery task did not release its generation guard");
    }

    #[tokio::test]
    async fn test_poll_batch_when_not_started() {
        let mut source = FileSource::new();
        let result = source.poll_batch(100).await;
        assert!(result.is_err());
    }

    #[test]
    fn test_checkpoint_roundtrip() {
        let mut source = FileSource::new();
        source.manifest.insert("test.csv".into());
        let cp = source.checkpoint();
        assert!(cp.get_offset("manifest").is_some());
        assert_eq!(
            cp.get_metadata("connector"),
            Some(FILE_CHECKPOINT_CONNECTOR)
        );
        assert_eq!(
            cp.get_metadata(CHECKPOINT_VERSION_METADATA),
            Some(FILE_CHECKPOINT_VERSION)
        );
    }

    #[tokio::test]
    async fn test_resume_from_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = FileSource::new();

        // Build a checkpoint with manifest data.
        let mut cp = FileSource::new().checkpoint();
        cp.set_offset("manifest", r#"["a.csv"]"#);

        let mut config = ConnectorConfig::new("files");
        config.set("path", directory.path().to_string_lossy().to_string());
        config.set("format", "text");
        source
            .start(start_request(
                config,
                SourcePosition::Resume {
                    attempt: CheckpointAttempt::new(1, 1),
                    checkpoint: cp,
                },
            ))
            .await
            .unwrap();
        assert_eq!(source.manifest.processed_count(), 1);
        assert!(source.manifest.contains("a.csv"));
        source.close().await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_resume_manifest_fails_before_discovery_starts() {
        let mut cp = FileSource::new().checkpoint();
        cp.set_offset("manifest", "{not-json");
        let mut config = ConnectorConfig::new("files");
        config.set("path", "/tmp");
        config.set("format", "text");
        let mut source = FileSource::new();
        let error = source
            .start(start_request(
                config,
                SourcePosition::Resume {
                    attempt: CheckpointAttempt::new(1, 1),
                    checkpoint: cp,
                },
            ))
            .await
            .expect_err("corrupt durable manifest must fail closed");
        assert!(error.to_string().contains("invalid file manifest"));
        assert!(source.discovery.is_none());
        assert!(!source.is_open);
    }

    #[tokio::test]
    async fn resume_rejects_wrong_checkpoint_identity_or_version() {
        let directory = tempfile::tempdir().unwrap();
        for (connector, version, expected) in [
            (
                "generator",
                FILE_CHECKPOINT_VERSION,
                "belongs to connector 'generator'",
            ),
            (
                FILE_CHECKPOINT_CONNECTOR,
                "0",
                "requires checkpoint.version=1",
            ),
        ] {
            let mut checkpoint = SourceCheckpoint::new();
            checkpoint.set_offset("manifest", "[]");
            checkpoint.set_metadata("connector", connector);
            checkpoint.set_metadata(CHECKPOINT_VERSION_METADATA, version);

            let mut source = FileSource::new();
            let error = source
                .start(start_request(
                    text_source_config(directory.path()),
                    SourcePosition::Resume {
                        attempt: CheckpointAttempt::canonical(7),
                        checkpoint,
                    },
                ))
                .await
                .expect_err("non-current file checkpoint must be rejected");
            assert!(error.to_string().contains(expected), "{error}");
            assert!(source.discovery.is_none());
            assert!(!source.is_open);
        }
    }

    #[tokio::test]
    async fn resume_rejects_unknown_file_progress_fields() {
        let directory = tempfile::tempdir().unwrap();
        let mut checkpoint = FileSource::new().checkpoint();
        checkpoint.set_offset(
            "file_progress",
            r#"{"path":"a.txt","size":1,"modified_ms":1,"content_sha256":"00","next_row":1,"legacy_cursor":true}"#,
        );
        let mut source = FileSource::new();
        let error = source
            .start(start_request(
                text_source_config(directory.path()),
                SourcePosition::Resume {
                    attempt: CheckpointAttempt::canonical(8),
                    checkpoint,
                },
            ))
            .await
            .expect_err("same-version unknown progress fields must fail closed");
        assert!(error.to_string().contains("unknown field"), "{error}");
        assert!(source.discovery.is_none());
        assert!(!source.is_open);
    }

    #[tokio::test]
    async fn resume_rejects_remote_progress_before_filesystem_access() {
        let directory = tempfile::tempdir().unwrap();
        let mut checkpoint = FileSource::new().checkpoint();
        checkpoint.set_offset(
            "file_progress",
            r#"{"path":"az://container/path?sig=do-not-echo","size":1,"modified_ms":1,"content_sha256":"00","next_row":1}"#,
        );
        let mut source = FileSource::new();
        let error = source
            .start(start_request(
                text_source_config(directory.path()),
                SourcePosition::Resume {
                    attempt: CheckpointAttempt::canonical(9),
                    checkpoint,
                },
            ))
            .await
            .expect_err("remote checkpoint progress must fail before filesystem access");
        let message = error.to_string();
        assert!(message.contains("query parameters"), "{message}");
        assert!(!message.contains("do-not-echo"), "{message}");
        assert!(source.discovery.is_none());
        assert!(!source.is_open);
    }

    #[tokio::test]
    async fn cancelled_poll_retains_unpublished_file_progress() {
        let directory = tempfile::tempdir().unwrap();
        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        let first_path = "staged-first.txt";
        let second_path = "staged-second.txt";
        let first = b"first\n".to_vec();
        let second = b"second\n".to_vec();
        let reader = Arc::new(TestFileReader {
            files: BTreeMap::from([
                (first_path.into(), first.clone()),
                (second_path.into(), second.clone()),
            ]),
            blocked_path: Some(second_path.into()),
            read_started: Notify::new(),
            release_read: Notify::new(),
        });
        source.reader = reader.clone();
        source.pending_files.push_back(staged(first_path, &first));
        source.pending_files.push_back(staged(second_path, &second));

        let batch = source.poll_batch(10).await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(source.manifest.contains(first_path));

        {
            let poll = source.poll_batch(10);
            tokio::pin!(poll);
            let read_started = reader.read_started.notified();
            tokio::pin!(read_started);
            tokio::select! {
                biased;
                result = &mut poll => panic!("blocked read unexpectedly completed: {result:?}"),
                () = &mut read_started => {}
            }
            // Dropping `poll` here models the runtime cancelling an in-flight
            // source poll to service shutdown/control work.
        }

        assert!(source.manifest.contains(first_path));
        assert!(!source.manifest.contains(second_path));
        assert_eq!(
            source
                .pending_files
                .front()
                .map(|pending| pending.discovered.path.as_str()),
            Some(second_path)
        );
        source.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retired_source_waits_for_inflight_file_read() {
        let directory = tempfile::tempdir().unwrap();
        let path = "blocked.txt";
        let bytes = b"blocked\n".to_vec();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let reader = Arc::new(BlockingChildFileReader {
            bytes: bytes.clone(),
            started: std::sync::Mutex::new(Some(started_tx)),
            release: std::sync::Mutex::new(Some(release_rx)),
        });

        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        let terminal = source
            .terminal_task_tracker()
            .expect("file source owns discovery and read tasks");
        source.reader = reader;
        source.pending_files.push_back(staged(path, &bytes));

        let caller = tokio::spawn(async move { source.poll_batch(10).await });
        started_rx.await.unwrap();
        caller.abort();
        let _ = caller.await;
        assert!(
            !terminal.is_terminated(),
            "retirement must retain the started filesystem child"
        );

        release_tx.send(()).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            terminal.wait_terminated(),
        )
        .await
        .expect("file source generation did not reach terminal completion");
    }

    #[tokio::test]
    async fn max_records_cursor_resumes_exactly_within_a_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = "bounded.txt";
        let bytes = b"one\ntwo\nthree\n".to_vec();
        let reader = Arc::new(TestFileReader {
            files: BTreeMap::from([(path.into(), bytes.clone())]),
            blocked_path: None,
            read_started: Notify::new(),
            release_read: Notify::new(),
        });

        let mut source = started_text_source(directory.path(), SourcePosition::Initial).await;
        source.reader = reader.clone();
        source.pending_files.push_back(staged(path, &bytes));
        let first = source.poll_batch(2).await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 2);
        assert!(!source.manifest.contains(path));
        let checkpoint = source.checkpoint();
        let progress: FileProgress = serde_json::from_str(
            checkpoint
                .get_offset("file_progress")
                .expect("partial file cursor must be checkpointed"),
        )
        .unwrap();
        assert_eq!(progress.next_row, 2);
        source.close().await.unwrap();

        let mut resumed = started_text_source(
            directory.path(),
            SourcePosition::Resume {
                attempt: CheckpointAttempt::canonical(11),
                checkpoint,
            },
        )
        .await;
        resumed.reader = reader;
        let remaining = resumed.poll_batch(2).await.unwrap().unwrap();
        assert_eq!(remaining.num_rows(), 1);
        assert!(resumed.manifest.contains(path));
        assert!(resumed.checkpoint().get_offset("file_progress").is_none());
        resumed.close().await.unwrap();
    }

    #[test]
    fn test_source_contract() {
        let source = FileSource::new();
        let contract = source
            .contract(&ConnectorConfig::new("files"))
            .expect("static file contract");
        assert_eq!(contract.consistency, SourceConsistency::Replayable);
        assert_eq!(contract.topology, SourceTopology::Singleton);
    }

    #[test]
    fn only_a_split_object_store_directory_runs_exactly_once_across_nodes() {
        let contract = |path: &str, splits: Option<&str>| {
            let mut config = ConnectorConfig::new("files");
            config.set("path", path);
            config.set("format", "json");
            if let Some(splits) = splits {
                config.set("splits", splits);
            }
            FileSource::new().contract(&config).unwrap()
        };
        let local = contract("/data/landing", None);
        assert_eq!(local.locality, SourceLocality::LocalFiles);
        let remote = contract("s3://bucket/landing", None);
        assert_eq!(remote.locality, SourceLocality::Portable);
        let split = contract("s3://bucket/landing", Some("4"));
        for (contract, across_nodes) in [(local, false), (remote, false), (split, true)] {
            assert!(contract.is_exact_delivery_certified());
            assert_eq!(
                contract.is_cluster_exact_delivery_certified(),
                across_nodes,
                "{:?}",
                contract.locality
            );
        }
    }

    /// A text source over `store` as the directory `s3://bucket/landing`.
    async fn started_object_store_source(
        store: &Arc<object_store::memory::InMemory>,
        position: SourcePosition,
    ) -> FileSource {
        let mut config = ConnectorConfig::new("files");
        config.set("path", "s3://bucket/landing");
        config.set("format", "text");
        config.set("poll_interval", "5ms");
        let mut source =
            FileSource::with_object_store(Arc::clone(store) as Arc<dyn object_store::ObjectStore>);
        source.start(start_request(config, position)).await.unwrap();
        source
    }

    #[tokio::test]
    async fn an_object_store_directory_is_read_and_resumed_by_object_key() {
        let store = Arc::new(object_store::memory::InMemory::new());
        put_object(&store, "a.txt", b"one\ntwo\n").await;
        put_object(&store, "b.txt", b"three\n").await;

        let mut first = started_object_store_source(&store, SourcePosition::Initial).await;
        assert_eq!(read_lines(&mut first).await, ["one", "two", "three"]);
        assert!(first.manifest.contains("a.txt") && first.manifest.contains("b.txt"));
        let checkpoint = first.checkpoint();
        first.close().await.unwrap();

        put_object(&store, "c.txt", b"four\n").await;
        let mut resumed = started_object_store_source(&store, resume_from(checkpoint)).await;
        assert_eq!(read_lines(&mut resumed).await, ["four"]);
        resumed.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_source_restarted_on_a_local_directory_reads_local_files() {
        let store = Arc::new(object_store::memory::InMemory::new());
        put_object(&store, "a.txt", b"remote\n").await;
        let mut source = started_object_store_source(&store, SourcePosition::Initial).await;
        assert_eq!(read_lines(&mut source).await, ["remote"]);
        source.close().await.unwrap();

        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("b.txt"), b"local\n").unwrap();
        let mut config = text_source_config(directory.path());
        config.set("stabilisation_delay", "0s");
        config.set("poll_interval", "5ms");
        source
            .start(start_request(config, SourcePosition::Initial))
            .await
            .unwrap();
        assert_eq!(read_lines(&mut source).await, ["local"]);
        source.close().await.unwrap();
    }

    #[tokio::test]
    async fn an_object_store_file_resumes_at_its_next_row() {
        let store = Arc::new(object_store::memory::InMemory::new());
        put_object(&store, "a.txt", b"one\ntwo\nthree\n").await;

        let mut first = started_object_store_source(&store, SourcePosition::Initial).await;
        assert_eq!(next_lines(&mut first, 1).await, ["one"]);
        let checkpoint = first.checkpoint();
        assert!(checkpoint.get_offset("file_progress").is_some());
        first.close().await.unwrap();

        let mut resumed = started_object_store_source(&store, resume_from(checkpoint)).await;
        assert_eq!(read_lines(&mut resumed).await, ["two", "three"]);
        assert!(resumed.manifest.contains("a.txt"));
        resumed.close().await.unwrap();
    }
}
