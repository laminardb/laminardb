use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures_util::TryStreamExt;
use iceberg::expr::Predicate;
use iceberg::scan::{FileScanTask, FileScanTaskStream};
use iceberg::spec::{NameMapping, SchemaRef, SnapshotRef, TableProperties};
use iceberg::table::Table;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::error::ConnectorError;
use crate::lakehouse::iceberg_config::IcebergSourceConfig;
use crate::lakehouse::iceberg_scan::{
    bind_filter, connector_scan_error, plan_files, preflight_snapshot, ManifestReadLimits,
};

use super::append_lineage::{AddedDataFile, AppendSnapshotPlan, SplitAppendPlan};
use super::cursor::{IcebergSnapshotReadV1, IcebergSourceCursorV1};
use super::file_read::{
    in_read_order, scan_timeout, split_into_pieces, split_target_bytes, PieceRead,
};
use super::read_schema::{ReadProjection, ReadSchemaBinding};
use super::split::{data_file_channel, ChannelPosition, SnapshotPosition};

/// The position a source holds once the output carrying it is emitted: before the next data
/// file of a snapshot read, or past the read after its last file.
pub(super) enum Progress {
    Unsplit(IcebergSourceCursorV1),
    Channel {
        channel: u32,
        position: ChannelPosition,
    },
}

pub(super) enum ScanOutput {
    Batch {
        batch: RecordBatch,
        reached: Option<Progress>,
    },
    /// The end of a data file or snapshot read that left no row to carry its position.
    Reached(Progress),
    ReadMetrics {
        files: u64,
        storage_bytes: u64,
    },
}

pub(super) struct ScanTask {
    pub receiver: mpsc::Receiver<Result<ScanOutput, ConnectorError>>,
    pub handle: tokio::task::JoinHandle<()>,
    pub started_at: Instant,
}

enum ScanFiles {
    /// Every data file of the snapshot: a bootstrap.
    All,
    /// The data files the snapshot appended.
    Added(Vec<AddedDataFile>),
}

/// Which of a snapshot's data files a read takes.
#[derive(Clone, Copy)]
enum ReadKind {
    Bootstrap,
    Append,
}

impl ReadKind {
    /// The read stopped before `next_data_file`.
    fn stopped_before(self, next_data_file: &str) -> IcebergSnapshotReadV1 {
        let next_data_file = next_data_file.to_string();
        match self {
            Self::Bootstrap => IcebergSnapshotReadV1::Bootstrap {
                next_data_file: Some(next_data_file),
            },
            Self::Append => IcebergSnapshotReadV1::Append { next_data_file },
        }
    }
}

/// Whose position a snapshot read advances.
enum ReadPosition {
    /// The unsplit cursor, as it stands once the whole snapshot is read.
    Unsplit(IcebergSourceCursorV1),
    Channel {
        channel: u32,
        snapshot: SnapshotPosition,
    },
}

impl ReadPosition {
    /// The position once the files before `reading`'s next file are emitted, or once every file
    /// is when `reading` is none.
    fn at(&self, reading: Option<IcebergSnapshotReadV1>) -> Result<Progress, ConnectorError> {
        match self {
            Self::Unsplit(cursor) => Ok(Progress::Unsplit(cursor.clone().with_reading(reading)?)),
            Self::Channel { channel, snapshot } => {
                let position = match reading {
                    None => ChannelPosition::After(*snapshot),
                    Some(read) => ChannelPosition::Reading {
                        snapshot: *snapshot,
                        read,
                    },
                };
                Ok(Progress::Channel {
                    channel: *channel,
                    position,
                })
            }
        }
    }
}

struct ScanPlan {
    snapshot_id: i64,
    files: ScanFiles,
    position: ReadPosition,
    /// The data file a resumed read starts at.
    resume_at: Option<String>,
}

enum ScanStep {
    Unit(ScanPlan),
    /// Plan a whole snapshot once and read each listed channel's files, each channel from the
    /// data file it resumes at.
    SplitBootstrap {
        snapshot: SnapshotPosition,
        splits: NonZeroU32,
        channels: Vec<(u32, Option<String>)>,
    },
}

/// Read every data file of `snapshot_id`, from `resume_at` when a resumed bootstrap gives one.
pub(super) fn full_snapshot_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    snapshot_id: i64,
    resume_at: Option<String>,
) -> Result<ScanTask, ConnectorError> {
    let snapshot = table
        .metadata()
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| {
            ConnectorError::ReadError(format!(
                "[LDB-ICEBERG-SNAPSHOT-MISSING] snapshot {snapshot_id} does not exist"
            ))
        })?;
    let cursor =
        IcebergSourceCursorV1::from_snapshot(config, &table, snapshot, read_schema.schema_id())?;
    Ok(spawn_scan(
        table,
        config,
        read_schema,
        predicate,
        vec![ScanStep::Unit(ScanPlan {
            snapshot_id,
            files: ScanFiles::All,
            position: ReadPosition::Unsplit(cursor),
            resume_at,
        })],
    ))
}

/// Read the appended files of each planned snapshot in lineage order.
pub(super) fn append_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    plans: Vec<AppendSnapshotPlan>,
) -> Result<Option<ScanTask>, ConnectorError> {
    if plans.is_empty() {
        return Ok(None);
    }
    let plans = plans
        .into_iter()
        .map(|plan| {
            let cursor = IcebergSourceCursorV1::from_snapshot(
                config,
                &table,
                &plan.snapshot,
                read_schema.schema_id(),
            )?;
            Ok(ScanStep::Unit(ScanPlan {
                snapshot_id: plan.snapshot.snapshot_id(),
                files: ScanFiles::Added(plan.added_files),
                position: ReadPosition::Unsplit(cursor),
                resume_at: plan.resume_at,
            }))
        })
        .collect::<Result<Vec<_>, ConnectorError>>()?;
    Ok(Some(spawn_scan(
        table,
        config,
        read_schema,
        predicate,
        plans,
    )))
}

/// Read the files of `channels` in the whole `snapshot`, each channel from the data file it
/// resumes at.
pub(super) fn split_bootstrap_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    snapshot: SnapshotPosition,
    splits: NonZeroU32,
    channels: Vec<(u32, Option<String>)>,
) -> ScanTask {
    spawn_scan(
        table,
        config,
        read_schema,
        predicate,
        vec![ScanStep::SplitBootstrap {
            snapshot,
            splits,
            channels,
        }],
    )
}

/// Read each channel's added files of each snapshot in lineage order.
pub(super) fn split_append_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    plans: Vec<SplitAppendPlan>,
) -> Option<ScanTask> {
    let mut steps = Vec::new();
    for plan in plans {
        let snapshot = SnapshotPosition {
            snapshot_id: plan.snapshot.snapshot_id(),
            sequence_number: plan.snapshot.sequence_number(),
        };
        for append in plan.channels {
            steps.push(ScanStep::Unit(ScanPlan {
                snapshot_id: snapshot.snapshot_id,
                files: ScanFiles::Added(append.added_files),
                position: ReadPosition::Channel {
                    channel: append.channel,
                    snapshot,
                },
                resume_at: append.resume_at,
            }));
        }
    }
    if steps.is_empty() {
        return None;
    }
    Some(spawn_scan(table, config, read_schema, predicate, steps))
}

fn spawn_scan(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    steps: Vec<ScanStep>,
) -> ScanTask {
    let concurrency = config.scan_concurrency;
    let request_timeout = config.storage.request_timeout;
    let max_planned_files = config.max_planned_files;
    let metadata_limits = ManifestReadLimits::from_source(config);
    let read_schema = read_schema.clone();
    let (sender, receiver) = mpsc::channel(config.scan_channel_capacity);
    let handle = tokio::spawn(async move {
        let reader = ScanReader {
            table: &table,
            concurrency,
            split_target_bytes: split_target_bytes(&table),
            request_timeout,
            max_planned_files,
            metadata_limits,
            read_schema: &read_schema,
            sender: &sender,
        };
        for step in steps {
            let result = match step {
                ScanStep::Unit(plan) => reader.run_plan(predicate.clone(), plan).await,
                ScanStep::SplitBootstrap {
                    snapshot,
                    splits,
                    channels,
                } => {
                    reader
                        .run_split_bootstrap(predicate.clone(), snapshot, splits, channels)
                        .await
                }
            };
            if let Err(error) = result {
                let _ = sender.send(Err(error)).await;
                return;
            }
        }
    });
    ScanTask {
        receiver,
        handle,
        started_at: Instant::now(),
    }
}

/// What every step of one scan task reads with.
struct ScanReader<'a> {
    table: &'a Table,
    concurrency: usize,
    split_target_bytes: u64,
    request_timeout: Duration,
    max_planned_files: usize,
    metadata_limits: ManifestReadLimits,
    read_schema: &'a ReadSchemaBinding,
    sender: &'a mpsc::Sender<Result<ScanOutput, ConnectorError>>,
}

struct ResolvedSnapshot<'a> {
    snapshot: &'a SnapshotRef,
    schema: SchemaRef,
    projection: Arc<ReadProjection>,
}

impl ScanReader<'_> {
    fn resolve_snapshot(&self, snapshot_id: i64) -> Result<ResolvedSnapshot<'_>, ConnectorError> {
        let snapshot = self
            .table
            .metadata()
            .snapshot_by_id(snapshot_id)
            .ok_or_else(|| {
                ConnectorError::ReadError(format!(
                    "[LDB-ICEBERG-SNAPSHOT-MISSING] snapshot {snapshot_id} does not exist"
                ))
            })?;
        let snapshot_schema = snapshot.schema(self.table.metadata()).map_err(|error| {
            connector_scan_error(
                &format!("resolve Iceberg snapshot {snapshot_id} schema"),
                &error,
            )
        })?;
        let projection = self.read_schema.projection(&snapshot_schema)?;
        Ok(ResolvedSnapshot {
            snapshot,
            schema: snapshot_schema,
            projection,
        })
    }

    /// Every data file of a snapshot, planned in full.
    async fn snapshot_tasks(
        &self,
        resolved: &ResolvedSnapshot<'_>,
        predicate: Option<Predicate>,
    ) -> Result<Vec<FileScanTask>, ConnectorError> {
        let planned = full_snapshot_tasks(
            self.table,
            resolved.snapshot,
            &resolved.projection,
            predicate,
            self.concurrency,
            self.max_planned_files,
            self.metadata_limits,
            self.request_timeout,
        )
        .await?;
        tokio::time::timeout(self.request_timeout, planned.try_collect())
            .await
            .map_err(|_| scan_timeout(self.request_timeout))?
            .map_err(|error| connector_scan_error("Iceberg scan planning failed", &error))
    }

    async fn run_plan(
        &self,
        predicate: Option<Predicate>,
        plan: ScanPlan,
    ) -> Result<(), ConnectorError> {
        let ScanPlan {
            snapshot_id,
            files,
            position,
            resume_at,
        } = plan;
        // A channel with no file in a snapshot advances without binding the filter, which may
        // name a column the snapshot's schema renamed.
        if matches!(&files, ScanFiles::Added(files) if files.is_empty()) && resume_at.is_none() {
            return send(self.sender, ScanOutput::Reached(position.at(None)?)).await;
        }
        let resolved = self.resolve_snapshot(snapshot_id)?;
        let (tasks, kind) = match files {
            ScanFiles::All => (
                self.snapshot_tasks(&resolved, predicate).await?,
                ReadKind::Bootstrap,
            ),
            ScanFiles::Added(files) => (
                added_file_tasks(
                    self.table,
                    resolved.schema,
                    self.read_schema.field_ids(),
                    predicate.as_ref(),
                    files,
                )?,
                ReadKind::Append,
            ),
        };
        let files = Self::files_in_read_order(tasks, kind, &position, resume_at.as_deref())?;
        self.read(files, &position, &resolved.projection).await
    }

    /// Plan the whole snapshot once, then read each channel's files.
    async fn run_split_bootstrap(
        &self,
        predicate: Option<Predicate>,
        snapshot: SnapshotPosition,
        splits: NonZeroU32,
        channels: Vec<(u32, Option<String>)>,
    ) -> Result<(), ConnectorError> {
        let resolved = self.resolve_snapshot(snapshot.snapshot_id)?;
        let planned = self.snapshot_tasks(&resolved, predicate).await?;
        let mut by_channel: BTreeMap<u32, (Option<String>, Vec<FileScanTask>)> = channels
            .into_iter()
            .map(|(channel, resume_at)| (channel, (resume_at, Vec::new())))
            .collect();
        for task in planned {
            if let Some((_, tasks)) =
                by_channel.get_mut(&data_file_channel(task.data_file_path(), splits))
            {
                tasks.push(task);
            }
        }
        for (channel, (resume_at, tasks)) in by_channel {
            let position = ReadPosition::Channel { channel, snapshot };
            let files = Self::files_in_read_order(
                tasks,
                ReadKind::Bootstrap,
                &position,
                resume_at.as_deref(),
            )?;
            self.read(files, &position, &resolved.projection).await?;
        }
        Ok(())
    }

    /// A snapshot read's data files in read order, each paired with the position once it is
    /// emitted: before the next file, or past the read.
    fn files_in_read_order(
        tasks: Vec<FileScanTask>,
        kind: ReadKind,
        position: &ReadPosition,
        resume_at: Option<&str>,
    ) -> Result<Vec<(FileScanTask, Progress)>, ConnectorError> {
        let mut files = in_read_order(tasks, resume_at)?.into_iter().peekable();
        let mut read_order = Vec::new();
        while let Some(file) = files.next() {
            let reading = files
                .peek()
                .map(|next| kind.stopped_before(next.data_file_path()));
            read_order.push((file, position.at(reading)?));
        }
        Ok(read_order)
    }

    /// Read `files` in order, in byte-range pieces, up to `concurrency` pieces at once and each
    /// piece's batches in turn. A file's position goes on its last batch, or on its own when the
    /// file had no row.
    async fn read(
        &self,
        files: Vec<(FileScanTask, Progress)>,
        position: &ReadPosition,
        projection: &ReadProjection,
    ) -> Result<(), ConnectorError> {
        if files.is_empty() {
            return send(self.sender, ScanOutput::Reached(position.at(None)?)).await;
        }
        let file_count = files.len();
        let target = self.split_target_bytes;
        let mut unread = files
            .into_iter()
            .flat_map(|(file, reached)| split_into_pieces(file, target, reached));
        // Each read takes one piece, so this bounds only the delete files a read loads at once.
        let reader = self
            .table
            .reader_builder()
            .with_batch_size(8_192)
            .with_data_file_concurrency_limit(self.concurrency)
            .build();
        // Dropping the set when the scan ends or is aborted aborts every piece still being read.
        let mut readers = JoinSet::new();
        let mut ahead = VecDeque::with_capacity(self.concurrency);
        let (mut held, mut storage_bytes) = (None, 0);
        loop {
            while readers.try_join_next().is_some() {}
            while ahead.len() < self.concurrency {
                let Some(next) = unread.next() else {
                    break;
                };
                let (piece, reached) = next?;
                let piece = PieceRead::start(&mut readers, &reader, piece, self.request_timeout)?;
                ahead.push_back((piece, reached));
            }
            let Some((mut piece, reached)) = ahead.pop_front() else {
                break;
            };
            while let Some(batch) = piece.next_batch().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = projection.align(&batch)?;
                if let Some(batch) = held.replace(batch) {
                    let output = ScanOutput::Batch {
                        batch,
                        reached: None,
                    };
                    send(self.sender, output).await?;
                }
            }
            storage_bytes += piece.storage_bytes();
            if let Some(reached) = reached {
                let output = match held.take() {
                    Some(batch) => ScanOutput::Batch {
                        batch,
                        reached: Some(reached),
                    },
                    None => ScanOutput::Reached(reached),
                };
                send(self.sender, output).await?;
            }
        }
        send(
            self.sender,
            ScanOutput::ReadMetrics {
                files: u64::try_from(file_count).unwrap_or(u64::MAX),
                storage_bytes,
            },
        )
        .await
    }
}

async fn full_snapshot_tasks(
    table: &Table,
    snapshot: &SnapshotRef,
    projection: &ReadProjection,
    predicate: Option<Predicate>,
    concurrency: usize,
    max_planned_files: usize,
    metadata_limits: ManifestReadLimits,
    request_timeout: Duration,
) -> Result<FileScanTaskStream, ConnectorError> {
    let planning_deadline =
        crate::lakehouse::iceberg_io::checked_deadline(request_timeout, "storage.request_timeout")?;
    preflight_snapshot(table, snapshot, metadata_limits, planning_deadline).await?;
    let mut builder = table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .with_batch_size(Some(8_192))
        .with_concurrency_limit(concurrency);
    builder = builder.select(projection.columns.iter().map(String::as_str));
    if let Some(predicate) = predicate {
        builder = builder.with_filter(predicate);
    }
    let scan = builder.build().map_err(|error| {
        connector_scan_error(
            &format!(
                "[LDB-ICEBERG-SCAN-BUILD] snapshot {} scan build failed",
                snapshot.snapshot_id()
            ),
            &error,
        )
    })?;
    plan_files(&scan, max_planned_files, planning_deadline).await
}

fn added_file_tasks(
    table: &Table,
    snapshot_schema: SchemaRef,
    field_ids: &[i32],
    predicate: Option<&Predicate>,
    files: Vec<AddedDataFile>,
) -> Result<Vec<FileScanTask>, ConnectorError> {
    let bound_predicate = bind_filter(predicate, Arc::clone(&snapshot_schema))?;
    let name_mapping = table
        .metadata()
        .properties()
        .get(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
        .map(|encoded| serde_json::from_str::<NameMapping>(encoded))
        .transpose()
        .map_err(|_| {
            ConnectorError::TransactionError(
                "[LDB-ICEBERG-NAME-MAPPING-INVALID] table name mapping is invalid".into(),
            )
        })?
        .map(Arc::new);
    for added in &files {
        if table
            .metadata()
            .partition_spec_by_id(added.partition_spec_id)
            .is_none()
        {
            return Err(
                ConnectorError::TransactionError(format!(
                    "[LDB-ICEBERG-PARTITION-SPEC-MISSING] data file references missing partition spec {}",
                    added.partition_spec_id
                )),
            );
        }
    }
    let field_ids = field_ids.to_vec();
    let metadata = table.metadata_ref();
    let tasks = files.into_iter().map(move |added| {
        let file = added.data_file;
        let size = file.file_size_in_bytes();
        FileScanTask::builder()
            .with_file_size_in_bytes(size)
            .with_start(0)
            .with_length(size)
            .with_record_count(Some(file.record_count()))
            .with_data_file_path(file.file_path().to_string())
            .with_data_file_format(file.file_format())
            .with_schema(Arc::clone(&snapshot_schema))
            .with_project_field_ids(field_ids.clone())
            .with_predicate(bound_predicate.clone())
            // INVARIANT: prior deletes cannot apply to later-sequence append files, and lineage
            // admission rejects every delete-file addition after the retained cursor.
            .with_deletes(Vec::new())
            .with_partition(Some(file.partition().clone()))
            .with_partition_spec(
                metadata
                    .partition_spec_by_id(added.partition_spec_id)
                    .cloned(),
            )
            .with_name_mapping(name_mapping.clone())
            .with_case_sensitive(true)
            .build()
    });
    tasks
        .collect::<Result<_, _>>()
        .map_err(|error| connector_scan_error("Iceberg append task build failed", &error))
}

async fn send(
    sender: &mpsc::Sender<Result<ScanOutput, ConnectorError>>,
    output: ScanOutput,
) -> Result<(), ConnectorError> {
    sender
        .send(Ok(output))
        .await
        .map_err(|_| ConnectorError::Closed)
}
