use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures_util::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReader, ScanMetrics};
use iceberg::expr::Predicate;
use iceberg::scan::{ArrowRecordBatchStream, FileScanTask, FileScanTaskStream};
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
use super::cursor::{
    cursor_error, validate_data_file_location, IcebergSnapshotReadV1, IcebergSourceCursorV1,
};
use super::read_schema::{ReadProjection, ReadSchemaBinding};
use super::split::{data_file_channel, ChannelPosition, SnapshotPosition};

/// Batches each data file reads ahead of its turn, so the next files' reads overlap the file
/// being emitted. A snapshot read holds about `read.scan.concurrency` times this many.
const READ_AHEAD_BATCHES: usize = 2;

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

/// Read the appended files of each planned snapshot in lineage order, the first from
/// `resume_at` when a resumed read gives one.
pub(super) fn append_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    plans: Vec<AppendSnapshotPlan>,
    mut resume_at: Option<String>,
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
                resume_at: resume_at.take(),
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

/// Read each channel's added files of each snapshot in lineage order. A channel in
/// `resume_at` reads its first snapshot from that data file.
pub(super) fn split_append_task(
    table: Table,
    config: &IcebergSourceConfig,
    read_schema: &ReadSchemaBinding,
    predicate: Option<Predicate>,
    plans: Vec<SplitAppendPlan>,
    mut resume_at: BTreeMap<u32, String>,
) -> Option<ScanTask> {
    let mut steps = Vec::new();
    for plan in plans {
        let snapshot = SnapshotPosition {
            snapshot_id: plan.snapshot.snapshot_id(),
            sequence_number: plan.snapshot.sequence_number(),
        };
        for (channel, files) in plan.channels {
            steps.push(ScanStep::Unit(ScanPlan {
                snapshot_id: snapshot.snapshot_id,
                files: ScanFiles::Added(files),
                position: ReadPosition::Channel { channel, snapshot },
                resume_at: resume_at.remove(&channel),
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

/// One snapshot read: its data files, whether it is a bootstrap, and whose position it advances.
struct SnapshotRead {
    tasks: Vec<FileScanTask>,
    bootstrap: bool,
    position: ReadPosition,
    resume_at: Option<String>,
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
        let resolved = self.resolve_snapshot(snapshot_id)?;
        let (tasks, bootstrap) = match files {
            ScanFiles::All => (self.snapshot_tasks(&resolved, predicate).await?, true),
            ScanFiles::Added(files) => (
                added_file_tasks(
                    self.table,
                    resolved.schema,
                    self.read_schema.field_ids(),
                    predicate.as_ref(),
                    files,
                )?,
                false,
            ),
        };
        self.read(SnapshotRead {
            tasks,
            bootstrap,
            position,
            resume_at,
            projection: resolved.projection,
        })
        .await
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
            self.read(SnapshotRead {
                tasks,
                bootstrap: true,
                position: ReadPosition::Channel { channel, snapshot },
                resume_at,
                projection: Arc::clone(&resolved.projection),
            })
            .await?;
        }
        Ok(())
    }

    /// Read the files of `read` in path order, one file after another, with up to
    /// `concurrency` files read at once. The last batch of each file carries the position before
    /// the next file, and the last file's the position past the read.
    async fn read(&self, read: SnapshotRead) -> Result<(), ConnectorError> {
        let SnapshotRead {
            tasks,
            bootstrap,
            position,
            resume_at,
            projection,
        } = read;
        let tasks = in_read_order(tasks, resume_at.as_deref())?;
        if tasks.is_empty() {
            return send(self.sender, ScanOutput::Reached(position.at(None)?)).await;
        }
        let order: Vec<String> = tasks
            .iter()
            .map(|task| task.data_file_path().to_string())
            .collect();
        let reader = self
            .table
            .reader_builder()
            .with_batch_size(8_192)
            .with_data_file_concurrency_limit(1)
            .build();
        // Dropping the set when the scan ends or is aborted aborts every file still being read.
        let mut readers = JoinSet::new();
        let mut ahead = VecDeque::with_capacity(self.concurrency);
        let mut unread = tasks.into_iter();
        let mut storage_bytes = 0;
        let mut index = 0;
        loop {
            while readers.try_join_next().is_some() {}
            while ahead.len() < self.concurrency {
                let Some(task) = unread.next() else {
                    break;
                };
                ahead.push_back(read_ahead(
                    &mut readers,
                    &reader,
                    task,
                    self.request_timeout,
                )?);
            }
            let Some(file) = ahead.pop_front() else {
                break;
            };
            index += 1;
            let reading = order.get(index).map(|next| {
                let next_data_file = next.clone();
                if bootstrap {
                    IcebergSnapshotReadV1::Bootstrap {
                        next_data_file: Some(next_data_file),
                    }
                } else {
                    IcebergSnapshotReadV1::Append { next_data_file }
                }
            });
            let reached = position.at(reading)?;
            storage_bytes += self.send_file(file, reached, &projection).await?;
        }
        send(
            self.sender,
            ScanOutput::ReadMetrics {
                files: u64::try_from(order.len()).unwrap_or(u64::MAX),
                storage_bytes,
            },
        )
        .await
    }

    /// Send the rows of `file`, its last batch carrying `reached`; returns the storage bytes the
    /// file took.
    async fn send_file(
        &self,
        mut file: DataFileRead,
        reached: Progress,
        projection: &ReadProjection,
    ) -> Result<u64, ConnectorError> {
        let mut held = None;
        while let Some(batch) = file.next_batch().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = projection.align(&batch)?;
            if let Some(batch) = held.replace(batch) {
                send(
                    self.sender,
                    ScanOutput::Batch {
                        batch,
                        reached: None,
                    },
                )
                .await?;
            }
        }
        let output = match held {
            Some(batch) => ScanOutput::Batch {
                batch,
                reached: Some(reached),
            },
            None => ScanOutput::Reached(reached),
        };
        send(self.sender, output).await?;
        Ok(file.storage.bytes_read())
    }
}

/// `tasks` in path order, from `resume_at` when a resumed read gives one. A position names a
/// file by its path, so a snapshot read that plans one file twice, or that no longer plans the
/// file a cut resumes at, fails.
pub(super) fn in_read_order(
    mut tasks: Vec<FileScanTask>,
    resume_at: Option<&str>,
) -> Result<Vec<FileScanTask>, ConnectorError> {
    tasks.sort_by(|left, right| left.data_file_path().cmp(right.data_file_path()));
    if tasks
        .windows(2)
        .any(|pair| pair[0].data_file_path() == pair[1].data_file_path())
    {
        return Err(ConnectorError::TransactionError(
            "[LDB-ICEBERG-SCAN-DUPLICATE-FILE] a snapshot read plans one data file twice".into(),
        ));
    }
    for task in &tasks {
        validate_data_file_location(task.data_file_path())?;
    }
    let Some(resume_at) = resume_at else {
        return Ok(tasks);
    };
    let first = tasks
        .binary_search_by(|task| task.data_file_path().cmp(resume_at))
        .map_err(|_| {
            cursor_error(
                "LDB-ICEBERG-CURSOR-DATA-FILE-MISSING",
                "the data file the checkpoint resumes at is not planned for its snapshot",
            )
        })?;
    tasks.drain(..first);
    Ok(tasks)
}

/// A data file read by its own task ahead of its turn, at most `READ_AHEAD_BATCHES` batches
/// ahead of the scan.
struct DataFileRead {
    /// The file's batches, then `None` once the file is read.
    batches: mpsc::Receiver<Result<Option<RecordBatch>, ConnectorError>>,
    storage: ScanMetrics,
}

impl DataFileRead {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, ConnectorError> {
        self.batches.recv().await.unwrap_or_else(|| {
            Err(ConnectorError::Internal(
                "an Iceberg data file reader stopped before the end of its file".into(),
            ))
        })
    }
}

/// Start reading `task` in a task of `readers`.
fn read_ahead(
    readers: &mut JoinSet<()>,
    reader: &ArrowReader,
    task: FileScanTask,
    timeout: Duration,
) -> Result<DataFileRead, ConnectorError> {
    let scan = reader
        .clone()
        .read(Box::pin(futures_util::stream::iter([Ok(task)])))
        .map_err(|error| connector_scan_error("Iceberg reader creation failed", &error))?;
    let storage = scan.metrics().clone();
    let mut stream = scan.stream();
    let (sender, batches) = mpsc::channel(READ_AHEAD_BATCHES);
    readers.spawn(async move {
        loop {
            let next = next_batch(&mut stream, timeout).await;
            let file_ended = !matches!(next, Ok(Some(_)));
            if sender.send(next).await.is_err() || file_ended {
                return;
            }
        }
    });
    Ok(DataFileRead { batches, storage })
}

/// The next batch of `stream`, which must make progress within `timeout`.
async fn next_batch(
    stream: &mut ArrowRecordBatchStream,
    timeout: Duration,
) -> Result<Option<RecordBatch>, ConnectorError> {
    tokio::time::timeout(timeout, stream.next())
        .await
        .map_err(|_| scan_timeout(timeout))?
        .transpose()
        .map_err(|error| connector_scan_error("Iceberg data read failed", &error))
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

fn scan_timeout(timeout: Duration) -> ConnectorError {
    ConnectorError::ReadError(format!(
        "[LDB-ICEBERG-STORAGE-TIMEOUT] Iceberg scan made no progress for {timeout:?}"
    ))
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
