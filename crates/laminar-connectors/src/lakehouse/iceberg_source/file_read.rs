//! The data files of one snapshot read, in the order and pieces the read takes them: path order,
//! each file in byte ranges of whole row groups, each range read by its own task ahead of its turn.

use std::time::Duration;

use arrow_array::RecordBatch;
use futures_util::StreamExt;
use iceberg::arrow::{ArrowReader, ScanMetrics};
use iceberg::scan::{ArrowRecordBatchStream, FileScanTask};
use iceberg::table::Table;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::error::ConnectorError;
use crate::lakehouse::iceberg_scan::connector_scan_error;

use super::cursor::{cursor_error, validate_data_file_location};

/// Batches each piece reads ahead of its turn. A snapshot read holds about
/// `read.scan.concurrency` times this many.
const READ_AHEAD_BATCHES: usize = 2;
const SPLIT_TARGET_PROPERTY: &str = "read.split.target-size";
/// Iceberg's default `read.split.target-size`, and its default Parquet row group size.
const DEFAULT_SPLIT_TARGET_BYTES: u64 = 128 * 1024 * 1024;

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

/// The bytes of a data file one piece covers: the table's `read.split.target-size`.
pub(super) fn split_target_bytes(table: &Table) -> u64 {
    table
        .metadata()
        .properties()
        .get(SPLIT_TARGET_PROPERTY)
        .and_then(|bytes| bytes.parse().ok())
        .filter(|bytes| *bytes > 0)
        .unwrap_or(DEFAULT_SPLIT_TARGET_BYTES)
}

/// `task` in pieces of at most `target` bytes, so the row groups of one large file are fetched
/// in parallel. A piece reads the row groups whose midpoint lies in its range, so the pieces
/// read each row group of the file once, in file order.
pub(super) fn split_into_pieces(
    task: FileScanTask,
    target: u64,
) -> Result<Vec<FileScanTask>, ConnectorError> {
    let size = task.file_size_in_bytes();
    if size <= target {
        return Ok(vec![task]);
    }
    let mut pieces = Vec::new();
    let mut start = 0;
    while start < size {
        let length = target.min(size - start);
        pieces.push(byte_range(&task, start, length)?);
        start += length;
    }
    Ok(pieces)
}

/// `task` narrowed to `start..start + length`. It copies every field, so a field the vendored
/// fork gains must be copied here too.
fn byte_range(
    task: &FileScanTask,
    start: u64,
    length: u64,
) -> Result<FileScanTask, ConnectorError> {
    FileScanTask::builder()
        .with_file_size_in_bytes(task.file_size_in_bytes())
        .with_start(start)
        .with_length(length)
        .with_record_count(task.record_count())
        .with_first_row_id(task.first_row_id())
        .with_data_sequence_number(task.data_sequence_number())
        .with_data_file_path(task.data_file_path().to_string())
        .with_data_file_format(task.data_file_format())
        .with_schema(task.schema_ref())
        .with_project_field_ids(task.project_field_ids().to_vec())
        .with_predicate(task.predicate().cloned())
        .with_deletes(task.deletes().to_vec())
        .with_partition(task.partition().cloned())
        .with_partition_spec(task.partition_spec().cloned())
        .with_name_mapping(task.name_mapping().cloned())
        .with_unified_partition_type(task.unified_partition_type().cloned())
        .with_case_sensitive(task.case_sensitive())
        .with_key_metadata(task.key_metadata().map(Box::from))
        .build()
        .map_err(|error| connector_scan_error("Iceberg data file split failed", &error))
}

/// A piece of a data file read by its own task ahead of its turn, at most `READ_AHEAD_BATCHES`
/// batches ahead of the scan.
pub(super) struct PieceRead {
    /// The piece's batches, then `None` once the piece is read.
    batches: mpsc::Receiver<Result<Option<RecordBatch>, ConnectorError>>,
    storage: ScanMetrics,
}

impl PieceRead {
    /// Start reading `piece` in a task of `readers`.
    pub fn start(
        readers: &mut JoinSet<()>,
        reader: &ArrowReader,
        piece: FileScanTask,
        timeout: Duration,
    ) -> Result<Self, ConnectorError> {
        let scan = reader
            .clone()
            .read(Box::pin(futures_util::stream::iter([Ok(piece)])))
            .map_err(|error| connector_scan_error("Iceberg reader creation failed", &error))?;
        let storage = scan.metrics().clone();
        let mut stream = scan.stream();
        let (sender, batches) = mpsc::channel(READ_AHEAD_BATCHES);
        readers.spawn(async move {
            loop {
                let next = next_batch(&mut stream, timeout).await;
                let piece_ended = !matches!(next, Ok(Some(_)));
                if sender.send(next).await.is_err() || piece_ended {
                    return;
                }
            }
        });
        Ok(Self { batches, storage })
    }

    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>, ConnectorError> {
        self.batches.recv().await.unwrap_or_else(|| {
            Err(ConnectorError::Internal(
                "an Iceberg data file reader stopped before the end of its file".into(),
            ))
        })
    }

    pub fn storage_bytes(&self) -> u64 {
        self.storage.bytes_read()
    }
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

pub(super) fn scan_timeout(timeout: Duration) -> ConnectorError {
    ConnectorError::ReadError(format!(
        "[LDB-ICEBERG-STORAGE-TIMEOUT] Iceberg scan made no progress for {timeout:?}"
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn pieces_cover_a_large_file_once_in_order() {
        use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
        use std::sync::Arc;

        let schema = Schema::builder()
            .with_fields(vec![NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )
            .into()])
            .build()
            .unwrap();
        let task = |size| {
            iceberg::scan::FileScanTask::builder()
                .with_file_size_in_bytes(size)
                .with_start(0)
                .with_length(size)
                .with_data_file_path("s3://wh/t/data/a.parquet".to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(Arc::new(schema.clone()))
                .with_project_field_ids(vec![1])
                .with_case_sensitive(true)
                .build()
                .unwrap()
        };
        let ranges = |size, target| {
            super::split_into_pieces(task(size), target)
                .unwrap()
                .iter()
                .map(|piece| (piece.start(), piece.length()))
                .collect::<Vec<_>>()
        };
        assert_eq!(ranges(100, 100), [(0, 100)]);
        assert_eq!(ranges(250, 100), [(0, 100), (100, 100), (200, 50)]);
        let whole = super::split_into_pieces(task(250), 100).unwrap();
        assert!(whole
            .iter()
            .all(|piece| piece.data_file_path() == "s3://wh/t/data/a.parquet"
                && piece.file_size_in_bytes() == 250));
    }
}
