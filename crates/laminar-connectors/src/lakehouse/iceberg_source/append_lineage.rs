use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroU32;

use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, ManifestContentType, ManifestStatus, Operation,
    SnapshotRef,
};
use iceberg::table::Table;

use crate::error::ConnectorError;
use crate::lakehouse::iceberg_config::IcebergSourceConfig;
use crate::lakehouse::iceberg_scan::{load_manifest, load_manifest_list, ManifestReadLimits};

use super::cursor::IcebergSourceCursorV1;
use super::split::data_file_channel;

#[derive(Debug)]
pub(super) struct AddedDataFile {
    pub data_file: DataFile,
    pub partition_spec_id: i32,
}

#[derive(Debug)]
pub(super) struct AppendSnapshotPlan {
    pub snapshot: SnapshotRef,
    pub added_files: Vec<AddedDataFile>,
    pub manifest_count: usize,
    /// The data file a resumed read of `added_files` starts at.
    pub resume_at: Option<String>,
}

pub(super) async fn plan_appends(
    table: &Table,
    cursor: &IcebergSourceCursorV1,
    config: &IcebergSourceConfig,
    deadline: tokio::time::Instant,
) -> Result<Vec<AppendSnapshotPlan>, ConnectorError> {
    let snapshots = lineage_after(table, cursor, config.max_snapshots_per_poll)?;
    let limits = ManifestReadLimits::from_source(config);
    let mut remaining_files = config.max_planned_files;
    let mut plans = Vec::with_capacity(snapshots.len());
    // A cursor inside a snapshot's appended files resumes the first snapshot planned.
    let mut resume_at = cursor.appended_files_from().map(str::to_string);
    for snapshot in snapshots {
        let (added_files, manifest_count) =
            added_files_for_snapshot(table, &snapshot, remaining_files, limits, deadline).await?;
        remaining_files = remaining_files
            .checked_sub(added_files.len())
            .ok_or_else(file_limit_error)?;
        plans.push(AppendSnapshotPlan {
            snapshot,
            added_files,
            manifest_count,
            resume_at: resume_at.take(),
        });
    }
    Ok(plans)
}

/// One snapshot of a split source's append lineage: the added files of each owned channel that
/// has not read this snapshot yet.
#[derive(Debug)]
pub(super) struct SplitAppendPlan {
    pub snapshot: SnapshotRef,
    pub channels: Vec<ChannelAppend>,
    pub manifest_count: usize,
}

/// One channel's added files of a snapshot.
#[derive(Debug)]
pub(super) struct ChannelAppend {
    pub channel: u32,
    pub added_files: Vec<AddedDataFile>,
    /// The data file a resumed read of `added_files` starts at.
    pub resume_at: Option<String>,
}

/// Plan the appends after every channel's cursor. Every channel follows the same ref, so each
/// one's lineage is a suffix of the longest, and one manifest pass serves all of them. A channel
/// with no added file in a snapshot still gets that snapshot, so every channel advances.
pub(super) async fn plan_split_appends(
    table: &Table,
    cursors: &BTreeMap<u32, IcebergSourceCursorV1>,
    splits: NonZeroU32,
    config: &IcebergSourceConfig,
    deadline: tokio::time::Instant,
) -> Result<Vec<SplitAppendPlan>, ConnectorError> {
    let lineages = cursors
        .iter()
        .map(|(channel, cursor)| {
            lineage_after(table, cursor, config.max_snapshots_per_poll)
                .map(|lineage| (*channel, lineage))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(base) = lineages
        .iter()
        .map(|(_, lineage)| lineage)
        .max_by_key(|lineage| lineage.len())
        .cloned()
    else {
        return Ok(Vec::new());
    };
    let first_unread_index: BTreeMap<u32, usize> = lineages
        .iter()
        .map(|(channel, lineage)| {
            let first = base.len() - lineage.len();
            let suffix = base[first..].iter().map(|snapshot| snapshot.snapshot_id());
            if suffix.ne(lineage.iter().map(|snapshot| snapshot.snapshot_id())) {
                return Err(ConnectorError::ConfigurationError(
                    "[LDB-ICEBERG-CURSOR-DIVERGED] split channel cursors are not on one lineage"
                        .into(),
                ));
            }
            Ok((*channel, first))
        })
        .collect::<Result<_, _>>()?;
    let limits = ManifestReadLimits::from_source(config);
    let mut remaining_files = config.max_planned_files;
    let mut plans = Vec::with_capacity(base.len());
    for (index, snapshot) in base.into_iter().enumerate() {
        let (added_files, manifest_count) =
            added_files_for_snapshot(table, &snapshot, remaining_files, limits, deadline).await?;
        remaining_files = remaining_files
            .checked_sub(added_files.len())
            .ok_or_else(file_limit_error)?;
        let mut channels: BTreeMap<u32, Vec<AddedDataFile>> = first_unread_index
            .iter()
            .filter(|(_, first_unread)| index >= **first_unread)
            .map(|(channel, _)| (*channel, Vec::new()))
            .collect();
        for added in added_files {
            if let Some(files) =
                channels.get_mut(&data_file_channel(added.data_file.file_path(), splits))
            {
                files.push(added);
            }
        }
        // A channel's first snapshot is the one its cursor may be inside.
        let channels = channels
            .into_iter()
            .map(|(channel, added_files)| ChannelAppend {
                channel,
                added_files,
                resume_at: (first_unread_index[&channel] == index)
                    .then(|| cursors[&channel].appended_files_from().map(str::to_string))
                    .flatten(),
            })
            .collect();
        plans.push(SplitAppendPlan {
            snapshot,
            channels,
            manifest_count,
        });
    }
    Ok(plans)
}

pub(super) fn validate_cursor_lineage(
    table: &Table,
    cursor: &IcebergSourceCursorV1,
    max_snapshots: usize,
) -> Result<(), ConnectorError> {
    lineage_after(table, cursor, max_snapshots).map(|_| ())
}

fn lineage_after(
    table: &Table,
    cursor: &IcebergSourceCursorV1,
    max_snapshots: usize,
) -> Result<Vec<SnapshotRef>, ConnectorError> {
    let metadata = table.metadata();
    if !cursor.is_empty_table() && metadata.snapshot_by_id(cursor.snapshot_id).is_none() {
        return Err(ConnectorError::ConfigurationError(
            "[LDB-ICEBERG-CURSOR-EXPIRED] checkpoint snapshot is absent from retained table history"
                .into(),
        ));
    }
    let Some(mut snapshot) = metadata.snapshot_for_ref(&cursor.table_ref).cloned() else {
        if cursor.is_empty_table()
            && cursor.table_ref == "main"
            && metadata.current_snapshot().is_none()
            && table.metadata_location() == Some(cursor.metadata_location.as_str())
        {
            return Ok(Vec::new());
        }
        return Err(ConnectorError::ConfigurationError(format!(
            "[LDB-ICEBERG-CURSOR-REF-MISSING] table ref '{}' no longer exists",
            cursor.table_ref
        )));
    };
    let mut reverse_lineage = Vec::new();
    let mut visited = HashSet::new();
    while cursor.is_empty_table() || snapshot.snapshot_id() != cursor.snapshot_id {
        if reverse_lineage.len() == max_snapshots {
            return Err(snapshot_limit_error());
        }
        if !visited.insert(snapshot.snapshot_id()) {
            return Err(ConnectorError::TransactionError(
                "[LDB-ICEBERG-APPEND-LINEAGE-CYCLE] snapshot ancestry contains a cycle".into(),
            ));
        }
        reverse_lineage.push(snapshot.clone());
        let Some(parent_id) = snapshot.parent_snapshot_id() else {
            if cursor.is_empty_table() {
                break;
            }
            return Err(ConnectorError::ConfigurationError(
                "[LDB-ICEBERG-CURSOR-DIVERGED] checkpoint snapshot is not an ancestor of the configured ref"
                    .into(),
            ));
        };
        let parent = metadata.snapshot_by_id(parent_id).cloned().ok_or_else(|| {
            ConnectorError::ConfigurationError(
                "[LDB-ICEBERG-CURSOR-EXPIRED] snapshot history needed for resume has expired"
                    .into(),
            )
        })?;
        validate_snapshot_sequence(metadata.format_version(), &snapshot, &parent)?;
        snapshot = parent;
    }
    // A cursor inside its snapshot's appended files reads that snapshot first.
    if cursor.appended_files_from().is_some() {
        if reverse_lineage.len() == max_snapshots {
            return Err(snapshot_limit_error());
        }
        reverse_lineage.push(snapshot);
    }
    if cursor.is_empty_table() {
        validate_empty_origin(table, cursor, &reverse_lineage)?;
    }
    reverse_lineage.reverse();
    Ok(reverse_lineage)
}

fn validate_empty_origin(
    table: &Table,
    cursor: &IcebergSourceCursorV1,
    reverse_lineage: &[SnapshotRef],
) -> Result<(), ConnectorError> {
    let metadata = table.metadata();
    let complete_main_history = metadata.history().len() == reverse_lineage.len()
        && metadata
            .history()
            .iter()
            .zip(reverse_lineage.iter().rev())
            .all(|(history, snapshot)| history.snapshot_id == snapshot.snapshot_id());
    if !complete_main_history {
        return Err(ConnectorError::ConfigurationError(
            "[LDB-ICEBERG-CURSOR-DIVERGED] current main snapshot history diverged after the empty-table cursor"
                .into(),
        ));
    }
    let retained_metadata = table
        .metadata_location()
        .is_some_and(|location| location == cursor.metadata_location.as_str())
        || metadata
            .metadata_log()
            .iter()
            .any(|entry| entry.metadata_file == cursor.metadata_location.as_str());
    if retained_metadata {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(
        "[LDB-ICEBERG-CURSOR-EXPIRED] metadata and snapshot history needed for the empty-table cursor have expired"
            .into(),
    ))
}

async fn added_files_for_snapshot(
    table: &Table,
    snapshot: &SnapshotRef,
    max_files: usize,
    limits: ManifestReadLimits,
    deadline: tokio::time::Instant,
) -> Result<(Vec<AddedDataFile>, usize), ConnectorError> {
    if snapshot.summary().operation != Operation::Append {
        return Err(non_append_error(
            snapshot.snapshot_id(),
            snapshot.summary().operation.as_str(),
        ));
    }

    let manifest_list = load_manifest_list(table, snapshot, limits, deadline).await?;
    let mut paths = HashSet::new();
    let mut files = Vec::new();
    for manifest_file in manifest_list.entries() {
        if manifest_file.added_snapshot_id != snapshot.snapshot_id()
            && !manifest_file.has_deleted_files()
        {
            continue;
        }
        if manifest_file.content == ManifestContentType::Deletes
            && manifest_file.added_snapshot_id == snapshot.snapshot_id()
            && manifest_file.has_added_files()
        {
            return Err(non_append_error(
                snapshot.snapshot_id(),
                "delete-file addition",
            ));
        }
        let manifest = load_manifest(table, manifest_file, limits, deadline).await?;
        for entry in manifest.entries() {
            if entry.snapshot_id() != Some(snapshot.snapshot_id()) {
                continue;
            }
            match entry.status() {
                ManifestStatus::Added if entry.content_type() == DataContentType::Data => {
                    validate_added_data_sequence(snapshot, entry.sequence_number())?;
                    if !paths.insert(entry.file_path().to_string()) {
                        return Err(ConnectorError::TransactionError(
                            "[LDB-ICEBERG-APPEND-DUPLICATE-FILE] append snapshot adds the same data-file path more than once"
                                .into(),
                        ));
                    }
                    files.push(AddedDataFile {
                        data_file: entry.data_file().clone(),
                        partition_spec_id: manifest_file.partition_spec_id,
                    });
                    if files.len() > max_files {
                        return Err(file_limit_error());
                    }
                }
                ManifestStatus::Added => {
                    return Err(non_append_error(
                        snapshot.snapshot_id(),
                        "delete-file addition",
                    ));
                }
                ManifestStatus::Deleted => {
                    return Err(non_append_error(
                        snapshot.snapshot_id(),
                        "data-file removal",
                    ));
                }
                ManifestStatus::Existing => {}
            }
        }
    }
    Ok((files, manifest_list.entries().len()))
}

fn validate_snapshot_sequence(
    format_version: FormatVersion,
    child: &SnapshotRef,
    parent: &SnapshotRef,
) -> Result<(), ConnectorError> {
    if format_version == FormatVersion::V1 || parent.sequence_number() < child.sequence_number() {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(
        "[LDB-ICEBERG-APPEND-SEQUENCE-ORDER] append snapshot ancestry is not strictly sequence-monotonic"
            .into(),
    ))
}

fn validate_added_data_sequence(
    snapshot: &SnapshotRef,
    data_sequence_number: Option<i64>,
) -> Result<(), ConnectorError> {
    if data_sequence_number == Some(snapshot.sequence_number()) {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(format!(
        "[LDB-ICEBERG-APPEND-DATA-SEQUENCE] snapshot {} adds a data file with a preserved or invalid data sequence; append mode cannot omit delete reconciliation",
        snapshot.snapshot_id()
    )))
}

fn non_append_error(snapshot_id: i64, operation: &str) -> ConnectorError {
    ConnectorError::ConfigurationError(format!(
        "[LDB-ICEBERG-APPEND-NON-APPEND] snapshot {snapshot_id} contains {operation}; append mode cannot represent it"
    ))
}

fn snapshot_limit_error() -> ConnectorError {
    ConnectorError::ConfigurationError(
        "[LDB-ICEBERG-APPEND-SNAPSHOT-LIMIT] lineage exceeded read.max.snapshots.per.poll".into(),
    )
}

fn file_limit_error() -> ConnectorError {
    ConnectorError::ConfigurationError(
        "[LDB-ICEBERG-APPEND-FILE-LIMIT] append planning exceeded read.max.planned.files".into(),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use iceberg::spec::{
        DataFileBuilder, DataFileFormat, ManifestListWriter, ManifestWriterBuilder, Operation,
        Snapshot, SnapshotReference, SnapshotRetention, Struct, Summary,
    };

    use crate::config::ConnectorConfig;
    use crate::lakehouse::iceberg::test_support::{
        append_rows, create_test_table, create_test_table_with_format,
    };
    use crate::lakehouse::iceberg_config::{IcebergReadMode, IcebergSourceConfig};

    use super::*;

    fn source_config(
        fixture: &crate::lakehouse::iceberg::test_support::TestTable,
    ) -> IcebergSourceConfig {
        let mut config = ConnectorConfig::new("iceberg");
        config.set("catalog.uri", fixture.config.catalog.catalog_uri.clone());
        config.set(
            "catalog.warehouse",
            fixture.config.catalog.warehouse.clone(),
        );
        config.set("namespace", "test");
        config.set("table.name", "events");
        config.set("storage.type", "fs");
        config.set("read.mode", "append");
        IcebergSourceConfig::from_config(&config).unwrap()
    }

    fn table_with_metadata(table: &Table, metadata: iceberg::spec::TableMetadata) -> Table {
        let mut builder = Table::builder()
            .identifier(table.identifier().clone())
            .metadata(metadata)
            .file_io(table.file_io().clone())
            .runtime(iceberg::Runtime::try_current().unwrap());
        if let Some(location) = table.metadata_location() {
            builder = builder.metadata_location(location);
        }
        builder.build().unwrap()
    }

    fn branch(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference {
            snapshot_id,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        }
    }

    async fn plan(
        table: &Table,
        cursor: &IcebergSourceCursorV1,
        config: &IcebergSourceConfig,
    ) -> Result<Vec<AppendSnapshotPlan>, ConnectorError> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        plan_appends(table, cursor, config, deadline).await
    }

    async fn append_with_preserved_data_sequence(table: &Table) -> Table {
        let parent = table.metadata().current_snapshot().unwrap();
        let snapshot_id = parent.snapshot_id() ^ 1;
        let sequence_number = parent.sequence_number() + 1;
        let manifest_path = format!(
            "{}/metadata/preserved-sequence-{snapshot_id}.avro",
            table.metadata().location()
        );
        let mut manifest_writer = ManifestWriterBuilder::new(
            table.file_io().new_output(&manifest_path).unwrap(),
            Some(snapshot_id),
            table.current_schema_ref(),
            table.metadata().default_partition_spec().as_ref().clone(),
        )
        .build_v2_data();
        manifest_writer
            .add_file(
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(format!(
                        "{}/data/preserved-sequence-{snapshot_id}.parquet",
                        table.metadata().location()
                    ))
                    .file_format(DataFileFormat::Parquet)
                    .partition(Struct::empty())
                    .record_count(1)
                    .file_size_in_bytes(1)
                    .partition_spec_id(table.metadata().default_partition_spec_id())
                    .build()
                    .unwrap(),
                parent.sequence_number(),
            )
            .unwrap();
        let manifest = manifest_writer.write_manifest_file().await.unwrap();
        let inherited = table.manifest_list_reader(parent).load().await.unwrap();
        let manifest_list_path = format!(
            "{}/metadata/preserved-sequence-list-{snapshot_id}.avro",
            table.metadata().location()
        );
        let mut list_writer = ManifestListWriter::v2(
            table
                .file_io()
                .new_output(&manifest_list_path)
                .unwrap()
                .writer()
                .await
                .unwrap(),
            snapshot_id,
            Some(parent.snapshot_id()),
            sequence_number,
        );
        list_writer
            .add_manifests(
                inherited
                    .entries()
                    .iter()
                    .cloned()
                    .chain(std::iter::once(manifest)),
            )
            .unwrap();
        list_writer.close().await.unwrap();

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(Some(parent.snapshot_id()))
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(parent.timestamp_ms() + 1)
            .with_manifest_list(manifest_list_path)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(table.metadata().current_schema_id())
            .build();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_branch_snapshot(snapshot, "main")
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table_with_metadata(table, metadata)
    }

    #[tokio::test]
    async fn traverses_every_append_in_lineage_order_without_bootstrap_files() {
        let fixture = create_test_table(false).await;
        let (first, first_paths) =
            append_rows(&fixture, &fixture.table, 1, &[(1, Some("a"))]).await;
        let config = source_config(&fixture);
        assert_eq!(config.read_mode, IcebergReadMode::Append);
        let first_snapshot = first.metadata().current_snapshot().unwrap().clone();
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &first,
            &first_snapshot,
            first.metadata().current_schema_id(),
        )
        .unwrap();
        let (second, second_paths) = append_rows(&fixture, &first, 2, &[(2, Some("b"))]).await;
        let second_id = second.metadata().current_snapshot_id().unwrap();
        let (third, third_paths) = append_rows(&fixture, &second, 3, &[(3, Some("c"))]).await;
        let third_id = third.metadata().current_snapshot_id().unwrap();

        let plans = plan(&third, &cursor, &config).await.unwrap();
        assert_eq!(
            plans
                .iter()
                .map(|plan| plan.snapshot.snapshot_id())
                .collect::<Vec<_>>(),
            vec![second_id, third_id]
        );
        let planned_paths = |plan: &AppendSnapshotPlan| {
            plan.added_files
                .iter()
                .map(|file| file.data_file.file_path().to_string())
                .collect::<HashSet<_>>()
        };
        assert_eq!(
            planned_paths(&plans[0]),
            second_paths.into_iter().collect::<HashSet<_>>()
        );
        assert_eq!(
            planned_paths(&plans[1]),
            third_paths.into_iter().collect::<HashSet<_>>()
        );
        assert!(plans.iter().all(|plan| plan.manifest_count > 0));
        let first_paths = first_paths.into_iter().collect::<HashSet<_>>();
        assert!(plans
            .iter()
            .all(|plan| planned_paths(plan).is_disjoint(&first_paths)));
        let current = IcebergSourceCursorV1::from_snapshot(
            &config,
            &third,
            third.metadata().current_snapshot().unwrap(),
            third.metadata().current_schema_id(),
        )
        .unwrap();
        assert!(plan(&third, &current, &config).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn format_v1_zero_sequences_remain_replayable() {
        let fixture = create_test_table_with_format(false, FormatVersion::V1).await;
        let (first, _) = append_rows(&fixture, &fixture.table, 1, &[(1, None)]).await;
        let config = source_config(&fixture);
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &first,
            first.metadata().current_snapshot().unwrap(),
            first.metadata().current_schema_id(),
        )
        .unwrap();
        let (second, _) = append_rows(&fixture, &first, 2, &[(2, None)]).await;
        assert_eq!(plan(&second, &cursor, &config).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn empty_cursor_requires_retained_origin_evidence() {
        let fixture = create_test_table(false).await;
        let config = source_config(&fixture);
        let cursor = IcebergSourceCursorV1::from_empty_table(
            &config,
            &fixture.table,
            fixture.table.metadata().current_schema_id(),
        )
        .unwrap();
        let (first, _) = append_rows(&fixture, &fixture.table, 1, &[(1, None)]).await;
        assert_eq!(plan(&first, &cursor, &config).await.unwrap().len(), 1);

        let mut unprovable = cursor;
        unprovable.metadata_location = "memory:///expired/metadata.json".into();
        let error = plan(&first, &unprovable, &config).await.unwrap_err();
        assert!(error.to_string().contains("LDB-ICEBERG-CURSOR-EXPIRED"));

        let cursor = IcebergSourceCursorV1::from_empty_table(
            &config,
            &fixture.table,
            fixture.table.metadata().current_schema_id(),
        )
        .unwrap();
        let first_snapshot_id = first.metadata().current_snapshot_id().unwrap();
        let (second, _) = append_rows(&fixture, &first, 2, &[(2, None)]).await;
        let metadata = second
            .metadata()
            .clone()
            .into_builder(None)
            .set_ref("main", branch(first_snapshot_id))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let rewound = table_with_metadata(&second, metadata);
        let error = plan(&rewound, &cursor, &config).await.unwrap_err();
        assert!(error.to_string().contains("LDB-ICEBERG-CURSOR-DIVERGED"));
    }

    #[tokio::test]
    async fn preserved_data_sequence_requires_delete_reconciliation() {
        let fixture = create_test_table(false).await;
        let (first, _) = append_rows(&fixture, &fixture.table, 1, &[(1, None)]).await;
        let config = source_config(&fixture);
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &first,
            first.metadata().current_snapshot().unwrap(),
            first.metadata().current_schema_id(),
        )
        .unwrap();
        let invalid = append_with_preserved_data_sequence(&first).await;
        let error = plan(&invalid, &cursor, &config).await.unwrap_err();
        assert!(error
            .to_string()
            .contains("LDB-ICEBERG-APPEND-DATA-SEQUENCE"));
        assert!(!error.is_transient());
    }

    #[test]
    fn non_monotonic_snapshot_sequences_fail_closed() {
        let parent = Arc::new(
            Snapshot::builder()
                .with_snapshot_id(1)
                .with_sequence_number(2)
                .with_timestamp_ms(1)
                .with_manifest_list("memory:///parent-list.avro")
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .with_schema_id(0)
                .build(),
        );
        let child = Arc::new(
            Snapshot::builder()
                .with_snapshot_id(2)
                .with_parent_snapshot_id(Some(parent.snapshot_id()))
                .with_sequence_number(2)
                .with_timestamp_ms(2)
                .with_manifest_list("memory:///child-list.avro")
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .with_schema_id(0)
                .build(),
        );
        let error = validate_snapshot_sequence(FormatVersion::V2, &child, &parent).unwrap_err();
        assert!(error.to_string().contains("APPEND-SEQUENCE-ORDER"));
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn expired_divergent_and_overwrite_cursors_fail_closed() {
        let fixture = create_test_table(false).await;
        let (first, _) = append_rows(&fixture, &fixture.table, 1, &[(1, None)]).await;
        let (second, _) = append_rows(&fixture, &first, 2, &[(2, None)]).await;
        let config = source_config(&fixture);
        let first_snapshot = first.metadata().current_snapshot().unwrap().clone();
        let second_snapshot = second.metadata().current_snapshot().unwrap().clone();
        let first_cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &second,
            &first_snapshot,
            second.metadata().current_schema_id(),
        )
        .unwrap();
        let second_cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &second,
            &second_snapshot,
            second.metadata().current_schema_id(),
        )
        .unwrap();

        let mut expired = first_cursor.clone();
        expired.snapshot_id = i64::MAX;
        let error = validate_cursor_lineage(&second, &expired, 10).unwrap_err();
        assert!(error.to_string().contains("CURSOR-EXPIRED"));
        assert!(!error.is_transient());

        let metadata = second
            .metadata()
            .clone()
            .into_builder(None)
            .set_ref("main", branch(first_snapshot.snapshot_id()))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let divergent = table_with_metadata(&second, metadata);
        let error = validate_cursor_lineage(&divergent, &second_cursor, 10).unwrap_err();
        assert!(error.to_string().contains("CURSOR-DIVERGED"));
        assert!(!error.is_transient());

        let overwrite = Snapshot::builder()
            .with_snapshot_id(second_snapshot.snapshot_id() + 1)
            .with_parent_snapshot_id(Some(second_snapshot.snapshot_id()))
            .with_sequence_number(second_snapshot.sequence_number() + 1)
            .with_timestamp_ms(second_snapshot.timestamp_ms() + 1)
            .with_manifest_list("memory:///unused-overwrite-manifest-list.avro")
            .with_summary(Summary {
                operation: Operation::Overwrite,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(second.metadata().current_schema_id())
            .build();
        let metadata = second
            .metadata()
            .clone()
            .into_builder(None)
            .set_branch_snapshot(overwrite, "main")
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let overwrite_table = table_with_metadata(&second, metadata);
        let error = plan(&overwrite_table, &second_cursor, &config)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("APPEND-NON-APPEND"));
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn lineage_and_file_limits_are_stable_errors() {
        let fixture = create_test_table(false).await;
        let (first, _) = append_rows(&fixture, &fixture.table, 1, &[(1, None)]).await;
        let config = source_config(&fixture);
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &first,
            first.metadata().current_snapshot().unwrap(),
            first.metadata().current_schema_id(),
        )
        .unwrap();
        let (second, _) = append_rows(&fixture, &first, 2, &[(2, None)]).await;
        let (third, _) = append_rows(&fixture, &second, 3, &[(3, None)]).await;
        let mut snapshot_limited = config.clone();
        snapshot_limited.max_snapshots_per_poll = 1;
        let error = plan(&third, &cursor, &snapshot_limited).await.unwrap_err();
        assert!(error.to_string().contains("SNAPSHOT-LIMIT"));
        assert!(!error.is_transient());
        let mut file_limited = config;
        file_limited.max_planned_files = 1;
        let error = plan(&third, &cursor, &file_limited).await.unwrap_err();
        assert!(error.to_string().contains("FILE-LIMIT"));
        assert!(!error.is_transient());
    }
}
