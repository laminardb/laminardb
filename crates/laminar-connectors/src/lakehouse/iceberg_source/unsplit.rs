//! The read without `read.splits`: one cursor follows the ref's append lineage, after a
//! bootstrap of the selected snapshot when one is configured, and `read.mode = snapshot` reads
//! the selected snapshot once.

use std::time::Instant;

use iceberg::spec::SnapshotRef;
use iceberg::table::Table;

use super::cursor::{IcebergSnapshotReadV1, IcebergSourceCursorV1};
use super::{append_lineage, planner, IcebergSource};
use crate::error::ConnectorError;
use crate::lakehouse::iceberg_config::{
    IcebergReadBootstrap, IcebergReadMode, IcebergSourceConfig,
};
use crate::lakehouse::iceberg_scan::connector_scan_error;

impl IcebergSource {
    pub(super) fn selected_snapshot(
        table: &Table,
        config: &IcebergSourceConfig,
    ) -> Result<Option<SnapshotRef>, ConnectorError> {
        if let Some(snapshot_id) = config.snapshot_id {
            return table
                .metadata()
                .snapshot_by_id(snapshot_id)
                .cloned()
                .map(Some)
                .ok_or_else(|| {
                    ConnectorError::ReadError(format!(
                        "[LDB-ICEBERG-SNAPSHOT-MISSING] snapshot {snapshot_id} does not exist"
                    ))
                });
        }
        if let Some(snapshot) = table.metadata().snapshot_for_ref(&config.table_ref) {
            return Ok(Some(snapshot.clone()));
        }
        if config.table_ref == "main" && table.metadata().current_snapshot().is_none() {
            return Ok(None);
        }
        Err(ConnectorError::ReadError(format!(
            "[LDB-ICEBERG-REF-MISSING] table ref '{}' does not exist",
            config.table_ref
        )))
    }

    pub(super) fn start_initial_scan(&mut self) -> Result<(), ConnectorError> {
        let table = self.loaded_table()?.clone();
        let selected = Self::selected_snapshot(&table, &self.config)?;
        if self.read_schema.is_none() {
            let root_schema = match selected.as_ref() {
                Some(snapshot) => snapshot.schema(table.metadata()).map_err(|error| {
                    connector_scan_error("resolve retained Iceberg snapshot schema", &error)
                })?,
                None => table.current_schema_ref(),
            };
            self.bind_read_schema(&root_schema, None)?;
        }
        let Some(snapshot) = selected else {
            if self.config.read_mode == IcebergReadMode::Snapshot {
                self.bounded_snapshot_complete = true;
                return Ok(());
            }
            let cursor = IcebergSourceCursorV1::from_empty_table(
                &self.config,
                &table,
                self.read_schema()?.schema_id(),
            )?;
            return self.install_cursor(cursor);
        };
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &self.config,
            &table,
            &snapshot,
            self.read_schema()?.schema_id(),
        )?;
        if self.config.read_mode == IcebergReadMode::Append {
            append_lineage::validate_cursor_lineage(
                &table,
                &cursor,
                self.config.max_snapshots_per_poll,
            )?;
            // A bootstrap resumes at the data file it stopped before, from its first checkpoint.
            let reading = (self.config.bootstrap == IcebergReadBootstrap::Initial).then_some(
                IcebergSnapshotReadV1::Bootstrap {
                    next_data_file: None,
                },
            );
            return self.install_cursor(cursor.with_reading(reading)?);
        }
        self.set_pending_snapshots(1);
        self.scan = Some(planner::full_snapshot_task(
            table,
            &self.config,
            self.read_schema()?,
            self.filter_predicate.clone(),
            snapshot.snapshot_id(),
            None,
        )?);
        Ok(())
    }

    pub(super) async fn refresh_append(&mut self) -> Result<(), ConnectorError> {
        if let Some(last_poll) = self.last_poll_time {
            if last_poll.elapsed() < self.config.poll_interval {
                return Ok(());
            }
        }
        let poll_started = Instant::now();
        let table = self.reload_table().await?;
        let cursor = self
            .cursor
            .clone()
            .ok_or_else(|| ConnectorError::InvalidState {
                expected: "Iceberg append source with a cursor".into(),
                actual: "no cursor installed".into(),
            })?;
        cursor.validate_binding(&self.config, &table)?;
        self.scan = match &cursor.reading {
            Some(IcebergSnapshotReadV1::Bootstrap { next_data_file }) => {
                let scan = planner::full_snapshot_task(
                    table.clone(),
                    &self.config,
                    self.read_schema()?,
                    self.filter_predicate.clone(),
                    cursor.snapshot_id,
                    next_data_file.clone(),
                )?;
                self.set_pending_snapshots(1);
                Some(scan)
            }
            reading => {
                let resume_at = reading
                    .as_ref()
                    .and_then(IcebergSnapshotReadV1::next_data_file)
                    .map(str::to_string);
                let plans = self
                    .plan_within_request_timeout(|deadline| {
                        append_lineage::plan_appends(&table, &cursor, &self.config, deadline)
                    })
                    .await?;
                let files = plans.iter().map(|plan| plan.added_files.len()).sum();
                let manifests = plans.iter().map(|plan| plan.manifest_count).sum();
                self.observe_planned(files, manifests, plans.len());
                planner::append_task(
                    table.clone(),
                    &self.config,
                    self.read_schema()?,
                    self.filter_predicate.clone(),
                    plans,
                    resume_at,
                )?
            }
        };
        self.table = Some(table);
        self.last_poll_time = Some(Instant::now());
        self.metrics
            .poll_duration
            .observe(poll_started.elapsed().as_secs_f64());
        Ok(())
    }
}
