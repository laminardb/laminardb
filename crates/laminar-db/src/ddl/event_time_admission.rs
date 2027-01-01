//! Admission of event-time consumers, in every mode: an interval join or a window orders its
//! input by the one event-time column that input carries.

use std::collections::BTreeSet;

use datafusion_expr::LogicalPlan;
use laminar_core::catalog::CatalogObjectKind;
use laminar_sql::translator::StreamJoinConfig;
use rustc_hash::FxHashMap;

use super::stream::PlannedStreamingQuery;
use crate::db::{catalog_manifest_replay_active, LaminarDB};
use crate::error::DbError;
use crate::exchange_plan::{closes_windows, ChangelogKind, EventTime, EventTimeOrigin};
use crate::sql_analysis::{output_column_origins, window_time_origins, Origins, ScanColumn};

impl LaminarDB {
    /// Certify that both interval-join inputs carry an event-time watermark on their time column.
    pub(super) async fn validate_interval_join_watermarks(
        &self,
        config: &StreamJoinConfig,
    ) -> Result<(), DbError> {
        for (side, input, time_column) in [
            (
                "left",
                config.left_table.as_str(),
                config.left_time_column.as_str(),
            ),
            (
                "right",
                config.right_table.as_str(),
                config.right_time_column.as_str(),
            ),
        ] {
            let carried = self.input_event_time(input).await?;
            if carried
                .as_ref()
                .is_some_and(|event_time| event_time.column == time_column)
            {
                continue;
            }
            let found = carried.map_or_else(
                || "carries no event-time column".to_string(),
                |event_time| format!("carries '{}'", event_time.column),
            );
            return Err(DbError::InvalidOperation(format!(
                "{side} interval join input '{input}' must carry an event-time watermark on '{time_column}' but {found}: a source that declares it, or an append-only stream that carries it (a projection that forwards it unchanged, an interval join, a closed window, or the output of a process function)"
            )));
        }
        Ok(())
    }

    /// A window closes on its input's watermark, so its rows have to be in the order of the event
    /// time that the watermark is declared on.
    pub(super) async fn validate_window_event_time(
        &self,
        object_name: &str,
        query_sql: &str,
        planned: &PlannedStreamingQuery,
    ) -> Result<(), DbError> {
        if let Some(window) = &planned.window_config {
            self.validate_window_stream_boundary(object_name, query_sql, &window.time_column)
                .await?;
        }
        // A checkpoint can hold such a window, because earlier releases accepted it. The start warns.
        if catalog_manifest_replay_active() {
            return Ok(());
        }
        let message = self.unwatermarked_window_message(object_name, query_sql, planned);
        let Some(message) = message.await else {
            return Ok(());
        };
        if self.has_committed_checkpoint().await? {
            return Ok(());
        }
        Err(DbError::InvalidOperation(message))
    }

    /// The message for a closing window whose time no watermark follows, or `None` when the plan
    /// does not show one. A cluster admits only windows on the event time itself.
    pub(crate) async fn unwatermarked_window_message(
        &self,
        object_name: &str,
        query_sql: &str,
        planned: &PlannedStreamingQuery,
    ) -> Option<String> {
        if self.is_cluster_runtime()
            || planned.window_config.is_none()
            || !closes_windows(planned.emit_clause.as_ref())
        {
            return None;
        }
        let event_times = self.declared_inputs().event_times;
        let ScanColumn { table, column } = self
            .unwatermarked_window_time(query_sql, &event_times)
            .await?;
        let remedy = event_times.get(&table).map_or_else(
            || "window on the event time of a stream instead".to_string(),
            |EventTime { column: event_time, .. }| {
                format!("window on '{event_time}', the event time of '{table}', or declare '{column}' as its event time")
            },
        );
        Some(format!(
            "window '{object_name}' takes its time from '{column}' of '{table}', which no watermark follows, so it can close before its rows arrive and drop them: {remedy}"
        ))
    }

    /// The column that the window of `query_sql` takes the time of some rows from, when no part of
    /// that time is an event time.
    async fn unwatermarked_window_time(
        &self,
        query_sql: &str,
        event_times: &FxHashMap<String, EventTime>,
    ) -> Option<ScanColumn> {
        let mut pending = window_time_origins(&self.logical_plan(query_sql).await?)?;
        let mut traced = BTreeSet::new();
        while let Some(mut origins) = pending.pop() {
            // Processing time reads no column either, so a time without origins is accepted.
            if origins.is_empty() {
                continue;
            }
            let has_event_time = origins.iter().any(|ScanColumn { table, column }| {
                let event_time = event_times.get(table);
                event_time.is_some_and(|event_time| event_time.column == *column)
            });
            if has_event_time || !traced.insert(origins.clone()) {
                continue;
            }
            let upstream = origins.iter().find(|ScanColumn { table, .. }| {
                !event_times.contains_key(table) && !self.is_table(table)
            });
            let Some(upstream) = upstream.map(|origin| origin.table.clone()) else {
                return origins.pop_first();
            };
            let (forwarded, others): (Origins, Origins) = origins
                .into_iter()
                .partition(|origin| origin.table == upstream);
            let forwarded = forwarded.into_iter().map(|origin| origin.column).collect();
            // `None` accepts these rows: a source without a declared watermark is no stream, and
            // its event time can still be set before the start.
            if let Some(branches) = self.stream_column_origins(&upstream, &forwarded).await {
                pending.extend(branches.iter().map(|branch| branch | &others));
            }
        }
        None
    }

    async fn stream_column_origins(
        &self,
        stream: &str,
        columns: &BTreeSet<String>,
    ) -> Option<Vec<Origins>> {
        let query_sql = {
            let manager = self.connector_manager.lock();
            manager.streams().get(stream)?.query_sql.clone()
        };
        output_column_origins(&self.logical_plan(&query_sql).await?, columns)
    }

    fn is_table(&self, name: &str) -> bool {
        matches!(
            self.catalog_namespace.lock().get(name),
            Some(CatalogObjectKind::Table | CatalogObjectKind::LookupTable)
        )
    }

    async fn logical_plan(&self, sql: &str) -> Option<LogicalPlan> {
        self.ctx.state().create_logical_plan(sql).await.ok()
    }

    /// A window over a window stream closes on that stream's frontier, which is held back only
    /// far enough for the one boundary column the stream carries. Windowing on its other
    /// boundary, or over a stream that carries none, could close a window before its rows arrive.
    async fn validate_window_stream_boundary(
        &self,
        object_name: &str,
        query_sql: &str,
        time_column: &str,
    ) -> Result<(), DbError> {
        for input in crate::sql_analysis::extract_table_references(query_sql) {
            let output = self.connector_manager.lock().process_output(&input);
            if output.is_some_and(|output| output.is_dead_letter()) {
                return Err(DbError::InvalidOperation(format!(
                    "window '{object_name}' cannot window over '{input}': dead letters are not in event-time order"
                )));
            }
            let carried = self.input_event_time(&input).await?;
            let windowed = self
                .connector_manager
                .lock()
                .streams()
                .get(&input)
                .is_some_and(|stream| stream.window_config.is_some())
                || carried.as_ref().is_some_and(|event_time| {
                    matches!(event_time.origin, EventTimeOrigin::Window(_))
                });
            if !windowed {
                continue;
            }
            match carried {
                Some(event_time) if event_time.column == time_column => {}
                Some(event_time) => {
                    return Err(DbError::InvalidOperation(format!(
                        "window '{object_name}' over window stream '{input}' must window on '{}', the event-time column '{input}' carries, not '{}'",
                        event_time.column, time_column
                    )));
                }
                None => {
                    return Err(DbError::InvalidOperation(format!(
                        "window '{object_name}' cannot window over '{input}': a session window, or a window that projects no TUMBLE or HOP boundary, carries no event-time column"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The event time an input carries for a consumer that orders by it: what a source or a process
    /// function declares, or the event time of an append-only stream.
    pub(crate) async fn input_event_time(&self, input: &str) -> Result<Option<EventTime>, DbError> {
        let declared = self.declared_inputs().event_times.remove(input);
        if declared.is_some() || self.catalog.get_source(input).is_some() {
            return Ok(declared);
        }
        let resolved = self.resolve_catalog_stream_outputs(None).await?;
        Ok(resolved
            .exchange_plan
            .stream(input)
            .filter(|stream| stream.output.changelog == ChangelogKind::AppendOnly)
            .and_then(|stream| stream.output.event_time.clone()))
    }
}
