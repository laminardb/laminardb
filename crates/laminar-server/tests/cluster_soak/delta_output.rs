//! The ids an exactly-once leg committed to its Delta output on S3, counted against the ids the
//! leg's input holds.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Int64Array;

use super::{wait_until, DeltaSoakStorage};

/// Reads one integer id column of a Delta table.
pub(super) struct DeltaOutput {
    table_uri: String,
    column: &'static str,
    options: HashMap<String, String>,
    runtime: tokio::runtime::Runtime,
}

impl DeltaOutput {
    pub fn new(table_uri: String, column: &'static str, storage: &DeltaSoakStorage) -> Self {
        Self {
            table_uri,
            column,
            options: storage.options(),
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Delta reader runtime"),
        }
    }

    /// Require no id twice and none outside `0..rows` after `round`, with `rows` read once the scan
    /// has returned, so it covers every id the scan saw.
    pub fn assert_round_once(
        &self,
        round: impl std::fmt::Display,
        rows: impl FnOnce() -> u64,
    ) -> Seen {
        let seen = self
            .counts(rows)
            .unwrap_or_else(|error| panic!("read the Delta output after {round}: {error}"));
        seen.assert_no_duplicates();
        seen
    }

    /// Wait until the table holds every id of `0..rows` once, never one twice, running `live`
    /// before each read.
    pub fn wait_for_each_once(&self, rows: u64, deadline: Duration, mut live: impl FnMut()) {
        let mut seen = None;
        let complete = wait_until(deadline, || {
            live();
            seen = self.counts(|| rows).ok();
            seen.as_ref().is_some_and(|seen| {
                seen.assert_no_duplicates();
                seen.distinct == rows
            })
        });
        let seen = seen.expect("the Delta output was never read");
        assert!(
            complete,
            "Delta holds {} of the {rows} input ids once, first missing {:?}",
            seen.distinct, seen.first_missing
        );
    }

    fn counts(&self, rows: impl FnOnce() -> u64) -> Result<Seen, String> {
        let ids = self.ids()?;
        Seen::count(rows(), ids)
    }

    /// Every committed id, as often as the table holds it.
    fn ids(&self) -> Result<Vec<i64>, String> {
        let sql = format!("SELECT CAST({} AS BIGINT) FROM t", self.column);
        let rows = self.runtime.block_on(query_table::<1>(
            &self.table_uri,
            self.options.clone(),
            &sql,
        ))?;
        Ok(rows.into_iter().map(|[id]| id).collect())
    }
}

pub(super) async fn open_table(
    uri: &str,
    options: HashMap<String, String>,
) -> Result<deltalake::DeltaTable, String> {
    let location = deltalake::ensure_table_uri(uri)
        .map_err(|error| format!("invalid Delta table URI: {error}"))?;
    deltalake::open_table_with_storage_options(location, options)
        .await
        .map_err(|error| format!("open {uri}: {error}"))
}

/// The BIGINT rows that `sql` returns over the current snapshot of the Delta table at `uri`,
/// registered as `t`.
pub(super) async fn query_table<const N: usize>(
    uri: &str,
    options: HashMap<String, String>,
    sql: &str,
) -> Result<Vec<[i64; N]>, String> {
    let table = open_table(uri, options).await?;
    let context = deltalake::datafusion::prelude::SessionContext::new();
    table
        .update_datafusion_session(&context.state())
        .map_err(|error| format!("register the Delta object store: {error}"))?;
    let provider = table
        .table_provider()
        .build()
        .await
        .map_err(|error| format!("Delta table provider: {error}"))?;
    context
        .register_table("t", Arc::new(provider))
        .map_err(|error| format!("register {uri}: {error}"))?;
    let batches = context
        .sql(sql)
        .await
        .map_err(|error| format!("plan {sql}: {error}"))?
        .collect()
        .await
        .map_err(|error| format!("scan {uri}: {error}"))?;
    let mut rows = Vec::new();
    for batch in &batches {
        let columns = batch
            .columns()
            .iter()
            .map(|column| column.as_any().downcast_ref::<Int64Array>())
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| format!("{sql} returned a column that is not BIGINT"))?;
        rows.extend(
            (0..batch.num_rows()).map(|row| std::array::from_fn(|i| columns[i].value(row))),
        );
    }
    Ok(rows)
}

/// How often the table holds each id of the input's ids `0..rows`.
pub(super) struct Seen {
    pub distinct: u64,
    first_missing: Option<u64>,
    duplicates: Vec<u64>,
    outside: Vec<i64>,
}

impl Seen {
    fn count(rows: u64, ids: impl IntoIterator<Item = i64>) -> Result<Self, String> {
        let size = usize::try_from(rows).map_err(|_| "row count exceeds usize")?;
        let mut counts = vec![0_u32; size];
        let mut outside = Vec::new();
        for id in ids {
            match usize::try_from(id).ok().filter(|id| *id < size) {
                Some(id) => counts[id] += 1,
                None => outside.push(id),
            }
        }
        Ok(Self {
            distinct: counts.iter().filter(|count| **count > 0).count() as u64,
            first_missing: counts
                .iter()
                .position(|count| *count == 0)
                .map(|id| id as u64),
            duplicates: (0_u64..)
                .zip(&counts)
                .filter(|(_, count)| **count > 1)
                .map(|(id, _)| id)
                .collect(),
            outside,
        })
    }

    fn assert_no_duplicates(&self) {
        assert!(
            self.duplicates.is_empty() && self.outside.is_empty(),
            "Delta holds rows twice {:?} or outside the input {:?}",
            &self.duplicates[..self.duplicates.len().min(8)],
            &self.outside[..self.outside.len().min(8)]
        );
    }
}

#[test]
fn delta_rows_are_counted_once_each() {
    let once = Seen::count(4, [2, 0, 3, 1]).unwrap();
    assert_eq!((once.distinct, once.first_missing), (4, None));
    once.assert_no_duplicates();
    let partial = Seen::count(4, [0, 2]).unwrap();
    assert_eq!((partial.distinct, partial.first_missing), (2, Some(1)));
    let doubled = Seen::count(4, [0, 1, 1]).unwrap();
    assert!(std::panic::catch_unwind(|| doubled.assert_no_duplicates()).is_err());
    let outside = Seen::count(4, [0, 4]).unwrap();
    assert!(std::panic::catch_unwind(|| outside.assert_no_duplicates()).is_err());
}
