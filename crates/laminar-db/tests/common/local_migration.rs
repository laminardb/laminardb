//! Driving and reading a checkpointed database through a local topology migration.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use laminar_db::{
    CommittedRead, ExecuteResult, LaminarDB, ReadCut, ReadLevel, TopologyMigrationReceipt,
};

use super::checkpointed_db::checkpoint;

const DEADLINE: Duration = Duration::from_secs(60);

/// Polls `probe` every `interval` until it yields a value; fails with `what` after [`DEADLINE`].
pub async fn wait_for<T>(
    what: &str,
    interval: Duration,
    mut probe: impl AsyncFnMut() -> Option<T>,
) -> T {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(interval).await;
    }
}

/// The first row's integer columns at the latest committed cut, or `None` without rows or while
/// an aggregate over no rows is still null.
pub async fn committed_row(db: &LaminarDB, sql: &str) -> Option<Vec<i64>> {
    committed_row_at(db, sql).await.map(|(_, row)| row)
}

/// [`committed_row`], with the cut it was read at.
pub async fn committed_row_at(db: &LaminarDB, sql: &str) -> Option<(ReadCut, Vec<i64>)> {
    let result = db
        .read(sql, ReadLevel::Committed(CommittedRead::Latest))
        .await
        .expect(sql);
    let cut = result.cut.expect("a committed read reports its cut");
    let batches = result.rows.read_all().await.expect(sql);
    let batch = batches.iter().find(|batch| batch.num_rows() > 0)?;
    let row = batch
        .columns()
        .iter()
        .map(|column| {
            let values = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an integer column");
            values.is_valid(0).then(|| values.value(0))
        })
        .collect::<Option<_>>()?;
    Some((cut, row))
}

/// Checkpoints until the committed cut holds a row for `sql`, and returns it.
pub async fn committed_row_eventually(db: &LaminarDB, sql: &str) -> Vec<i64> {
    wait_for(sql, Duration::from_millis(100), async || {
        checkpoint(db).await;
        committed_row(db, sql).await
    })
    .await
}

/// Checkpoints until `sql` commits a row whose first column reaches `at_least`, and returns it with
/// the cut it was read at.
pub async fn committed_row_reaching(
    db: &LaminarDB,
    sql: &str,
    at_least: i64,
) -> (ReadCut, Vec<i64>) {
    wait_for(
        &format!("{sql} never committed {at_least}"),
        Duration::from_millis(100),
        async || {
            checkpoint(db).await;
            committed_row_at(db, sql)
                .await
                .filter(|(_, row)| row[0] >= at_least)
        },
    )
    .await
}

/// Runs the DDL script `sql` on the running `db` and returns the migration it made.
pub async fn migrate_running(db: &LaminarDB, sql: &str) -> TopologyMigrationReceipt {
    match db.execute(sql).await.expect(sql) {
        ExecuteResult::TopologyMigration(receipt) => *receipt,
        other => panic!("{sql} did not migrate: {other:?}"),
    }
}

pub async fn assert_migration_refused(db: &Arc<LaminarDB>, sql: &str, reason: &str) {
    let error = db
        .migrate_topology(sql)
        .await
        .expect_err("the migration must be refused")
        .to_string();
    assert!(error.contains(reason), "{sql}: {error}");
}
