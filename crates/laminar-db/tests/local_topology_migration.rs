//! A checkpointed local database migrates its topology and keeps its committed state: kept
//! objects continue, added objects start empty at the checkpoint (an added view over a kept
//! changelog from that changelog's rows there), removed objects' state is dropped, and the
//! parent's checkpoints retire once the migrated pipeline commits. A stopped pipeline migrates
//! for its next start; a running one checkpoints, stops and starts again. A pipeline killed at
//! any point of a migration continues from what is on disk. A declared
//! topology migrates to exactly its definitions, and those definitions restart the database after
//! later migrations.

#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;
// The table location helper serves the tests whose children write tables.
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/local_catalog.rs"]
mod local_catalog;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use checkpointed_db::{checkpoint, open};
use killed_pipeline::{run_until_killed, ChildPipeline};
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{
    BackpressurePolicy, CommittedRead, ExecuteResult, LaminarDB, ObjectChange, ReadLevel,
    TopologyDeclaration, TopologyMigrationPhase, TopologyMigrationReceipt,
};
use local_catalog::{await_namespace_released, version, version_count, version_path};

const SOURCE: &str = "CREATE SOURCE gen FROM GENERATOR ('max.rows' = '1000000', \
                      'rows.per.second' = '2000', 'batch.max.size' = '64')";
const TOTALS: &str = "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen";
const SINCE_CUT: &str =
    "CREATE MATERIALIZED VIEW since_cut AS SELECT COUNT(*) AS n, MIN(seq) AS lowest FROM gen";
const OTHER: &str = "CREATE SOURCE other FROM GENERATOR ('max.rows' = '1000000', \
                     'rows.per.second' = '2000', 'batch.max.size' = '64')";
const OTHER_ROWS: &str =
    "CREATE MATERIALIZED VIEW other_rows AS SELECT COUNT(*) AS n, MIN(seq) AS lowest FROM other";
const DOUBLED: &str = "CREATE STREAM doubled AS SELECT seq * 2 AS twice FROM gen";
const BUCKETS: &str = "CREATE STREAM buckets AS SELECT seq % 4 AS bucket, COUNT(*) AS n \
                       FROM gen GROUP BY seq % 4 EMIT CHANGES";
const PER_BUCKET: &str = "CREATE MATERIALIZED VIEW per_bucket AS \
                          SELECT seq % 4 AS bucket, COUNT(*) AS n FROM gen GROUP BY seq % 4";
const POSITIVE: &str = "CREATE STREAM positive AS SELECT bucket, n FROM buckets WHERE n > 0";
const BUCKET_ROWS: &str = "CREATE MATERIALIZED VIEW bucket_rows AS SELECT bucket, n FROM buckets";
const RECENT: &str =
    "CREATE MATERIALIZED VIEW recent AS SELECT seq FROM gen WITH (retention = '100000 rows')";
const STREAM_TOTAL: &str =
    "CREATE MATERIALIZED VIEW stream_total AS SELECT SUM(n) AS n FROM buckets";
const VIEW_TOTAL: &str =
    "CREATE MATERIALIZED VIEW view_total AS SELECT SUM(n) AS n FROM per_bucket";
const STAGED_TOTAL: &str = "CREATE MATERIALIZED VIEW staged_total AS SELECT SUM(s) AS n \
                            FROM (SELECT bucket, SUM(n) AS s FROM buckets GROUP BY bucket) AS b";
const ROWS_TOTAL: &str =
    "CREATE MATERIALIZED VIEW rows_total AS SELECT SUM(n) AS n FROM bucket_rows";
const SEEDED_TOTALS: &str = "SELECT t.n, s.n, v.n, g.n, r.n FROM totals t \
                             CROSS JOIN stream_total s CROSS JOIN view_total v \
                             CROSS JOIN staged_total g CROSS JOIN rows_total r";
const STREAM_TOTALS: &str = "SELECT t.n, s.n FROM totals t CROSS JOIN stream_total s";
const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;
const PARENT_ROWS: i64 = 500;
const DEADLINE: Duration = Duration::from_secs(60);
const CHILD_STORAGE: &str = "LAMINARDB_MIGRATED_CHILD_STORAGE";
const KILL_ATTEMPTS: usize = 5;

async fn reopen(storage: &Path) -> Arc<LaminarDB> {
    await_namespace_released(storage).await;
    open(storage, DELIVERY, &[] as &[&str]).await
}

/// Polls `probe` every `interval` until it yields a value; fails with `what` after [`DEADLINE`].
async fn wait_for<T>(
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

fn committed_epochs(storage: &Path) -> usize {
    std::fs::read_dir(storage.join("committed-checkpoints")).map_or(0, Iterator::count)
}

/// Waits until retention leaves only the latest committed checkpoint.
async fn assert_parents_retired(storage: &Path) {
    wait_for(
        "the parent's committed checkpoints remain",
        Duration::from_millis(100),
        async || (committed_epochs(storage) <= 1).then_some(()),
    )
    .await;
}

/// The first row's integer columns at the latest committed cut, or `None` without rows or while
/// an aggregate over no rows is still null.
async fn committed_row(db: &LaminarDB, sql: &str) -> Option<Vec<i64>> {
    let result = db
        .read(sql, ReadLevel::Committed(CommittedRead::Latest))
        .await
        .expect(sql);
    let batches = result.rows.read_all().await.expect(sql);
    let batch = batches.iter().find(|batch| batch.num_rows() > 0)?;
    batch
        .columns()
        .iter()
        .map(|column| {
            let values = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("an integer column");
            values.is_valid(0).then(|| values.value(0))
        })
        .collect()
}

/// Checkpoints until the committed cut holds a row for `sql`, and returns it.
async fn committed_row_eventually(db: &LaminarDB, sql: &str) -> Vec<i64> {
    wait_for(sql, Duration::from_millis(100), async || {
        checkpoint(db).await;
        committed_row(db, sql).await
    })
    .await
}

async fn committed_count(db: &LaminarDB, sql: &str) -> i64 {
    committed_row(db, sql)
        .await
        .unwrap_or_else(|| panic!("{sql}: no rows"))[0]
}

/// Checkpoints the running `db` until `totals` counts at least [`PARENT_ROWS`] rows, and returns
/// the committed count.
async fn commit_parent(db: &LaminarDB) -> i64 {
    wait_for(
        "the parent never counted enough rows",
        Duration::from_millis(100),
        async || {
            checkpoint(db).await;
            let counted = committed_row(db, "SELECT n FROM totals")
                .await
                .map_or(0, |row| row[0]);
            (counted >= PARENT_ROWS).then_some(counted)
        },
    )
    .await
}

/// Runs `ddl` until the parent commits, then stops; returns the committed `totals` count.
async fn committed_parent(storage: &Path, ddl: &[&str]) -> i64 {
    let db = open(storage, DELIVERY, ddl).await;
    db.start().await.expect("start");
    let counted = commit_parent(&db).await;
    db.shutdown().await.expect("shutdown");
    counted
}

fn changes(receipt: &TopologyMigrationReceipt) -> Vec<(&str, ObjectChange)> {
    receipt
        .objects
        .iter()
        .map(|object| (object.name.as_str(), object.change))
        .collect()
}

/// Whether this process is kept out of a read-only directory; a superuser writes through it, so
/// no storage failure can be caused.
#[cfg(unix)]
fn are_permissions_enforced() -> bool {
    let probe = tempfile::tempdir().unwrap();
    set_directory_mode(probe.path(), 0o555);
    let is_enforced = std::fs::write(probe.path().join("probe"), b"").is_err();
    set_directory_mode(probe.path(), 0o755);
    is_enforced
}

#[cfg(unix)]
fn set_directory_mode(directory: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Leaves the temporary file a kill while writing catalog version `sequence` can leave behind.
fn write_torn_version(storage: &Path, sequence: u64) {
    let torn = version_path(storage, sequence).with_extension("json#1");
    std::fs::write(torn, b"{\"format_version\":").unwrap();
}

/// Runs the DDL script `sql` on the running `db` and returns the migration it made.
async fn migrate_running(db: &LaminarDB, sql: &str) -> TopologyMigrationReceipt {
    match db.execute(sql).await.expect(sql) {
        ExecuteResult::TopologyMigration(receipt) => *receipt,
        other => panic!("{sql} did not migrate: {other:?}"),
    }
}

/// Checks at the latest committed cut that `totals` continued from the migration's checkpoint,
/// where the kept source resumed and `since_cut` began counting, and returns that checkpoint's
/// `totals` count.
async fn assert_continues_from_the_migration(db: &LaminarDB) -> i64 {
    let since_cut = committed_row_eventually(db, "SELECT n, lowest FROM since_cut").await;
    let totals = committed_count(db, "SELECT n FROM totals").await;
    let (counted_since, count_at_migration) = (since_cut[0], since_cut[1]);
    assert_eq!(
        totals,
        count_at_migration + counted_since,
        "the kept view continues from the migration's checkpoint and the added view counts from it"
    );
    count_at_migration
}

async fn assert_migration_refused(db: &Arc<LaminarDB>, sql: &str, reason: &str) {
    let error = db
        .migrate_topology(sql)
        .await
        .expect_err("the migration must be refused")
        .to_string();
    assert!(error.contains(reason), "{sql}: {error}");
}

/// Starts the migrated `db` and checks that `totals` continued from the parent while
/// `since_cut` counted from the cut.
async fn assert_continues_from(db: &Arc<LaminarDB>, parent_count: i64) {
    db.start().await.expect("start the migrated pipeline");
    assert_eq!(
        assert_continues_from_the_migration(db).await,
        parent_count,
        "the kept source resumes at the cut"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_view_starts_at_the_checkpoint_and_kept_state_continues() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, TOTALS]).await;

    let db = reopen(storage.path()).await;
    let receipt = db.migrate_topology(SINCE_CUT).await.expect("migrate");
    assert_eq!(receipt.catalog_version, 2);
    assert_eq!(
        changes(&receipt),
        [
            ("gen", ObjectChange::Kept),
            ("since_cut", ObjectChange::Added),
            ("totals", ObjectChange::Kept),
        ]
    );
    assert_ne!(
        receipt.parent_pipeline_sha256,
        receipt.target_pipeline_sha256
    );
    assert_continues_from(&db, parent_count).await;
    assert_parents_retired(storage.path()).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start()
        .await
        .expect("the original definitions restart the migrated pipeline");
    committed_count(&db, "SELECT n FROM since_cut").await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS, SINCE_CUT]).await;
    db.start()
        .await
        .expect("the migrated definitions restart the migrated pipeline");
    db.shutdown().await.expect("shutdown");
    assert_eq!(version_count(storage.path()), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_migrates_the_pipeline_it_started() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    let parent_count = commit_parent(&db).await;
    db.stop_pipeline().await.expect("stop");

    db.migrate_topology(SINCE_CUT).await.expect("migrate");
    assert_continues_from(&db, parent_count).await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_view_and_source_lose_their_state_and_the_rest_continues() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, OTHER, OTHER_ROWS, TOTALS]).await;

    let db = reopen(storage.path()).await;
    let receipt = db
        .migrate_topology("DROP MATERIALIZED VIEW other_rows; DROP SOURCE other")
        .await
        .expect("migrate");
    assert_eq!(
        changes(&receipt),
        [
            ("gen", ObjectChange::Kept),
            ("other", ObjectChange::Removed),
            ("other_rows", ObjectChange::Removed),
            ("totals", ObjectChange::Kept),
        ]
    );
    db.start().await.expect("start the migrated pipeline");
    assert_eq!(
        committed_count(&db, "SELECT n FROM totals").await,
        parent_count,
        "before its first commit the migrated pipeline serves the parent cut"
    );
    checkpoint(&db).await;
    assert!(committed_count(&db, "SELECT n FROM totals").await >= parent_count);
    db.execute("SELECT n FROM other_rows")
        .await
        .expect_err("the dropped view is gone");
    assert_parents_retired(storage.path()).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(
        storage.path(),
        DELIVERY,
        &[SOURCE, OTHER, OTHER_ROWS, TOTALS],
    )
    .await;
    db.start()
        .await
        .expect("the original definitions restart the migrated pipeline");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_source_starts_from_its_initial_position() {
    let storage = tempfile::tempdir().unwrap();
    committed_parent(storage.path(), &[SOURCE, TOTALS]).await;

    let db = reopen(storage.path()).await;
    db.migrate_topology(&format!("{OTHER}; {OTHER_ROWS}"))
        .await
        .expect("migrate");
    db.start().await.expect("start the migrated pipeline");
    let other_rows = committed_row_eventually(&db, "SELECT n, lowest FROM other_rows").await;
    assert_eq!(
        other_rows[1], 0,
        "the added source starts from its first row"
    );
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_migrations_record_nothing() {
    let storage = tempfile::tempdir().unwrap();
    committed_parent(
        storage.path(),
        &[SOURCE, TOTALS, DOUBLED, BUCKETS, POSITIVE, RECENT],
    )
    .await;

    let db = reopen(storage.path()).await;
    let zero_write_timeout = format!(
        "CREATE SINK out FROM doubled INTO FILES (path = '{}', 'sink.write.timeout.ms' = '0') \
         FORMAT JSON",
        storage.path().join("out").display()
    );
    for (sql, reason) in [
        ("", "no statements"),
        ("CREATE TABLE t (id BIGINT)", "creates and drops sources"),
        (
            "DROP MATERIALIZED VIEW totals; \
             CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen",
            "cannot be replaced in one migration",
        ),
        (
            "CREATE OR REPLACE MATERIALIZED VIEW totals AS \
             SELECT COUNT(*) AS n FROM gen WHERE seq >= 0",
            "is not atomic",
        ),
        (
            "CREATE MATERIALIZED VIEW IF NOT EXISTS totals AS SELECT COUNT(*) AS n FROM gen",
            "leaves the topology unchanged",
        ),
        (
            "CREATE STREAM total AS SELECT SUM(n) AS rows FROM buckets",
            "changes to rows from before the checkpoint",
        ),
        (
            "CREATE STREAM counted AS SELECT bucket, n FROM buckets WHERE n > 0; \
             CREATE STREAM total AS SELECT SUM(n) AS rows FROM counted",
            "changes to rows from before the checkpoint",
        ),
        (
            "CREATE STREAM counted AS SELECT bucket, n FROM buckets WHERE n > 0; \
             CREATE MATERIALIZED VIEW total AS SELECT SUM(n) AS rows FROM counted",
            "changes to rows from before the checkpoint",
        ),
        (
            "CREATE MATERIALIZED VIEW total AS SELECT SUM(n) AS rows FROM positive",
            "keeps no rows to seed it from",
        ),
        (
            "CREATE MATERIALIZED VIEW lowest AS SELECT MIN(seq) AS seq FROM recent",
            "reads a kept append-only view",
        ),
        (
            "CREATE STREAM recent_seq AS SELECT seq FROM recent; \
             CREATE MATERIALIZED VIEW lowest AS SELECT MIN(seq) AS seq FROM recent_seq",
            "reads a kept append-only view",
        ),
        (
            "CREATE STREAM \"x::view\" AS SELECT seq FROM gen",
            "ends like an internal operator",
        ),
        (
            "DROP MATERIALIZED VIEW totals; DROP MATERIALIZED VIEW recent; DROP STREAM doubled; \
             DROP STREAM positive; DROP STREAM buckets; DROP SOURCE gen",
            "no connector or stream to run",
        ),
        (
            zero_write_timeout.as_str(),
            "sink.write.timeout.ms must be > 0",
        ),
    ] {
        assert_migration_refused(&db, sql, reason).await;
    }
    assert_eq!(version_count(storage.path()), 1);
    db.start()
        .await
        .expect("the parent pipeline starts unchanged");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_migration_needs_a_commit_and_waits_for_the_previous_one_to_start() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    assert_migration_refused(&db, SINCE_CUT, "no checkpoint has committed").await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    committed_parent(storage.path(), &[SOURCE, TOTALS]).await;
    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT).await.expect("migrate");
    assert_migration_refused(&db, DOUBLED, "has not started").await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    assert_migration_refused(&db, DOUBLED, "has not started").await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_migration_continues_the_first_and_retires_both_parents() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, TOTALS]).await;

    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT)
        .await
        .expect("first migration");
    assert_continues_from(&db, parent_count).await;
    db.stop_pipeline().await.expect("stop");
    let receipt = db
        .migrate_topology(&format!("{DOUBLED}; DROP MATERIALIZED VIEW since_cut"))
        .await
        .expect("second migration");
    assert_eq!(receipt.catalog_version, 3);
    db.start().await.expect("start the second migration");
    checkpoint(&db).await;
    checkpoint(&db).await;
    assert!(committed_count(&db, "SELECT n FROM totals").await >= parent_count);
    assert_parents_retired(storage.path()).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("restart after two migrations");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoning_a_migration_restores_the_parent_definitions() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, DOUBLED, TOTALS]).await;

    let db = reopen(storage.path()).await;
    let error = db
        .abandon_topology_migration()
        .await
        .expect_err("nothing to abandon")
        .to_string();
    assert!(error.contains("no topology migration"), "{error}");
    db.migrate_topology(&format!("DROP STREAM doubled; {SINCE_CUT}"))
        .await
        .expect("migrate");
    db.abandon_topology_migration().await.expect("abandon");
    let abandoned = version(storage.path(), 3);
    assert_eq!(abandoned["entries"], version(storage.path(), 1)["entries"]);
    assert!(abandoned.get("migration").is_none());

    db.start().await.expect("the parent pipeline starts again");
    checkpoint(&db).await;
    assert!(committed_count(&db, "SELECT n FROM totals").await >= parent_count);
    db.execute("SELECT n FROM since_cut")
        .await
        .expect_err("the abandoned view is gone");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_process_abandons_a_migration_until_it_commits() {
    let storage = tempfile::tempdir().unwrap();
    committed_parent(storage.path(), &[SOURCE, TOTALS]).await;
    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT).await.expect("migrate");
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    db.abandon_topology_migration().await.expect("abandon");
    db.shutdown().await.expect("shutdown");
    drop(db);
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("the parent definitions start");
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT).await.expect("migrate again");
    db.start().await.expect("start the migrated pipeline");
    checkpoint(&db).await;
    db.stop_pipeline().await.expect("stop");
    let error = db
        .abandon_topology_migration()
        .await
        .expect_err("a committed migration cannot be abandoned")
        .to_string();
    assert!(error.contains("has committed a checkpoint"), "{error}");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_after_a_migration_refuses_other_definitions() {
    let storage = tempfile::tempdir().unwrap();
    committed_parent(storage.path(), &[SOURCE, TOTALS]).await;
    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT).await.expect("migrate");
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    let error = db
        .execute("CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen WHERE seq >= 0")
        .await
        .expect_err("a changed definition is refused")
        .to_string();
    assert!(error.contains("LDB-6043"), "{error}");
    db.shutdown().await.expect("shutdown");
}

/// A parent topology, the migration a killed child continues, and the child test that runs the
/// parent's definitions.
struct MigratedChild {
    parent: &'static [&'static str],
    migration: &'static str,
    child_test: &'static str,
}

const SINCE_CUT_CHILD: MigratedChild = MigratedChild {
    parent: &[SOURCE, TOTALS],
    migration: SINCE_CUT,
    child_test: "migrated_child_pipeline",
};

const SEEDED_CHILD: MigratedChild = MigratedChild {
    parent: &[SOURCE, TOTALS, BUCKETS],
    migration: STREAM_TOTAL,
    child_test: "seeded_child_pipeline",
};

/// Child role: restart the migrated pipeline from the parent's definitions until killed.
async fn run_child(child: &MigratedChild) {
    let Some(storage) = std::env::var_os(CHILD_STORAGE) else {
        return;
    };
    let statements: Vec<_> = child
        .parent
        .iter()
        .map(|&statement| statement.to_owned())
        .collect();
    run_until_killed(Path::new(&storage), &statements, DELIVERY, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migrated_child_pipeline() {
    run_child(&SINCE_CUT_CHILD).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeded_child_pipeline() {
    run_child(&SEEDED_CHILD).await;
}

fn decision_head(storage: &Path) -> Option<serde_json::Value> {
    let deployment = std::fs::read_dir(storage.join("checkpoint-decisions"))
        .ok()?
        .next()?
        .ok()?
        .path();
    serde_json::from_slice(&std::fs::read(deployment.join("head")).ok()?).ok()
}

/// When the parent kills the migrated child pipeline.
#[derive(Clone, Copy)]
enum KillPoint {
    /// Once the child has begun its first checkpoint.
    FirstCheckpoint,
    /// Once the child has committed its first checkpoint.
    FirstCommit,
}

/// A migrated pipeline killed in a child process.
struct KilledMigration {
    parent_count: i64,
    has_target_commit: bool,
}

/// Commits `child`'s parent, migrates it, runs the migrated pipeline in a child process and kills
/// it at `kill_point`.
async fn kill_migrated_child(
    storage: &Path,
    kill_point: KillPoint,
    child: &MigratedChild,
) -> KilledMigration {
    let parent_count = committed_parent(storage, child.parent).await;
    let db = reopen(storage).await;
    db.migrate_topology(child.migration).await.expect("migrate");
    db.shutdown().await.expect("shutdown");
    drop(db);
    let parent_commit =
        decision_head(storage).expect("the parent's decision head")["latest_commit"].clone();

    let mut child_pipeline =
        ChildPipeline::spawn(child.child_test, &[(CHILD_STORAGE, storage.as_os_str())]);
    wait_for(
        "the child never checkpointed",
        Duration::from_millis(1),
        async || {
            child_pipeline.assert_running();
            let head = decision_head(storage)?;
            let has_committed = head["latest_commit"] != parent_commit;
            match kill_point {
                KillPoint::FirstCheckpoint => has_committed || !head["active_artifacts"].is_null(),
                KillPoint::FirstCommit => has_committed,
            }
            .then_some(())
        },
    )
    .await;
    drop(child_pipeline);
    let head = decision_head(storage).expect("the decision head");
    KilledMigration {
        parent_count,
        has_target_commit: head["latest_commit"] != parent_commit,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_migrated_pipeline_killed_in_its_first_checkpoints_continues() {
    for kill_point in [KillPoint::FirstCheckpoint, KillPoint::FirstCommit] {
        let storage = tempfile::tempdir().unwrap();
        let killed = kill_migrated_child(storage.path(), kill_point, &SINCE_CUT_CHILD).await;
        let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
        assert_continues_from(&db, killed.parent_count).await;
        assert_parents_retired(storage.path()).await;
        db.shutdown().await.expect("shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_migration_killed_before_its_first_commit_can_be_abandoned() {
    for _ in 0..KILL_ATTEMPTS {
        let storage = tempfile::tempdir().unwrap();
        let killed =
            kill_migrated_child(storage.path(), KillPoint::FirstCheckpoint, &SINCE_CUT_CHILD).await;
        let db = reopen(storage.path()).await;
        let abandoned = db.abandon_topology_migration().await;
        db.shutdown().await.expect("shutdown");
        drop(db);
        if killed.has_target_commit {
            let error = abandoned.expect_err("a committed migration cannot be abandoned");
            assert!(
                error.to_string().contains("has committed a checkpoint"),
                "{error}"
            );
            continue;
        }
        abandoned.expect("abandon a migration killed in its first checkpoint");
        let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
        db.start()
            .await
            .expect("the parent starts past the killed checkpoint");
        checkpoint(&db).await;
        assert!(committed_count(&db, "SELECT n FROM totals").await >= killed.parent_count);
        db.execute("SELECT n FROM since_cut")
            .await
            .expect_err("the abandoned view is gone");
        db.shutdown().await.expect("shutdown");
        return;
    }
    panic!("every kill landed after the migrated pipeline's first commit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_catalog_version_torn_by_a_kill_does_not_block_a_migration() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, TOTALS]).await;
    write_torn_version(storage.path(), 2);

    let db = reopen(storage.path()).await;
    let receipt = db.migrate_topology(SINCE_CUT).await.expect("migrate");
    assert_eq!(receipt.catalog_version, 2);
    assert_eq!(
        version(storage.path(), 2)["migration"]["objects"][1]["name"],
        "since_cut"
    );
    assert_continues_from(&db, parent_count).await;
    db.shutdown().await.expect("shutdown");
}

/// A storage failure that created no catalog version leaves the process free to migrate again.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storage_failure_that_records_nothing_leaves_the_migration_retryable() {
    if !are_permissions_enforced() {
        return;
    }
    let storage = tempfile::tempdir().unwrap();
    committed_parent(storage.path(), &[SOURCE, TOTALS]).await;
    let catalog = storage.path().join(local_catalog::CATALOG);
    let db = reopen(storage.path()).await;
    set_directory_mode(&catalog, 0o555);
    let refused = db.migrate_topology(SINCE_CUT).await;
    set_directory_mode(&catalog, 0o755);
    let error = refused.expect_err("the catalog is read-only").to_string();
    assert!(!error.contains("fenced"), "{error}");
    assert_eq!(version_count(storage.path()), 1);

    let receipt = db
        .migrate_topology(SINCE_CUT)
        .await
        .expect("migrate after the failure");
    assert_eq!(receipt.catalog_version, 2);
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_only_view_starts_at_its_migration_keeps_its_log_and_can_be_dropped() {
    let storage = tempfile::tempdir().unwrap();
    let parent_count = committed_parent(storage.path(), &[SOURCE, TOTALS]).await;

    let db = reopen(storage.path()).await;
    db.migrate_topology(
        "CREATE MATERIALIZED VIEW recent AS SELECT seq FROM gen WITH (retention = '100000 rows')",
    )
    .await
    .expect("migrate");
    db.start().await.expect("start the migrated pipeline");
    let lowest = committed_row_eventually(&db, "SELECT MIN(seq) AS lowest FROM recent").await;
    assert_eq!(
        lowest[0], parent_count,
        "the added view logs rows from the cut"
    );
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("restart with the added view's log");
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    db.migrate_topology(SINCE_CUT)
        .await
        .expect("migrate keeping the view");
    db.start().await.expect("start with the kept view");
    let lowest = committed_row_eventually(&db, "SELECT MIN(seq) AS lowest FROM recent").await;
    assert_eq!(
        lowest[0], parent_count,
        "the kept view keeps its rows from before the cut"
    );
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    db.migrate_topology("DROP MATERIALIZED VIEW recent")
        .await
        .expect("migrate dropping the view");
    db.start().await.expect("start without the dropped view");
    checkpoint(&db).await;
    db.execute("SELECT seq FROM recent")
        .await
        .expect_err("the dropped view is gone");
    db.shutdown().await.expect("shutdown");
}

/// Checkpoints until the committed cut counts more than `floor` rows in `totals`, the first column
/// of `query`, and checks there that every other column, an added view's total, equals it.
/// Returns that count.
async fn assert_seeded_totals(db: &LaminarDB, query: &str, floor: i64) -> i64 {
    let row = wait_for(query, Duration::from_millis(100), async || {
        checkpoint(db).await;
        committed_row(db, query).await.filter(|row| row[0] > floor)
    })
    .await;
    assert!(
        row.iter().all(|total| *total == row[0]),
        "every added view counts the rows before the checkpoint once: {query} = {row:?}"
    );
    row[0]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn added_views_over_kept_changelogs_start_from_their_rows_at_the_checkpoint() {
    let storage = tempfile::tempdir().unwrap();
    let parent = [SOURCE, TOTALS, DOUBLED, BUCKETS, PER_BUCKET, BUCKET_ROWS];
    let parent_count = committed_parent(storage.path(), &parent).await;

    let db = reopen(storage.path()).await;
    let peak = "CREATE MATERIALIZED VIEW peak AS SELECT MIN(twice) AS lowest FROM doubled";
    let added = [STREAM_TOTAL, VIEW_TOTAL, STAGED_TOTAL, ROWS_TOTAL, peak];
    let receipt = db
        .migrate_topology(&added.join(";"))
        .await
        .expect("migrate");
    assert_eq!(
        changes(&receipt),
        [
            ("bucket_rows", ObjectChange::Kept),
            ("buckets", ObjectChange::Kept),
            ("doubled", ObjectChange::Kept),
            ("gen", ObjectChange::Kept),
            ("peak", ObjectChange::Added),
            ("per_bucket", ObjectChange::Kept),
            ("rows_total", ObjectChange::Added),
            ("staged_total", ObjectChange::Added),
            ("stream_total", ObjectChange::Added),
            ("totals", ObjectChange::Kept),
            ("view_total", ObjectChange::Added),
        ]
    );
    db.start().await.expect("start the migrated pipeline");
    let migrated = assert_seeded_totals(&db, SEEDED_TOTALS, parent_count).await;
    assert_eq!(
        committed_count(&db, "SELECT lowest FROM peak").await,
        2 * parent_count,
        "a view over a kept append-only stream starts at the checkpoint"
    );
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(
        storage.path(),
        DELIVERY,
        &[&parent[..], &added[..]].concat(),
    )
    .await;
    db.start()
        .await
        .expect("the migrated definitions restart the migrated pipeline");
    assert_seeded_totals(&db, SEEDED_TOTALS, migrated).await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_pipeline_seeds_the_views_it_adds_by_sql_and_by_declaration() {
    let storage = tempfile::tempdir().unwrap();
    let parent = [SOURCE, TOTALS, BUCKETS, PER_BUCKET];
    let db = open(storage.path(), DELIVERY, &parent).await;
    db.start().await.expect("start");
    let parent_count = commit_parent(&db).await;

    migrate_running(&db, STREAM_TOTAL).await;
    let migrated = assert_seeded_totals(&db, STREAM_TOTALS, parent_count).await;

    let receipt =
        declare_migrating(&db, &[&parent[..], &[STREAM_TOTAL, VIEW_TOTAL]].concat()).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    assert_seeded_totals(
        &db,
        "SELECT t.n, s.n, v.n FROM totals t CROSS JOIN stream_total s CROSS JOIN view_total v",
        migrated,
    )
    .await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeded_view_killed_before_or_after_its_first_commit_counts_each_row_once() {
    let restart_counts_each_row_once = async |storage: &Path, parent_count: i64| {
        let db = open(storage, DELIVERY, SEEDED_CHILD.parent).await;
        db.start().await.expect("start the migrated pipeline");
        assert_seeded_totals(&db, STREAM_TOTALS, parent_count).await;
        db.shutdown().await.expect("shutdown");
    };
    let storage = tempfile::tempdir().unwrap();
    let killed = kill_migrated_child(storage.path(), KillPoint::FirstCommit, &SEEDED_CHILD).await;
    assert!(killed.has_target_commit);
    restart_counts_each_row_once(storage.path(), killed.parent_count).await;

    for _ in 0..KILL_ATTEMPTS {
        let storage = tempfile::tempdir().unwrap();
        let killed =
            kill_migrated_child(storage.path(), KillPoint::FirstCheckpoint, &SEEDED_CHILD).await;
        restart_counts_each_row_once(storage.path(), killed.parent_count).await;
        if !killed.has_target_commit {
            return;
        }
    }
    panic!("every kill landed after the migrated pipeline's first commit");
}

const PER_ROW: &str =
    "CREATE STREAM per_row AS SELECT seq, COUNT(*) AS n FROM gen GROUP BY seq EMIT CHANGES";
const ROW_TOTAL: &str = "CREATE MATERIALIZED VIEW row_total AS SELECT SUM(n) AS n FROM per_row";
/// Rows `per_row` holds, one group each, before `row_total` is added over it.
const SEEDED_GROUPS: i64 = 4_000;
/// Bytes an operator input port may hold: more than the pipeline's own batches, less than the
/// seed of [`SEEDED_GROUPS`] groups.
const SEED_INPUT_BOUND: usize = 32 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seeding_migration_is_refused_under_the_fail_policy_with_a_byte_limit() {
    let storage = tempfile::tempdir().unwrap();
    committed_parent(storage.path(), &[SOURCE, TOTALS, BUCKETS]).await;
    await_namespace_released(storage.path()).await;
    let db = checkpointed_db::builder(storage.path(), DELIVERY)
        .pipeline_backpressure_policy(BackpressurePolicy::Fail)
        .pipeline_max_input_buf_bytes(SEED_INPUT_BOUND)
        .build()
        .await
        .expect("open database");
    assert_migration_refused(&db, STREAM_TOTAL, "fail backpressure policy").await;
    assert_eq!(version_count(storage.path()), 1);
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_larger_than_the_input_bound_starts_the_migrated_pipeline() {
    let storage = tempfile::tempdir().unwrap();
    let db = checkpointed_db::builder(storage.path(), DELIVERY)
        .pipeline_max_input_buf_bytes(SEED_INPUT_BOUND)
        .build()
        .await
        .expect("open database");
    for statement in [SOURCE, TOTALS, PER_ROW] {
        db.execute(statement).await.expect(statement);
    }
    db.start().await.expect("the parent runs within the bound");
    let parent_count = wait_for(
        "the parent never counted enough rows",
        Duration::from_millis(100),
        async || {
            checkpoint(&db).await;
            committed_row(&db, "SELECT n FROM totals")
                .await
                .map(|row| row[0])
                .filter(|counted| *counted >= SEEDED_GROUPS)
        },
    )
    .await;

    migrate_running(&db, ROW_TOTAL).await;
    assert_seeded_totals(
        &db,
        "SELECT t.n, r.n FROM totals t CROSS JOIN row_total r",
        parent_count,
    )
    .await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_pipeline_migrates_and_its_kept_state_continues_from_the_checkpoint() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    let parent_count = commit_parent(&db).await;

    let receipt = migrate_running(&db, SINCE_CUT).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    assert_eq!(receipt.catalog_version, 2);
    assert_eq!(
        changes(&receipt),
        [
            ("gen", ObjectChange::Kept),
            ("since_cut", ObjectChange::Added),
            ("totals", ObjectChange::Kept),
        ]
    );
    let count_at_migration = assert_continues_from_the_migration(&db).await;
    assert!(
        count_at_migration >= parent_count,
        "the migration continues from a checkpoint after the parent's"
    );
    assert_parents_retired(storage.path()).await;

    let receipt = db
        .migrate_topology("DROP MATERIALIZED VIEW since_cut")
        .await
        .expect("migrate through the embedded API");
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    checkpoint(&db).await;
    db.execute("SELECT n FROM since_cut")
        .await
        .expect_err("the dropped view is gone");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_or_unchanged_script_leaves_the_running_pipeline_alone() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(
        storage.path(),
        DELIVERY,
        &[SOURCE, TOTALS, DOUBLED, BUCKETS],
    )
    .await;
    db.start().await.expect("start");
    commit_parent(&db).await;
    let latest_commit = decision_head(storage.path()).expect("committed")["latest_commit"].clone();

    for (sql, reason) in [
        ("CREATE TABLE t (id BIGINT)", "creates and drops sources"),
        (
            "DROP MATERIALIZED VIEW totals; \
             CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen",
            "cannot be replaced in one migration",
        ),
        (
            "CREATE STREAM total AS SELECT SUM(n) AS rows FROM buckets",
            "changes to rows from before the checkpoint",
        ),
        (
            "CREATE STREAM counted AS SELECT bucket, n FROM buckets WHERE n > 0; \
             CREATE MATERIALIZED VIEW total AS SELECT SUM(n) AS rows FROM counted",
            "changes to rows from before the checkpoint",
        ),
        (
            &format!("SELECT 1; {SINCE_CUT}"),
            "as one script of their own",
        ),
    ] {
        let error = db.execute(sql).await.expect_err(sql).to_string();
        assert!(error.contains(reason), "{sql}: {error}");
    }
    let unchanged = db
        .execute("CREATE MATERIALIZED VIEW IF NOT EXISTS totals AS SELECT COUNT(*) AS n FROM gen")
        .await
        .expect("an existing view is no change");
    assert!(matches!(unchanged, ExecuteResult::Ddl(_)), "{unchanged:?}");

    assert_eq!(version_count(storage.path()), 1);
    assert_eq!(
        decision_head(storage.path()).expect("committed")["latest_commit"],
        latest_commit,
        "a refused migration took no checkpoint"
    );
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
}

const LIVE_CHILD_STORAGE: &str = "LAMINARDB_LIVE_MIGRATING_CHILD_STORAGE";
const LIVE_CHILD_MARKER: &str = "LAMINARDB_LIVE_MIGRATING_CHILD_MARKER";

/// Child role: commit a parent, migrate it while it runs, then checkpoint until killed. The
/// marker file is created just before the migration starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_migrating_child_pipeline() {
    let (Some(storage), Some(marker)) = (
        std::env::var_os(LIVE_CHILD_STORAGE),
        std::env::var_os(LIVE_CHILD_MARKER),
    ) else {
        return;
    };
    let db = open(Path::new(&storage), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;
    std::fs::write(&marker, b"").expect("marker");
    migrate_running(&db, SINCE_CUT).await;
    loop {
        checkpoint(&db).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// When the parent kills the live-migrating child.
#[derive(Clone, Copy)]
enum LiveKillPoint {
    /// As soon as the migration has started: while it compiles.
    Started,
    /// Once the migration's checkpoint has committed: while it stops, before its catalog version
    /// exists.
    CheckpointTaken,
    /// Once the migration's catalog version exists.
    Recorded,
    /// Once the migrated pipeline has committed a checkpoint.
    TargetCommitted,
}

impl LiveKillPoint {
    fn is_after_recording(self) -> bool {
        match self {
            Self::Started | Self::CheckpointTaken => false,
            Self::Recorded | Self::TargetCommitted => true,
        }
    }
}

/// Runs a live migration in a child process and kills it at `kill_point`; returns whether the
/// migration's catalog version is on disk.
async fn kill_live_migrating_child(storage: &Path, kill_point: LiveKillPoint) -> bool {
    let markers = tempfile::tempdir().unwrap();
    let marker = markers.path().join("migrating");
    let mut child = ChildPipeline::spawn(
        "live_migrating_child_pipeline",
        &[
            (LIVE_CHILD_STORAGE, storage.as_os_str()),
            (LIVE_CHILD_MARKER, marker.as_os_str()),
        ],
    );
    let recorded = version_path(storage, 2);
    let mut first_commit = None;
    wait_for(
        "the child never reached the kill point",
        Duration::from_millis(1),
        async || {
            child.assert_running();
            match kill_point {
                LiveKillPoint::Started => marker.exists(),
                LiveKillPoint::CheckpointTaken => {
                    if !marker.exists() {
                        return None;
                    }
                    let commit = decision_head(storage)?["latest_commit"].clone();
                    let first = first_commit.get_or_insert_with(|| commit.clone());
                    *first != commit
                }
                LiveKillPoint::Recorded => recorded.exists(),
                LiveKillPoint::TargetCommitted => {
                    if !recorded.exists() {
                        return None;
                    }
                    let commit = decision_head(storage)?["latest_commit"].clone();
                    let first = first_commit.get_or_insert_with(|| commit.clone());
                    *first != commit
                }
            }
            .then_some(())
        },
    )
    .await;
    drop(child);
    recorded.exists()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_migration_killed_at_any_point_continues_from_what_is_on_disk() {
    for kill_point in [
        LiveKillPoint::Started,
        LiveKillPoint::CheckpointTaken,
        LiveKillPoint::Recorded,
        LiveKillPoint::TargetCommitted,
    ] {
        let storage = tempfile::tempdir().unwrap();
        let is_recorded = kill_live_migrating_child(storage.path(), kill_point).await;
        assert_eq!(
            is_recorded,
            kill_point.is_after_recording(),
            "the kill missed its window"
        );
        if !is_recorded {
            // A kill while the version was being written leaves at most a temporary file.
            write_torn_version(storage.path(), 2);
        }
        let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
        db.start().await.expect("start after the kill");
        if is_recorded {
            assert_continues_from_the_migration(&db).await;
            assert_parents_retired(storage.path()).await;
        } else {
            checkpoint(&db).await;
            assert!(committed_count(&db, "SELECT n FROM totals").await >= PARENT_ROWS);
            db.execute("SELECT n FROM since_cut")
                .await
                .expect_err("a migration killed before it was recorded added nothing");
        }
        db.shutdown().await.expect("shutdown");
    }
}

/// A migration whose pipeline does not start is recorded and returned with its receipt; the next
/// start runs it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recorded_migration_whose_pipeline_does_not_start_runs_at_the_next_start() {
    if !are_permissions_enforced() {
        return;
    }
    let storage = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;

    set_directory_mode(out.path(), 0o555);
    let sink = format!(
        "CREATE SINK rows FROM gen INTO FILES (path = '{}') FORMAT JSON",
        out.path().join("rows").display()
    );
    let error = db.execute(&sink).await.expect_err("the sink cannot open");
    set_directory_mode(out.path(), 0o755);
    let laminar_db::DbError::TopologyMigrationNotStarted { receipt, .. } = &error else {
        panic!("not a recorded migration: {error}");
    };
    assert_eq!(receipt.phase, TopologyMigrationPhase::Committed);
    assert_eq!(receipt.catalog_version, 2);

    db.start().await.expect("the next start runs the migration");
    checkpoint(&db).await;
    assert_eq!(version_count(storage.path()), 2);
    db.shutdown().await.expect("shutdown");
}

/// A live migration that records nothing starts the parent pipeline again and can be retried.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_migration_that_records_nothing_starts_the_parent_again() {
    if !are_permissions_enforced() {
        return;
    }
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;
    let catalog = storage.path().join(local_catalog::CATALOG);
    set_directory_mode(&catalog, 0o555);
    let refused = db.execute(SINCE_CUT).await;
    set_directory_mode(&catalog, 0o755);
    let error = refused.expect_err("the catalog is read-only").to_string();
    assert!(!error.contains("fenced"), "{error}");
    assert_eq!(version_count(storage.path()), 1);
    checkpoint(&db).await;

    let receipt = migrate_running(&db, SINCE_CUT).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    assert_continues_from_the_migration(&db).await;
    db.shutdown().await.expect("shutdown");
}

fn declared(definitions: &[&str]) -> String {
    definitions.join(";\n")
}

async fn declare(db: &Arc<LaminarDB>, definitions: &[&str]) -> TopologyDeclaration {
    db.declare_topology(&declared(definitions))
        .await
        .expect("declare the topology")
}

async fn declare_migrating(db: &Arc<LaminarDB>, definitions: &[&str]) -> TopologyMigrationReceipt {
    match declare(db, definitions).await {
        TopologyDeclaration::Migrated(receipt) => *receipt,
        other => panic!("the declaration did not migrate: {other:?}"),
    }
}

async fn assert_declaration_refused(db: &Arc<LaminarDB>, definitions: &[&str], reason: &str) {
    let error = db
        .declare_topology(&declared(definitions))
        .await
        .expect_err("the declaration must be refused")
        .to_string();
    assert!(error.contains(reason), "{definitions:?}: {error}");
}

fn is_own_bootstrap(storage: &Path, sequence: u64) -> bool {
    version(storage, sequence)["bootstrap_sequence"] == sequence
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declared_topology_restarts_after_later_migrations() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;

    let receipt = declare_migrating(&db, &[SOURCE, TOTALS, SINCE_CUT]).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    assert_eq!(
        changes(&receipt),
        [
            ("gen", ObjectChange::Kept),
            ("since_cut", ObjectChange::Added),
            ("totals", ObjectChange::Kept),
        ]
    );
    assert!(is_own_bootstrap(storage.path(), receipt.catalog_version));
    assert_continues_from_the_migration(&db).await;
    migrate_running(&db, DOUBLED).await;
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    await_namespace_released(storage.path()).await;
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS, SINCE_CUT]).await;
    db.start()
        .await
        .expect("the declared definitions restart the migrated topology");
    checkpoint(&db).await;
    assert!(
        db.execute("SELECT * FROM doubled").await.is_ok(),
        "the later migration stands"
    );
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_keeps_what_migrations_changed_since_the_last_one() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;
    migrate_running(&db, DOUBLED).await;
    let versions = version_count(storage.path());

    for (definitions, reason) in [
        (
            &[SOURCE, TOTALS, SINCE_CUT][..],
            "would undo what topology migrations changed since the definitions were last \
             declared, for doubled",
        ),
        (
            &[
                SOURCE,
                "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen WHERE seq >= 0",
                DOUBLED,
            ][..],
            "materialized view 'totals' differs from the running definition",
        ),
        (
            &[SOURCE, TOTALS, DOUBLED, DOUBLED][..],
            "defines 'doubled' twice",
        ),
        (
            &[SOURCE, TOTALS, "DROP STREAM doubled"][..],
            "not 'DROP STREAM doubled'",
        ),
        (
            &[
                SOURCE,
                TOTALS,
                DOUBLED,
                "CREATE SOURCE leaked FROM GENERATOR ('max.rows' = '10', 'password' = 'hunter2')",
            ][..],
            "cannot contain secret 'password'",
        ),
    ] {
        assert_declaration_refused(&db, definitions, reason).await;
    }
    assert_eq!(
        version_count(storage.path()),
        versions,
        "a refusal records nothing"
    );
    assert!(matches!(
        declare(&db, &[SOURCE, TOTALS]).await,
        TopologyDeclaration::Unchanged
    ));
    assert_eq!(
        version_count(storage.path()),
        versions,
        "the last declared definitions change nothing"
    );

    let receipt = declare_migrating(&db, &[SOURCE, TOTALS, DOUBLED, SINCE_CUT]).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    assert!(matches!(
        declare(&db, &[SOURCE, TOTALS, DOUBLED, SINCE_CUT]).await,
        TopologyDeclaration::Unchanged
    ));
    let receipt = declare_migrating(&db, &[SOURCE, TOTALS, SINCE_CUT]).await;
    assert!(changes(&receipt).contains(&("doubled", ObjectChange::Removed)));
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declaring_the_running_topology_makes_it_the_bootstrap() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    db.start().await.expect("start");
    commit_parent(&db).await;
    migrate_running(&db, DOUBLED).await;
    let versions = version_count(storage.path());
    assert_declaration_refused(
        &db,
        &[SOURCE, TOTALS, DOUBLED],
        "has not committed a checkpoint yet",
    )
    .await;
    assert_eq!(version_count(storage.path()), versions);
    checkpoint(&db).await;

    assert!(matches!(
        declare(&db, &[SOURCE, TOTALS, DOUBLED]).await,
        TopologyDeclaration::Unchanged
    ));
    let latest = version_count(storage.path()) as u64;
    assert!(is_own_bootstrap(storage.path(), latest));
    migrate_running(&db, SINCE_CUT).await;
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    await_namespace_released(storage.path()).await;
    let db = open(storage.path(), DELIVERY, &[SOURCE, TOTALS, DOUBLED]).await;
    db.start()
        .await
        .expect("the declared definitions restart the migrated topology");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_declaration_runs_at_the_next_start_and_can_be_abandoned() {
    let storage = tempfile::tempdir().unwrap();
    let uncataloged = open(storage.path(), DELIVERY, &[SOURCE, TOTALS]).await;
    assert!(matches!(
        declare(&uncataloged, &[SOURCE, TOTALS, SINCE_CUT]).await,
        TopologyDeclaration::Uncataloged
    ));
    uncataloged.shutdown().await.expect("shutdown");
    drop(uncataloged);
    await_namespace_released(storage.path()).await;
    let parent_count = committed_parent(storage.path(), &[SOURCE, TOTALS]).await;

    let db = open(storage.path(), DELIVERY, &[SOURCE]).await;
    assert_declaration_refused(
        &db,
        &[SOURCE, TOTALS, SINCE_CUT],
        "before issuing definitions",
    )
    .await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    let receipt = declare_migrating(&db, &[SOURCE, TOTALS, SINCE_CUT]).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Committed);
    db.abandon_topology_migration().await.expect("abandon");
    db.shutdown().await.expect("shutdown");
    drop(db);
    let db = reopen(storage.path()).await;
    for definition in [SOURCE, TOTALS] {
        db.execute(definition).await.expect(definition);
    }
    let error = db
        .execute(SINCE_CUT)
        .await
        .expect_err("the abandoned declaration does not restate the restored definitions")
        .to_string();
    assert!(error.contains("LDB-6043"), "{error}");
    db.shutdown().await.expect("shutdown");
    drop(db);

    // A process that exits between recording a declaration and starting it leaves the record;
    // the same definitions then restate it and the start continues the checkpoint.
    let db = reopen(storage.path()).await;
    declare_migrating(&db, &[SOURCE, TOTALS, SINCE_CUT]).await;
    db.shutdown().await.expect("shutdown");
    drop(db);
    let db = reopen(storage.path()).await;
    assert!(matches!(
        declare(&db, &[SOURCE, TOTALS, SINCE_CUT]).await,
        TopologyDeclaration::Unchanged
    ));
    for definition in [SOURCE, TOTALS, SINCE_CUT] {
        db.execute(definition).await.expect(definition);
    }
    assert_continues_from(&db, parent_count).await;
    db.shutdown().await.expect("shutdown");
}
