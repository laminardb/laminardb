//! Tables through a local topology migration. A kept table keeps the rows it loaded, an added one
//! loads its snapshot when the migrated pipeline starts, and a dropped one is forgotten, so adding
//! it again loads it again. Readers added over kept and added tables, whole or read on demand,
//! start at the cut. This holds offline, live, through a declaration and across a `kill -9` at any
//! point of a live migration. Replacing a table, changing a kept one, and dropping one a kept
//! stream reads are refused and record nothing. A table without a connector, which a checkpointed
//! database never fills, is not part of the pipeline: it is added or dropped only together with a
//! change to the pipeline.

// Its plain opener serves other tests.
#[allow(dead_code)]
#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;
// Its child process serves these tests, not its pipeline runner or table location.
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
// Its kill point at the migrated pipeline's open sink epoch serves exactly-once tests only.
#[allow(dead_code)]
#[path = "common/live_migration_kills.rs"]
mod live_migration_kills;
// Its version reader serves the kill points.
#[allow(dead_code)]
#[path = "common/local_catalog.rs"]
mod local_catalog;
// Its timestamped reads serve other tests.
#[allow(dead_code)]
#[path = "common/local_migration.rs"]
mod local_migration;
#[path = "common/table_snapshots.rs"]
mod table_snapshots;
// Keyed upserts serve other tests.
#[allow(dead_code)]
#[path = "common/timed_rows.rs"]
mod timed_rows;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use checkpointed_db::open_built;
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{LaminarDB, TopologyDeclaration, TopologyMigrationPhase};
use live_migration_kills::{
    kill_live_migration_at, live_child_paths, migrate_until_killed, LiveKillPoint,
};
use local_catalog::{await_namespace_released, version_count};
use local_migration::{
    assert_migration_refused, committed_row, committed_row_eventually, committed_row_reaching,
    migrate_running, wait_for,
};
use table_snapshots::{loads, lookup_table, on_demand_table, reference_table, ON_DEMAND_TIER};
use timed_rows::source;
use timed_rows::InputMode::Append;

const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;
const TRADE_RATE: u32 = 100;
const CHILD_TEST: &str = "live_migrating_table_child";

/// Trades, and the readers of the parent's tables: `tiers`, loaded whole, and `venues`, read on
/// demand. Each reader's view counts its rows and the lowest and highest tier they carry.
const PARENT_COUNTS: &str = "SELECT c.n, t.n, t.low, t.high, r.n, r.low, r.high \
                             FROM trade_count c CROSS JOIN tiered_total t \
                             CROSS JOIN routed_total r";
/// The readers a migration adds: of the added `grades`, loaded whole, `allowlist`, a reference
/// table, and `desks`, read on demand, and of the kept `tiers` and `venues`.
const ADDED_COUNTS: &str = "SELECT g.n, g.low, g.high, a.n, d.n, d.low, d.high, \
                            rt.n, rt.low, rt.high, rr.n, rr.low, rr.high \
                            FROM graded_total g CROSS JOIN allowed_count a \
                            CROSS JOIN desked_total d CROSS JOIN retiered_total rt \
                            CROSS JOIN rerouted_total rr";

/// The file a table loaded from `snapshot-rows` counts its loads in.
fn loads_file(storage: &Path, table: &str) -> PathBuf {
    storage.join(format!("{table}.loads"))
}

fn reader(stream: &str, table: &str) -> [String; 2] {
    [
        format!(
            "CREATE STREAM {stream} AS SELECT t.seq, x.tier FROM trades t \
             JOIN {table} x ON t.id = x.id"
        ),
        format!(
            "CREATE MATERIALIZED VIEW {stream}_total AS \
             SELECT COUNT(*) AS n, MIN(tier) AS low, MAX(tier) AS high FROM {stream}"
        ),
    ]
}

fn parent_ddl(storage: &Path) -> Vec<String> {
    let mut ddl = vec![
        source("trades", TRADE_RATE, None, Append),
        "CREATE MATERIALIZED VIEW trade_count AS SELECT COUNT(*) AS n FROM trades".to_owned(),
        lookup_table("tiers", &loads_file(storage, "tiers")),
        on_demand_table("venues"),
    ];
    ddl.extend(reader("tiered", "tiers"));
    ddl.extend(reader("routed", "venues"));
    ddl
}

fn added_ddl(storage: &Path) -> Vec<String> {
    let mut ddl = vec![
        lookup_table("grades", &loads_file(storage, "grades")),
        reference_table("allowlist", &loads_file(storage, "allowlist")),
        "CREATE STREAM allowed AS SELECT seq FROM trades \
         WHERE id IN (SELECT id FROM allowlist)"
            .to_owned(),
        "CREATE MATERIALIZED VIEW allowed_count AS SELECT COUNT(*) AS n FROM allowed".to_owned(),
        on_demand_table("desks"),
    ];
    for (stream, table) in [
        ("graded", "grades"),
        ("desked", "desks"),
        ("retiered", "tiers"),
        ("rerouted", "venues"),
    ] {
        ddl.extend(reader(stream, table));
    }
    ddl
}

fn added_script(storage: &Path) -> String {
    added_ddl(storage).join("; ")
}

fn migrated_ddl(storage: &Path) -> Vec<String> {
    let mut ddl = parent_ddl(storage);
    ddl.extend(added_ddl(storage));
    ddl
}

async fn open(storage: &Path, ddl: &[impl AsRef<str>]) -> Arc<LaminarDB> {
    open_built(
        || {
            checkpointed_db::builder(storage, DELIVERY).register_connector(|registry| {
                timed_rows::register(registry)?;
                table_snapshots::register(registry)
            })
        },
        ddl,
    )
    .await
}

async fn reopen(storage: &Path) -> Arc<LaminarDB> {
    await_namespace_released(storage).await;
    open(storage, &[] as &[&str]).await
}

/// The columns of [`PARENT_COUNTS`] that count rows: trades and each reader's rows.
const PARENT_COUNT_COLUMNS: [usize; 3] = [0, 1, 4];
/// The columns of [`ADDED_COUNTS`] that count each added reader's rows.
const ADDED_COUNT_COLUMNS: [usize; 5] = [0, 3, 4, 7, 10];

/// Checkpoints until `sql` commits a row whose count `columns` each exceed the matching count in
/// `past`, and returns the row with those counts.
async fn commit_past<const N: usize>(
    db: &LaminarDB,
    sql: &str,
    columns: [usize; N],
    past: [i64; N],
) -> (Vec<i64>, [i64; N]) {
    let row = wait_for(
        &format!("{sql} never committed past {past:?}"),
        Duration::from_millis(100),
        async || {
            checkpointed_db::checkpoint(db).await;
            committed_row(db, sql).await.filter(|row| {
                columns
                    .iter()
                    .zip(past)
                    .all(|(&column, count)| row[column] > count)
            })
        },
    )
    .await;
    let counts = columns.map(|column| row[column]);
    (row, counts)
}

/// Checks the parent's readers once each has committed rows past its `past` count: `tiers` holds
/// its first load, and `venues` answers on demand. Returns the counts committed.
async fn assert_parent_readers(db: &LaminarDB, storage: &Path, past: [i64; 3]) -> [i64; 3] {
    let (row, counts) = commit_past(db, PARENT_COUNTS, PARENT_COUNT_COLUMNS, past).await;
    let [_, _, low, high, _, routed_low, routed_high] = row[..] else {
        panic!("{row:?}");
    };
    assert_eq!((low, high), (1, 1), "tiers keeps its first load");
    assert_eq!((routed_low, routed_high), (ON_DEMAND_TIER, ON_DEMAND_TIER));
    assert_eq!(
        loads(&loads_file(storage, "tiers")),
        1,
        "tiers never reloads"
    );
    counts
}

/// Checks the readers a migration added once each has committed rows past its `past` count:
/// `grades` holds the load `grades_load`, the kept `tiers` its first load, and both on-demand
/// tables answer. Returns the counts committed.
async fn assert_added_readers(
    db: &LaminarDB,
    storage: &Path,
    grades_load: i64,
    past: [i64; 5],
) -> [i64; 5] {
    let (row, counts) = commit_past(db, ADDED_COUNTS, ADDED_COUNT_COLUMNS, past).await;
    let [_, graded_low, graded_high, _, _, desked_low, desked_high, _, retiered_low, retiered_high, _, rerouted_low, rerouted_high] =
        row[..]
    else {
        panic!("{row:?}");
    };
    assert_eq!((graded_low, graded_high), (grades_load, grades_load));
    assert_eq!(loads(&loads_file(storage, "grades")), grades_load);
    assert_eq!(
        (retiered_low, retiered_high),
        (1, 1),
        "tiers keeps its first load"
    );
    for (low, high) in [(desked_low, desked_high), (rerouted_low, rerouted_high)] {
        assert_eq!((low, high), (ON_DEMAND_TIER, ON_DEMAND_TIER));
    }
    counts
}

#[derive(Clone, Copy)]
enum Migration {
    Offline,
    Live,
    Declared,
}

/// Commits a parent, migrates it as `migration` says, and checks every reader after the
/// migration and after a restart from the migrated pipeline's own checkpoint, which loads nothing
/// again.
async fn kept_and_added_tables(migration: Migration) {
    let storage = tempfile::tempdir().unwrap();
    let storage = storage.path();
    let db = open(storage, &parent_ddl(storage)).await;
    db.start().await.expect("start");
    let parent = assert_parent_readers(&db, storage, [0; 3]).await;
    let db = match migration {
        Migration::Live => {
            let receipt = migrate_running(&db, &added_script(storage)).await;
            assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
            db
        }
        Migration::Offline => {
            db.shutdown().await.expect("shutdown");
            let db = reopen(storage).await;
            let receipt = db
                .migrate_topology(&added_script(storage))
                .await
                .expect("migrate");
            assert_eq!(receipt.phase, TopologyMigrationPhase::Committed);
            db.start().await.expect("start the migrated pipeline");
            db
        }
        Migration::Declared => {
            db.shutdown().await.expect("shutdown");
            let db = reopen(storage).await;
            let declared = db
                .declare_topology(&migrated_ddl(storage).join(";\n"))
                .await
                .expect("declare");
            assert!(
                matches!(declared, TopologyDeclaration::Migrated(_)),
                "{declared:?}"
            );
            db.start().await.expect("start the declared pipeline");
            db
        }
    };
    let counts = assert_migrated_readers(&db, storage, (parent, [0; 5])).await;
    db.shutdown().await.expect("shutdown");

    await_namespace_released(storage).await;
    let db = open(storage, &migrated_ddl(storage)).await;
    db.start().await.expect("restart");
    assert_migrated_readers(&db, storage, counts).await;
    db.shutdown().await.expect("shutdown");
}

/// The committed counts of the parent's readers and of the readers a migration added.
type ReaderCounts = ([i64; 3], [i64; 5]);

/// Checks every reader of the migrated pipeline past its `past` count, with each added table
/// loaded once, and returns the counts committed.
async fn assert_migrated_readers(
    db: &LaminarDB,
    storage: &Path,
    (parent, added): ReaderCounts,
) -> ReaderCounts {
    let parent = assert_parent_readers(db, storage, parent).await;
    let added = assert_added_readers(db, storage, 1, added).await;
    assert_eq!(loads(&loads_file(storage, "allowlist")), 1);
    (parent, added)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_and_added_tables_offline() {
    kept_and_added_tables(Migration::Offline).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_and_added_tables_live() {
    kept_and_added_tables(Migration::Live).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_and_added_tables_declared() {
    kept_and_added_tables(Migration::Declared).await;
}

/// Child role: commit a parent, migrate it while it runs, then checkpoint until killed. The
/// marker file is created just before the migration starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_migrating_table_child() {
    let Some((storage, marker)) = live_child_paths() else {
        return;
    };
    let db = open(&storage, &parent_ddl(&storage)).await;
    db.start().await.expect("start");
    committed_row_reaching(&db, PARENT_COUNTS, 1).await;
    migrate_until_killed(&db, &storage, &marker, &added_script(&storage)).await;
}

/// Whatever the kill interrupts, the kept `tiers` never loads again. Once the migration is
/// recorded, the added `grades` loads at each start until the migrated pipeline commits, so a kill
/// after the migrated pipeline started loads it again, and its reader's committed rows all carry
/// the load that commit holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_migration_killed_at_any_point_keeps_kept_tables_and_loads_added_ones_once() {
    for kill_point in [
        LiveKillPoint::Started,
        LiveKillPoint::CheckpointTaken,
        LiveKillPoint::Recorded,
        LiveKillPoint::TargetStarted,
        LiveKillPoint::TargetCommitted,
    ] {
        let storage = kill_live_migration_at(CHILD_TEST, kill_point).await;
        let storage = storage.path();
        let db = open(storage, &parent_ddl(storage)).await;
        db.start().await.expect("start after the kill");
        let restored = restored_counts(&db, PARENT_COUNTS, PARENT_COUNT_COLUMNS).await;
        assert_parent_readers(&db, storage, restored).await;
        if kill_point.is_after_recording() {
            let (grades_load, restored) = match kill_point {
                LiveKillPoint::TargetStarted => (2, [0; 5]),
                LiveKillPoint::TargetCommitted => (
                    1,
                    restored_counts(&db, ADDED_COUNTS, ADDED_COUNT_COLUMNS).await,
                ),
                _ => (loads(&loads_file(storage, "grades")), [0; 5]),
            };
            assert_added_readers(&db, storage, grades_load, restored).await;
        }
        db.shutdown().await.expect("shutdown");
    }
}

/// The counts in `columns` of `sql` at the cut a start restored, or zeros without one.
async fn restored_counts<const N: usize>(
    db: &LaminarDB,
    sql: &str,
    columns: [usize; N],
) -> [i64; N] {
    committed_row(db, sql)
        .await
        .map_or([0; N], |row| columns.map(|column| row[column]))
}

/// Dropping every table leaves the rest running and restartable; a later migration that adds one
/// of them again loads it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_tables_are_forgotten_and_a_table_added_again_loads_again() {
    let storage = tempfile::tempdir().unwrap();
    let storage = storage.path();
    let db = open(storage, &parent_ddl(storage)).await;
    db.start().await.expect("start");
    let [trades, ..] = assert_parent_readers(&db, storage, [0; 3]).await;
    let receipt = migrate_running(
        &db,
        "DROP MATERIALIZED VIEW tiered_total; DROP STREAM tiered; DROP LOOKUP TABLE tiers; \
         DROP MATERIALIZED VIEW routed_total; DROP STREAM routed; DROP LOOKUP TABLE venues",
    )
    .await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    let trades = committed_row_reaching(&db, "SELECT n FROM trade_count", trades + 1)
        .await
        .1[0];
    db.shutdown().await.expect("shutdown");

    await_namespace_released(storage).await;
    let db = open(storage, &parent_ddl(storage)[..2]).await;
    db.start().await.expect("restart without tables");
    committed_row_reaching(&db, "SELECT n FROM trade_count", trades + 1).await;
    let mut script = vec![lookup_table("tiers", &loads_file(storage, "tiers"))];
    script.extend(reader("tiered", "tiers"));
    migrate_running(&db, &script.join("; ")).await;
    let counts = committed_row_eventually(&db, "SELECT n, low, high FROM tiered_total").await;
    assert_eq!(counts[1..], [2, 2], "tiers added again loads again");
    assert_eq!(loads(&loads_file(storage, "tiers")), 2);
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_changed_and_still_read_tables_are_refused() {
    let storage = tempfile::tempdir().unwrap();
    let storage = storage.path();
    let db = open(storage, &parent_ddl(storage)).await;
    db.start().await.expect("start");
    let parent = assert_parent_readers(&db, storage, [0; 3]).await;
    db.shutdown().await.expect("shutdown");

    let db = reopen(storage).await;
    let tiers = lookup_table("tiers", &loads_file(storage, "tiers"));
    for (sql, reason) in [
        (
            format!("DROP LOOKUP TABLE tiers; {tiers}"),
            "cannot be replaced in one migration",
        ),
        (
            tiers.replacen("CREATE", "CREATE OR REPLACE", 1),
            "is not atomic",
        ),
        ("DROP LOOKUP TABLE tiers".to_owned(), "tiered"),
    ] {
        assert_migration_refused(&db, &sql, reason).await;
    }
    let mut changed = parent_ddl(storage);
    changed[2] = lookup_table("tiers", &loads_file(storage, "other"));
    let error = db
        .declare_topology(&changed.join(";\n"))
        .await
        .expect_err("a declaration that changes a kept table is refused")
        .to_string();
    assert!(error.contains("tiers"), "{error}");
    assert_eq!(version_count(storage), 1);
    db.start()
        .await
        .expect("the parent pipeline starts unchanged");
    assert_parent_readers(&db, storage, parent).await;
    db.shutdown().await.expect("shutdown");
}

/// `CREATE TABLE name` and `CREATE LOOKUP TABLE name`, without a connector.
fn unloaded_tables(table: &str, lookup_table: &str) -> [String; 2] {
    [
        format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY)"),
        format!(
            "CREATE LOOKUP TABLE {lookup_table} (id BIGINT NOT NULL, PRIMARY KEY (id)) \
             WITH ('connector' = 'static')"
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_without_a_connector_change_only_with_the_pipeline() {
    let storage = tempfile::tempdir().unwrap();
    let storage = storage.path();
    let mut parent = parent_ddl(storage);
    parent.extend(unloaded_tables("held", "fixed"));
    let db = open(storage, &parent).await;
    db.start().await.expect("start");
    let counts = assert_parent_readers(&db, storage, [0; 3]).await;

    let [extra, extra_lookup] = unloaded_tables("extra", "extra_lookup");
    for sql in [
        extra.clone(),
        extra_lookup,
        "DROP TABLE held".to_owned(),
        "DROP LOOKUP TABLE fixed".to_owned(),
    ] {
        assert_migration_refused(&db, &sql, "leaves the pipeline unchanged").await;
    }
    let mut declared = parent.clone();
    declared.push(extra.clone());
    let error = db
        .declare_topology(&declared.join(";\n"))
        .await
        .expect_err("declaring an added table without a connector alone is refused")
        .to_string();
    assert!(error.contains("leaves the pipeline unchanged"), "{error}");
    assert_eq!(version_count(storage), 1);

    let reader = "CREATE STREAM extra_reader AS SELECT seq FROM trades \
                  WHERE id IN (SELECT id FROM extra)";
    let receipt =
        migrate_running(&db, &format!("DROP LOOKUP TABLE fixed; {extra}; {reader}")).await;
    assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
    let counts = assert_parent_readers(&db, storage, counts).await;
    db.shutdown().await.expect("shutdown");

    await_namespace_released(storage).await;
    let mut migrated = parent_ddl(storage);
    migrated.extend([
        "CREATE TABLE held (id BIGINT PRIMARY KEY)".to_owned(),
        extra,
    ]);
    migrated.push(reader.to_owned());
    let db = open(storage, &migrated).await;
    db.start().await.expect("restart");
    assert_parent_readers(&db, storage, counts).await;
    db.shutdown().await.expect("shutdown");
}
