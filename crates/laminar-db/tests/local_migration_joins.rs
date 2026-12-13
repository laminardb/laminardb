//! Kept interval and temporal joins carry their state through a local topology migration. After
//! it, an interval join, alone and as a chain split into stages, counts exactly the matches of the
//! rows its inputs committed, and a temporal join prices every trade with the version its input
//! committed. This holds offline, live, through a declaration and across a `kill -9` at any point
//! of a live migration. An added join, a new reader of a kept temporal right input, and an added
//! stateful reader of a retracting join are refused and record nothing; a dropped join and its
//! input lose their state and the rest continues.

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
#[path = "common/local_migration.rs"]
mod local_migration;
#[path = "common/timed_rows.rs"]
mod timed_rows;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use checkpointed_db::{checkpoint, open_built};
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{LaminarDB, TopologyDeclaration, TopologyMigrationPhase};
use live_migration_kills::{
    kill_live_migrating_child, live_child_paths, migrate_until_killed, LiveKillPoint,
};
use local_catalog::{await_namespace_released, version_count};
use local_migration::{
    assert_migration_refused, committed_row, committed_row_eventually, migrate_running, wait_for,
};
use timed_rows::source;
use timed_rows::InputMode::{Append, Upsert};

const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;
/// Trades the parent commits before it migrates, and the migrated pipeline commits after it.
const TRADES_PER_PHASE: i64 = 300;
/// Rows each second of trades, quotes and fills, and of prices. Event time keeps pace with the
/// wall clock, so a row's sequence number counts these intervals.
const TRADE_RATE: u32 = 100;
const PRICE_RATE: u32 = 10;
/// Quotes a trade pairs with: those of the second after it.
const PAIR_SPAN: i64 = TRADE_RATE as i64;
/// Quotes and fills a trade forms triples with: those of the 100 ms after it.
const TRIPLE_SPAN: i64 = TRADE_RATE as i64 / 10;
/// Trades priced by each price, the latest at or before them.
const TRADES_PER_PRICE: i64 = (TRADE_RATE / PRICE_RATE) as i64;
const CHILD_TEST: &str = "live_migrating_join_child";

const PAIRS: &str = "CREATE STREAM pairs AS SELECT t.seq AS trade, q.seq AS quote \
                     FROM trades t JOIN quotes q \
                     ON t.id = q.id AND q.ts BETWEEN t.ts AND t.ts + INTERVAL '1' SECOND";
const TRIPLE_COUNT: &str = "CREATE MATERIALIZED VIEW triple_count AS SELECT COUNT(*) AS n \
                            FROM trades t \
                            JOIN quotes q ON t.id = q.id \
                            AND q.ts BETWEEN t.ts AND t.ts + INTERVAL '100' MILLISECOND \
                            JOIN fills f ON t.id = f.id \
                            AND f.ts BETWEEN t.ts AND t.ts + INTERVAL '100' MILLISECOND";
const PRICED: &str = "CREATE STREAM priced AS SELECT t.seq AS trade, p.seq AS price \
                      FROM trades t LEFT JOIN prices FOR SYSTEM_TIME AS OF t.ts AS p \
                      ON t.id = p.id";
const PRICED_COUNT: &str = "CREATE MATERIALIZED VIEW priced_count AS SELECT COUNT(*) AS n, \
                            SUM(CASE WHEN price = trade / 10 THEN 0 ELSE 1 END) AS mispriced \
                            FROM priced";
const BUCKETS: &str = "CREATE STREAM trade_buckets AS SELECT seq % 4 AS bucket, COUNT(*) AS n \
                       FROM trades GROUP BY seq % 4 EMIT CHANGES";
const TRADE_LOG: &str = "CREATE MATERIALIZED VIEW trade_log AS SELECT seq, ts FROM trades \
                         WITH (retention = 'unbounded')";
/// A view seeded from a kept changelog, and one that starts at the cut over a kept join.
const ADDED: [&str; 2] = [
    "CREATE MATERIALIZED VIEW bucket_total AS SELECT SUM(n) AS n FROM trade_buckets",
    "CREATE MATERIALIZED VIEW pairs_since AS SELECT COUNT(*) AS n FROM pairs",
];
const INTERVAL_COUNTS: &str = "SELECT t.n, q.n, f.n, p.n, x.n FROM trade_count t \
                               CROSS JOIN quote_count q CROSS JOIN fill_count f \
                               CROSS JOIN pair_count p CROSS JOIN triple_count x";
const TEMPORAL_COUNTS: &str = "SELECT t.n, p.n, c.n, c.mispriced FROM trade_count t \
                               CROSS JOIN price_count p CROSS JOIN priced_count c";

fn count_view(view: &str, source: &str) -> String {
    format!("CREATE MATERIALIZED VIEW {view} AS SELECT COUNT(*) AS n FROM {source}")
}

fn parent_ddl() -> Vec<String> {
    let mut ddl = vec![
        source("trades", TRADE_RATE, None, Append),
        source("quotes", TRADE_RATE, None, Append),
        source("fills", TRADE_RATE, None, Append),
        source("prices", PRICE_RATE, Some("id"), Append),
        count_view("trade_count", "trades"),
        count_view("quote_count", "quotes"),
        count_view("fill_count", "fills"),
        count_view("price_count", "prices"),
        PAIRS.to_owned(),
        count_view("pair_count", "pairs"),
    ];
    ddl.extend([TRIPLE_COUNT, PRICED, PRICED_COUNT, BUCKETS, TRADE_LOG].map(String::from));
    ddl
}

async fn open(storage: &Path, ddl: &[impl AsRef<str>]) -> Arc<LaminarDB> {
    open_built(
        || {
            checkpointed_db::builder(storage, DELIVERY)
                .register_connector(timed_rows::register)
                .temporal_join_idle_history_retention(Duration::from_secs(60))
        },
        ddl,
    )
    .await
}

async fn reopen(storage: &Path) -> Arc<LaminarDB> {
    await_namespace_released(storage).await;
    open(storage, &[] as &[&str]).await
}

/// Checkpoints until `trade_count` commits at least `trades`, and returns the committed counts.
async fn commit_until(db: &LaminarDB, trades: i64) -> Vec<i64> {
    wait_for(
        &format!("the pipeline never committed {trades} trades"),
        Duration::from_millis(100),
        async || {
            checkpoint(db).await;
            committed_row(db, INTERVAL_COUNTS)
                .await
                .filter(|counts| counts[0] >= trades)
        },
    )
    .await
}

/// How many of the rows `0..rows` fall in `row..=row + span`.
fn within(row: i64, rows: i64, span: i64) -> i64 {
    (rows.min(row + span + 1) - row).max(0)
}

/// Checks at the committed cut `counts` read with [`INTERVAL_COUNTS`] that both interval joins
/// counted every match of their inputs' committed rows.
fn assert_interval_joins_exact(counts: &[i64]) {
    let [trades, quotes, fills, pairs, triples] = counts[..] else {
        panic!("interval counts {counts:?}");
    };
    let expected_pairs: i64 = (0..trades)
        .map(|trade| within(trade, quotes, PAIR_SPAN))
        .sum();
    let expected_triples: i64 = (0..trades)
        .map(|trade| within(trade, quotes, TRIPLE_SPAN) * within(trade, fills, TRIPLE_SPAN))
        .sum();
    assert_eq!(
        (pairs, triples),
        (expected_pairs, expected_triples),
        "{trades} trades, {quotes} quotes and {fills} fills"
    );
}

/// Checks at the latest committed cut that the temporal join priced every trade it emitted with
/// the price its input committed for it, and emitted each trade the committed prices' watermark
/// has passed.
async fn assert_temporal_join_exact(db: &LaminarDB) {
    let counts = committed_row(db, TEMPORAL_COUNTS)
        .await
        .expect("temporal counts");
    let [trades, prices, priced, mispriced] = counts[..] else {
        panic!("temporal counts {counts:?}");
    };
    assert_eq!(mispriced, 0, "{counts:?}");
    assert_eq!(
        priced,
        trades.min((prices - 1) * TRADES_PER_PRICE),
        "{trades} trades and {prices} prices"
    );
}

async fn assert_joins_exact(db: &LaminarDB, trades: i64) {
    assert_interval_joins_exact(&commit_until(db, trades).await);
    assert_temporal_join_exact(db).await;
}

/// Checks that the joins stay exact while their inputs commit another [`TRADES_PER_PHASE`] trades.
async fn assert_joins_exact_for_another_phase(db: &LaminarDB) {
    let committed = commit_until(db, 0).await[0];
    assert_joins_exact(db, committed + TRADES_PER_PHASE).await;
}

/// Checks that the views the migration added work: the seeded view counts every trade, and the
/// view over the kept join counts only matches made after the cut.
async fn assert_added_views_count(db: &LaminarDB) {
    let row = committed_row(
        db,
        "SELECT b.n, t.n, s.n, p.n FROM bucket_total b CROSS JOIN trade_count t \
         CROSS JOIN pairs_since s CROSS JOIN pair_count p",
    )
    .await
    .expect("the added views committed");
    let [buckets, trades, pairs_since, pairs] = row[..] else {
        panic!("added counts {row:?}");
    };
    assert_eq!(buckets, trades, "the seeded view counts every trade");
    assert!(
        0 < pairs_since && pairs_since < pairs,
        "{pairs_since} of {pairs} pairs"
    );
}

fn migrated_ddl() -> Vec<String> {
    let mut ddl = parent_ddl();
    ddl.extend(ADDED.map(String::from));
    ddl
}

fn added_script() -> String {
    ADDED.join(";\n")
}

#[derive(Clone, Copy)]
enum Migration {
    Offline,
    Live,
    Declared,
}

/// Commits a parent, migrates it as `migration` says, and checks the joins stay exact after the
/// migration and after a restart from the migrated pipeline's own checkpoint.
async fn kept_joins_carry_their_state(migration: Migration) {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), &parent_ddl()).await;
    db.start().await.expect("start");
    assert_joins_exact(&db, TRADES_PER_PHASE).await;
    let db = match migration {
        Migration::Live => {
            let receipt = migrate_running(&db, &added_script()).await;
            assert_eq!(receipt.phase, TopologyMigrationPhase::Active);
            db
        }
        Migration::Offline => {
            db.shutdown().await.expect("shutdown");
            let db = reopen(storage.path()).await;
            let receipt = db.migrate_topology(&added_script()).await.expect("migrate");
            assert_eq!(receipt.phase, TopologyMigrationPhase::Committed);
            db.start().await.expect("start the migrated pipeline");
            db
        }
        Migration::Declared => {
            db.shutdown().await.expect("shutdown");
            let db = reopen(storage.path()).await;
            let declared = db
                .declare_topology(&migrated_ddl().join(";\n"))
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
    assert_joins_exact_for_another_phase(&db).await;
    assert_added_views_count(&db).await;
    db.shutdown().await.expect("shutdown");

    // The migrated pipeline's own checkpoints carry the joins on.
    await_namespace_released(storage.path()).await;
    let db = open(storage.path(), &migrated_ddl()).await;
    db.start().await.expect("restart");
    assert_joins_exact_for_another_phase(&db).await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_joins_carry_their_state_offline() {
    kept_joins_carry_their_state(Migration::Offline).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_joins_carry_their_state_live() {
    kept_joins_carry_their_state(Migration::Live).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_joins_carry_their_state_declared() {
    kept_joins_carry_their_state(Migration::Declared).await;
}

/// Child role: commit a parent, migrate it while it runs, then checkpoint until killed. The
/// marker file is created just before the migration starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_migrating_join_child() {
    let Some((storage, marker)) = live_child_paths() else {
        return;
    };
    let db = open(&storage, &parent_ddl()).await;
    db.start().await.expect("start");
    commit_until(&db, TRADES_PER_PHASE).await;
    migrate_until_killed(&db, &marker, &added_script()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_migration_killed_at_any_point_keeps_the_joins_exact() {
    for kill_point in [
        LiveKillPoint::Started,
        LiveKillPoint::CheckpointTaken,
        LiveKillPoint::Recorded,
        LiveKillPoint::TargetCommitted,
    ] {
        let storage = tempfile::tempdir().unwrap();
        let is_recorded = kill_live_migrating_child(storage.path(), CHILD_TEST, kill_point).await;
        assert_eq!(
            is_recorded,
            kill_point.is_after_recording(),
            "the kill missed its window"
        );
        let db = open(storage.path(), &parent_ddl()).await;
        db.start().await.expect("start after the kill");
        assert_joins_exact_for_another_phase(&db).await;
        if is_recorded {
            assert_added_views_count(&db).await;
        }
        db.shutdown().await.expect("shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn added_joins_and_readers_of_kept_join_inputs_are_refused() {
    let storage = tempfile::tempdir().unwrap();
    let parent = [
        source("trades", TRADE_RATE, None, Append),
        source("prices", PRICE_RATE, Some("id"), Upsert),
        source("marks", TRADE_RATE, Some("id, ts"), Upsert),
        PRICED.to_owned(),
        "CREATE STREAM marked AS SELECT t.seq AS trade, m.seq AS mark FROM trades t \
         JOIN marks m ON t.id = m.id AND m.ts BETWEEN t.ts AND t.ts + INTERVAL '1' SECOND"
            .to_owned(),
        count_view("trade_count", "trades"),
    ];
    let db = open(storage.path(), &parent).await;
    db.start().await.expect("start");
    committed_row_eventually(&db, "SELECT n FROM trade_count").await;
    db.shutdown().await.expect("shutdown");

    let db = reopen(storage.path()).await;
    let quotes = source("quotes", TRADE_RATE, None, Append);
    for (sql, reason) in [
        (
            format!(
                "{quotes}; CREATE STREAM quoted AS SELECT t.seq AS trade FROM trades t \
                 JOIN quotes q ON t.id = q.id AND q.ts BETWEEN t.ts AND t.ts + INTERVAL '1' SECOND"
            ),
            "keeps state that cannot start empty",
        ),
        (
            "CREATE STREAM repriced AS SELECT t.seq AS trade, p.seq AS price FROM trades t \
             LEFT JOIN prices FOR SYSTEM_TIME AS OF t.ts AS p ON t.id = p.id"
                .to_owned(),
            "keeps state that cannot start empty",
        ),
        (
            "CREATE STREAM price_rows AS SELECT seq FROM prices".to_owned(),
            "non-temporal-right consumer",
        ),
        ("DROP STREAM priced".to_owned(), "is not exclusive"),
        (
            "CREATE MATERIALIZED VIEW mark_count AS SELECT COUNT(*) AS n FROM marked".to_owned(),
            "keeps no rows to seed it from",
        ),
        (
            "CREATE STREAM mark_total AS SELECT COUNT(*) AS n FROM marked".to_owned(),
            "changes to rows from before the checkpoint",
        ),
    ] {
        assert_migration_refused(&db, &sql, reason).await;
    }
    assert_eq!(version_count(storage.path()), 1);
    db.start()
        .await
        .expect("the parent pipeline starts unchanged");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_join_and_its_input_lose_their_state_and_the_rest_continues() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), &parent_ddl()).await;
    db.start().await.expect("start");
    assert_joins_exact(&db, TRADES_PER_PHASE).await;
    migrate_running(
        &db,
        "DROP MATERIALIZED VIEW priced_count; DROP STREAM priced; \
         DROP MATERIALIZED VIEW price_count; DROP SOURCE prices",
    )
    .await;
    let migrated = commit_until(&db, 0).await[0];
    assert_interval_joins_exact(&commit_until(&db, migrated + TRADES_PER_PHASE).await);
    db.execute("SELECT n FROM priced_count")
        .await
        .expect_err("the dropped view is gone");
    db.shutdown().await.expect("shutdown");
}
