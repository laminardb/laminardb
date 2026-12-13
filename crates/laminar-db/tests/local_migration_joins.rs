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
#[path = "common/timed_rows.rs"]
mod timed_rows;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array};
use checkpointed_db::{checkpoint, open_built};
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{
    CommittedRead, ExecuteResult, LaminarDB, ReadLevel, TopologyDeclaration,
    TopologyMigrationPhase, TopologyMigrationReceipt,
};
use live_migration_kills::{kill_live_migrating_child, live_child_paths, LiveKillPoint};
use local_catalog::{await_namespace_released, version_count};
use timed_rows::source;
use timed_rows::Delivery::{Append, Upsert};

const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;
const DEADLINE: Duration = Duration::from_secs(90);
/// Trades the parent commits before it migrates, and the migrated pipeline commits after it.
const TRADES_PER_PHASE: i64 = 300;
/// Quotes and fills arrive every 10 ms, as trades do: a quote joins the trades of the second
/// before it, a fill those of the 100 ms before it.
const QUOTE_SPAN: i64 = 100;
const FILL_SPAN: i64 = 10;
/// A price arrives every 100 ms, so a trade takes the price of its tenth.
const TRADES_PER_PRICE: i64 = 10;
const CHILD_TEST: &str = "live_migrating_join_child";

const PAIRS: &str = "CREATE STREAM pairs AS SELECT t.seq AS trade, q.seq AS quote \
                     FROM trades t JOIN quotes q \
                     ON t.id = q.id AND q.ts BETWEEN t.ts AND t.ts + INTERVAL '1' SECOND";
const PAIR_COUNT: &str = "CREATE MATERIALIZED VIEW pair_count AS SELECT COUNT(*) AS n FROM pairs";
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
const TRADE_LOG: &str = "CREATE MATERIALIZED VIEW trade_log AS SELECT seq, ts FROM trades";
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
        source("trades", 100, 10, None, Append),
        source("quotes", 100, 10, None, Append),
        source("fills", 100, 10, None, Append),
        source("prices", 10, 100, Some("id"), Append),
        count_view("trade_count", "trades"),
        count_view("quote_count", "quotes"),
        count_view("fill_count", "fills"),
        count_view("price_count", "prices"),
    ];
    ddl.extend(
        [
            PAIRS,
            PAIR_COUNT,
            TRIPLE_COUNT,
            PRICED,
            PRICED_COUNT,
            BUCKETS,
            TRADE_LOG,
        ]
        .map(String::from),
    );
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

/// The first row's integer columns at the latest committed cut, or `None` before every view of
/// `sql` has committed a row.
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

/// Checkpoints until `trade_count` commits at least `trades`, and returns the committed counts.
async fn commit_until(db: &LaminarDB, trades: i64) -> Vec<i64> {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        checkpoint(db).await;
        if let Some(counts) = committed_row(db, INTERVAL_COUNTS).await {
            if counts[0] >= trades {
                return counts;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the pipeline never committed {trades} trades"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
        .map(|trade| within(trade, quotes, QUOTE_SPAN))
        .sum();
    let expected_triples: i64 = (0..trades)
        .map(|trade| within(trade, quotes, FILL_SPAN) * within(trade, fills, FILL_SPAN))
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

/// Runs the DDL script `sql` on the running `db` and returns the migration it made.
async fn migrate_running(db: &LaminarDB, sql: &str) -> TopologyMigrationReceipt {
    match db.execute(sql).await.expect(sql) {
        ExecuteResult::TopologyMigration(receipt) => *receipt,
        other => panic!("{sql} did not migrate: {other:?}"),
    }
}

#[derive(Clone, Copy, Debug)]
enum Migration {
    Offline,
    Live,
    Declared,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kept_joins_carry_their_state_offline_live_and_declared() {
    for migration in [Migration::Offline, Migration::Live, Migration::Declared] {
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
        let migrated = commit_until(&db, 0).await[0];
        assert_joins_exact(&db, migrated + TRADES_PER_PHASE).await;
        assert_added_views_count(&db).await;
        db.shutdown().await.expect("shutdown");

        // The migrated pipeline's own checkpoints carry the joins on.
        await_namespace_released(storage.path()).await;
        let db = open(storage.path(), &migrated_ddl()).await;
        db.start().await.expect("restart");
        let restarted = commit_until(&db, 0).await[0];
        assert_joins_exact(&db, restarted + TRADES_PER_PHASE).await;
        db.shutdown().await.expect("shutdown");
        eprintln!("{migration:?} migration carried the joins");
    }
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
    std::fs::write(&marker, b"").expect("marker");
    migrate_running(&db, &added_script()).await;
    loop {
        checkpoint(&db).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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
        let resumed = commit_until(&db, 0).await[0];
        assert_joins_exact(&db, resumed + TRADES_PER_PHASE).await;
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
        source("trades", 100, 10, None, Append),
        source("prices", 10, 100, Some("id"), Upsert),
        source("marks", 100, 10, Some("id, ts"), Upsert),
        PRICED.to_owned(),
        "CREATE STREAM marked AS SELECT t.seq AS trade, m.seq AS mark FROM trades t \
         JOIN marks m ON t.id = m.id AND m.ts BETWEEN t.ts AND t.ts + INTERVAL '1' SECOND"
            .to_owned(),
        count_view("trade_count", "trades"),
    ];
    let db = open(storage.path(), &parent).await;
    db.start().await.expect("start");
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        checkpoint(&db).await;
        if committed_row(&db, "SELECT n FROM trade_count").await.is_some() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "no commit");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    db.shutdown().await.expect("shutdown");

    let db = reopen(storage.path()).await;
    let quotes = source("quotes", 100, 10, None, Append);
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
        let error = db
            .migrate_topology(&sql)
            .await
            .expect_err("the migration must be refused")
            .to_string();
        assert!(error.contains(reason), "{sql}: {error}");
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
