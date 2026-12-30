//! A window closes on its input's watermark, so its time has to come from an event time.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use laminar_core::streaming::StreamCheckpointConfig;

use crate::db::CATALOG_MANIFEST_REPLAY;
use crate::engine_metrics::EngineMetrics;
use crate::error::DbError;
use crate::{LaminarConfig, LaminarDB};

const EVENTS: &str = "CREATE SOURCE events (k BIGINT NOT NULL, created TIMESTAMP, \
     ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)";
const LABELS: &str = "CREATE LOOKUP TABLE labels (k BIGINT NOT NULL, label VARCHAR, \
     since TIMESTAMP, PRIMARY KEY (k)) WITH ('connector' = 'static')";
const ROWS: i64 = 20;

/// Counts the rows of each window over `input`.
fn windowed(input: &str, window: &str, emit: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW windowed AS SELECT k, {window} AS w, COUNT(*) AS n \
         FROM {input} GROUP BY k, {window} {emit}"
    )
}

fn tumble(input: &str, time: &str) -> String {
    let window = format!("TUMBLE({time}, INTERVAL '5' SECOND)");
    windowed(input, &window, "EMIT ON WINDOW CLOSE")
}

/// A window over a stream of `query`.
fn over_stamped(query: &str, time: &str) -> Vec<String> {
    vec![
        format!("CREATE STREAM stamped AS {query}"),
        tumble("stamped", time),
    ]
}

async fn create(db: &LaminarDB, statements: &[String]) -> Result<(), DbError> {
    for statement in [EVENTS, LABELS] {
        db.execute(statement).await?;
    }
    for statement in statements {
        db.execute(statement).await?;
    }
    Ok(())
}

async fn refusal(statements: &[String]) -> String {
    let db = LaminarDB::open().unwrap();
    let created = create(&db, statements).await;
    created.expect_err(&statements.join("; ")).to_string()
}

#[tokio::test]
async fn a_window_over_a_time_without_a_watermark_is_refused() {
    let on_created = |window: &str, emit: &str| vec![windowed("events", window, emit)];
    for statements in [
        on_created(
            "TUMBLE(created, INTERVAL '5' SECOND)",
            "EMIT ON WINDOW CLOSE",
        ),
        on_created("TUMBLE(created, INTERVAL '5' SECOND)", "EMIT FINAL"),
        on_created(
            "HOP(created, INTERVAL '5' SECOND, INTERVAL '10' SECOND)",
            "EMIT ON WINDOW CLOSE",
        ),
        on_created(
            "SESSION(created, INTERVAL '3' SECOND)",
            "EMIT ON WINDOW CLOSE",
        ),
        vec![tumble("(SELECT k, created AS ts FROM events)", "ts")],
        over_stamped("SELECT k, created, ts FROM events", "created"),
        over_stamped("SELECT k, created AS ts FROM events", "ts"),
        over_stamped(
            "SELECT k, ts FROM events UNION ALL SELECT k, created FROM events",
            "ts",
        ),
        over_stamped(
            "SELECT e.k AS k, e.created AS created FROM events e JOIN events f ON e.k = f.k \
             AND f.ts BETWEEN e.ts AND e.ts + INTERVAL '1' SECOND",
            "created",
        ),
        over_stamped(
            "SELECT e.k, e.created FROM events e LEFT JOIN labels l ON e.k = l.k",
            "created",
        ),
    ] {
        let error = refusal(&statements).await;
        assert!(
            error.contains("window 'windowed' takes its time from 'created' of 'events'")
                && error.contains("window on 'ts', the event time of 'events'"),
            "{statements:?}: {error}"
        );
    }
}

fn over_the_time_of(table: &str) -> [String; 2] {
    let labeled = format!(
        "CREATE STREAM labeled AS SELECT e.k, l.since \
         FROM events e LEFT JOIN {table} l ON e.k = l.k"
    );
    [labeled, tumble("labeled", "since")]
}

#[tokio::test]
async fn a_window_over_the_time_of_a_lookup_table_is_refused() {
    let error = refusal(&over_the_time_of("labels")).await;
    let expected = "takes its time from 'since' of 'labels'";
    assert!(error.contains(expected), "{error}");
}

#[cfg(feature = "postgres-cdc")]
#[tokio::test]
async fn a_window_over_the_time_of_an_on_demand_lookup_table_is_refused() {
    let db = LaminarDB::open().unwrap();
    let remote =
        "CREATE LOOKUP TABLE remote (k BIGINT NOT NULL, since TIMESTAMP, PRIMARY KEY (k)) \
         WITH ('connector' = 'postgres', 'strategy' = 'on-demand', \
         'connection' = 'host=localhost', 'table' = 'remote')";
    // Without reading the schema from a server.
    crate::ddl::schema_resolution::RESOLVED_SCHEMA
        .scope(None, db.execute(remote))
        .await
        .unwrap();
    let error = create(&db, &over_the_time_of("remote")).await.unwrap_err();
    let expected = "takes its time from 'since' of 'remote'";
    assert!(error.to_string().contains(expected), "{error}");
}

/// Add a row whose `created` is 30 seconds before its `ts`.
async fn insert_event(db: &LaminarDB, ts_s: i64) {
    let (created, ts) = ((ts_s - 30) * 1_000_000, ts_s * 1_000_000);
    let insert = format!("INSERT INTO events VALUES (1, {created}, {ts})");
    db.execute(&insert).await.unwrap();
}

async fn windowed_rows(db: &LaminarDB) -> i64 {
    let query = "SELECT CAST(COALESCE(SUM(n), 0) AS BIGINT) FROM windowed";
    let batches = db.ctx.sql(query).await.unwrap().collect().await.unwrap();
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

async fn assert_every_row_is_windowed(statements: Vec<String>) {
    let db = LaminarDB::open().unwrap();
    let metrics = Arc::new(EngineMetrics::new(&prometheus::Registry::new()));
    db.set_engine_metrics(Arc::clone(&metrics));
    create(&db, &statements).await.unwrap();
    db.start().await.unwrap();
    // The last row closes the windows of all the others.
    for ts in (100..100 + ROWS).chain([200]) {
        insert_event(&db, ts).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let settled = tokio::time::timeout(Duration::from_secs(60), async {
        while windowed_rows(&db).await < ROWS && metrics.window_late_dropped.get() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    settled
        .await
        .unwrap_or_else(|_| panic!("{statements:?} never closed"));
    assert_eq!(metrics.window_late_dropped.get(), 0, "{statements:?}");
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_an_event_time_keeps_every_row() {
    let runs = [
        vec![tumble("events", "ts")],
        vec![tumble("(SELECT k, ts AS created FROM events)", "created")],
        over_stamped("SELECT DISTINCT k, ts AS at FROM events", "at"),
        over_stamped("SELECT k, CAST(ts AS TIMESTAMP(3)) AS at FROM events", "at"),
        over_stamped(
            "SELECT k, ts AS at, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts) AS nth \
             FROM events",
            "at",
        ),
        over_stamped(
            "SELECT e.k, e.ts AS at, l.label FROM events e LEFT JOIN labels l ON e.k = l.k",
            "at",
        ),
        over_stamped(
            "SELECT k, ts AS at FROM events WHERE k = 1 \
             UNION ALL SELECT k, ts FROM events WHERE k = 2",
            "at",
        ),
    ];
    futures::future::join_all(runs.map(assert_every_row_is_windowed)).await;
}

#[tokio::test]
async fn a_window_over_a_quoted_event_time_is_accepted() {
    let trades = "CREATE SOURCE trades (k BIGINT NOT NULL, t TIMESTAMP, \"T\" TIMESTAMP NOT NULL, \
         WATERMARK FOR \"T\" AS \"T\" - INTERVAL '0' SECOND)";
    let db = LaminarDB::open().unwrap();
    create(&db, &[trades.to_string(), tumble("trades", "\"T\"")])
        .await
        .unwrap();
    let error = refusal(&[trades.to_string(), tumble("trades", "t")]).await;
    assert!(error.contains("window on 'T'"), "{error}");
}

#[tokio::test]
async fn a_window_over_a_time_that_cannot_be_traced_is_accepted() {
    for query in [
        "SELECT k, proctime() AS at FROM events",
        "SELECT k, (SELECT MAX(since) FROM labels) AS at FROM events",
    ] {
        let db = LaminarDB::open().unwrap();
        let created = create(&db, &over_stamped(query, "at")).await;
        created.unwrap_or_else(|error| panic!("{query}: {error}"));
    }
}

#[tokio::test]
async fn a_window_that_stays_open_may_use_any_time() {
    let db = LaminarDB::open().unwrap();
    let running = windowed("events", "TUMBLE(created, INTERVAL '5' SECOND)", "");
    create(&db, &[running]).await.unwrap();
}

fn checkpointed_database(storage: &Path) -> Arc<LaminarDB> {
    LaminarDB::open_with_config(LaminarConfig {
        storage_dir: Some(storage.to_path_buf()),
        checkpoint: Some(StreamCheckpointConfig {
            interval_ms: None,
            ..StreamCheckpointConfig::default()
        }),
        ..LaminarConfig::default()
    })
    .unwrap()
}

/// Starts and checkpoints a pipeline with a window that an earlier release accepted.
async fn checkpointed_by_an_earlier_release(storage: &Path) {
    let db = checkpointed_database(storage);
    db.execute(EVENTS).await.unwrap();
    CATALOG_MANIFEST_REPLAY
        .scope((), db.execute(&tumble("events", "created")))
        .await
        .unwrap();
    db.start().await.unwrap();
    insert_event(&db, 100).await;
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
}

/// Releases before 0.46.0 kept no definitions beside a checkpoint.
#[tokio::test]
async fn a_checkpoint_without_definitions_starts_with_a_window_over_another_time() {
    let storage = tempfile::tempdir().unwrap();
    checkpointed_by_an_earlier_release(storage.path()).await;
    std::fs::remove_dir_all(storage.path().join("catalog")).unwrap();
    let db = checkpointed_database(storage.path());
    db.execute(EVENTS).await.unwrap();
    db.execute(&tumble("events", "created")).await.unwrap();
    db.start().await.unwrap();
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_migration_keeps_a_checkpointed_window_over_another_time() {
    let storage = tempfile::tempdir().unwrap();
    checkpointed_by_an_earlier_release(storage.path()).await;
    let db = checkpointed_database(storage.path());
    db.execute(EVENTS).await.unwrap();
    db.execute(&tumble("events", "created")).await.unwrap();
    db.start().await.unwrap();
    db.execute("CREATE MATERIALIZED VIEW latest AS SELECT MAX(ts) AS ts FROM events")
        .await
        .unwrap();
    insert_event(&db, 200).await;
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_checkpointed_database_refuses_a_new_window_over_another_time() {
    let storage = tempfile::tempdir().unwrap();
    let db = checkpointed_database(storage.path());
    let window = tumble("events", "created");
    db.execute(EVENTS).await.unwrap();
    db.execute("CREATE STREAM copied AS SELECT k, ts FROM events")
        .await
        .unwrap();
    let refused = |error: DbError| error.to_string().contains("takes its time from 'created'");
    assert!(refused(db.execute(&window).await.unwrap_err()));

    db.start().await.unwrap();
    insert_event(&db, 100).await;
    assert!(db.checkpoint().await.unwrap().success);
    let migration = db.execute(&window).await.unwrap_err();
    assert!(refused(migration));
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_start_warns_about_a_window_created_before_its_input() {
    let db = LaminarDB::open().unwrap();
    // A view needs its input to exist.
    let window = tumble("stamped", "at").replace("MATERIALIZED VIEW", "STREAM");
    let stamped = "CREATE STREAM stamped AS SELECT k, created AS at FROM events";
    for statement in [EVENTS, &window, stamped] {
        db.execute(statement).await.unwrap();
    }

    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt().with_writer(Arc::new(log.reopen().unwrap()));
    let streams = db.connector_manager.lock().streams().clone();
    // A start checks its streams on a thread of its own, out of reach of this subscriber.
    let logged = tracing::subscriber::set_default(subscriber.finish());
    db.revalidate_persisted_cluster_query_shapes(&streams)
        .await
        .unwrap();
    drop(logged);

    let warnings = std::fs::read_to_string(log.path()).unwrap();
    let expected = "takes its time from 'created' of 'events'";
    assert_eq!(warnings.matches(expected).count(), 1, "{warnings}");
}
