//! A committed checkpoint binds the sources, streams, views and sinks it was taken with. A local
//! database keeps its definitions beside its checkpoints: before any checkpoint commits they
//! change freely; once one has, a restart restates the definitions it was taken with, and any
//! topology change is refused with the recovery steps.

#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use checkpointed_db::{checkpoint, open};
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::LaminarDB;

const SOURCE: &str = "CREATE SOURCE gen FROM GENERATOR ('max.rows' = '1000000', \
                      'rows.per.second' = '1000', 'batch.max.size' = '64')";
const VIEW: &str = "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen";
const CHANGED_VIEW: &str =
    "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen WHERE seq >= 0";
const ADDED_VIEW: &str = "CREATE MATERIALIZED VIEW peak AS SELECT MAX(seq) AS highest FROM gen";
const ADDED_SOURCE: &str = "CREATE SOURCE other FROM GENERATOR ('max.rows' = '1')";
const STEPS: &str = "keep the definitions it was taken with, or start over from an empty \
                     checkpoint directory";
const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::AtLeastOnce;

async fn assert_refused(db: &LaminarDB, sql: &str) {
    let error = db
        .execute(sql)
        .await
        .expect_err("topology DDL must be refused")
        .to_string();
    assert!(error.contains("LDB-6043"), "{sql}: {error}");
    assert!(error.contains(STEPS), "{sql}: {error}");
}

const CATALOG: &str = "catalog/local-topology-v1";

fn version_count(storage: &Path) -> usize {
    std::fs::read_dir(storage.join(CATALOG)).map_or(0, Iterator::count)
}

fn version_path(storage: &Path, sequence: u64) -> PathBuf {
    storage.join(CATALOG).join(format!("v{sequence:020}.json"))
}

fn version(storage: &Path, sequence: u64) -> serde_json::Value {
    let bytes = std::fs::read(version_path(storage, sequence)).expect("catalog version");
    serde_json::from_slice(&bytes).unwrap()
}

fn names(version: &serde_json::Value) -> Vec<&str> {
    version["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["canonical_name"].as_str().unwrap())
        .collect()
}

/// Starts `initial`, applies `changes` while stopped before any checkpoint commits, then commits
/// one.
async fn committed(storage: &Path, initial: &[&str], changes: &[&str]) {
    let db = open(storage, DELIVERY, initial).await;
    db.start().await.expect("start");
    if !changes.is_empty() {
        db.stop_pipeline().await.expect("stop");
        for change in changes {
            db.execute(change).await.expect(change);
        }
        db.start().await.expect("start with the changes");
    }
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
}

async fn reopen(storage: &Path) -> Arc<LaminarDB> {
    open(storage, DELIVERY, &[] as &[&str]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_checkpoint_keeps_the_topology_while_running_and_after_stop() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
    assert_refused(&db, ADDED_VIEW).await;
    checkpoint(&db).await;

    assert_refused(&db, ADDED_VIEW).await;
    assert_refused(&db, ADDED_SOURCE).await;

    db.stop_pipeline().await.expect("stop");
    assert_refused(&db, ADDED_VIEW).await;
    assert_refused(&db, ADDED_SOURCE).await;
    assert_refused(&db, "DROP MATERIALIZED VIEW totals").await;
    db.execute(&SOURCE.replacen("CREATE SOURCE", "CREATE SOURCE IF NOT EXISTS", 1))
        .await
        .expect("an existing source is no change");
    db.execute("DROP MATERIALIZED VIEW IF EXISTS missing")
        .await
        .expect("a missing view is no change");
    let journal = std::fs::read_to_string(storage.path().join("catalog/schema-contracts-v1.json"))
        .expect("schema journal");
    assert!(
        !journal.contains("\"other\""),
        "a refused source left its schema binding: {journal}"
    );

    db.start().await.expect("the unchanged topology resumes");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn definitions_added_before_the_first_commit_replay_after_it() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[ADDED_VIEW]).await;
    assert_eq!(names(&version(storage.path(), 1)), ["gen", "totals"]);
    let added = version(storage.path(), 2);
    assert_eq!(names(&added), ["gen", "totals", "peak"]);
    assert_eq!(added["bootstrap_sequence"], 1);

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start()
        .await
        .expect("the original definitions restate the bootstrap");
    db.execute("SELECT highest FROM peak")
        .await
        .expect("the added view replayed");
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW, ADDED_VIEW]).await;
    db.start()
        .await
        .expect("the latest definitions restate the catalog");
    db.shutdown().await.expect("shutdown");
    assert_eq!(version_count(storage.path()), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_commit_only_the_committed_definitions_are_accepted() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[]).await;

    let db = reopen(storage.path()).await;
    db.execute(SOURCE).await.expect("the source restates");
    assert_refused(&db, CHANGED_VIEW).await;
    assert_refused(&db, ADDED_VIEW).await;
    let error = db
        .start()
        .await
        .expect_err("the view was not restated")
        .to_string();
    assert!(error.contains("LDB-6041"), "{error}");
    assert!(
        error.contains("start over from an empty checkpoint directory"),
        "{error}"
    );

    db.execute(VIEW).await.expect("the view restates");
    assert_refused(&db, &CHANGED_VIEW.replacen("VIEW", "VIEW IF NOT EXISTS", 1)).await;
    assert_refused(&db, "DROP MATERIALIZED VIEW totals").await;
    db.start().await.expect("the committed definitions resume");
    assert_refused(&db, ADDED_VIEW).await;
    db.shutdown().await.expect("shutdown");
    assert_eq!(version_count(storage.path()), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_setup_script_that_drops_before_creating_still_runs_after_a_commit() {
    let view_if_absent = VIEW.replacen(
        "CREATE MATERIALIZED VIEW",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS",
        1,
    );
    let script = [
        "DROP MATERIALIZED VIEW IF EXISTS totals",
        "DROP SOURCE IF EXISTS gen",
        SOURCE,
        view_if_absent.as_str(),
    ];
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &script, &[]).await;

    let db = open(storage.path(), DELIVERY, &script).await;
    db.start()
        .await
        .expect("the script restates the committed definitions");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_definition_changed_before_any_commit_starts_a_new_bootstrap() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
    db.shutdown().await.expect("shutdown without a checkpoint");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, CHANGED_VIEW]).await;
    db.start()
        .await
        .expect("a fix before any commit is accepted");
    let restarted = version(storage.path(), 2);
    assert_eq!(restarted["bootstrap_sequence"], 2);
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path()).await;
    assert_refused(&db, VIEW).await;
    db.execute(SOURCE).await.expect("the source restates");
    db.execute(CHANGED_VIEW)
        .await
        .expect("the committed view restates");
    db.start().await.expect("start");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_original_definitions_start_after_an_object_was_dropped_before_the_first_commit() {
    let storage = tempfile::tempdir().unwrap();
    let changes = ["DROP MATERIALIZED VIEW totals", ADDED_VIEW];
    committed(storage.path(), &[SOURCE, VIEW], &changes).await;

    let db = reopen(storage.path()).await;
    db.execute(SOURCE).await.expect("the source restates");
    db.execute(VIEW)
        .await
        .expect("the bootstrap view restates without being created");
    db.start().await.expect("start");
    db.execute("SELECT highest FROM peak")
        .await
        .expect("peak replayed");
    assert!(db.execute("SELECT n FROM totals").await.is_err());
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_checkpointed_without_a_catalog_seals_one_after_recovery() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[]).await;
    std::fs::remove_dir_all(storage.path().join(CATALOG)).unwrap();

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW, ADDED_VIEW]).await;
    let error = db
        .start()
        .await
        .expect_err("recovery refuses other definitions")
        .to_string();
    assert!(error.contains("LDB-6041"), "{error}");
    assert!(error.contains("use the ones it was taken with"), "{error}");
    db.shutdown().await.expect("shutdown");
    drop(db);
    assert_eq!(
        version_count(storage.path()),
        0,
        "a refused start sealed a catalog"
    );

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start()
        .await
        .expect("the definitions the checkpoint was taken with");
    db.shutdown().await.expect("shutdown");
    drop(db);
    assert_eq!(names(&version(storage.path(), 1)), ["gen", "totals"]);

    let db = reopen(storage.path()).await;
    db.execute(SOURCE).await.expect("the source restates");
    db.execute(VIEW).await.expect("the view restates");
    assert_refused(&db, ADDED_VIEW).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restating_installs_the_catalog_in_its_own_order() {
    let storage = tempfile::tempdir().unwrap();
    let changes = ["DROP MATERIALIZED VIEW totals", ADDED_VIEW, VIEW];
    committed(storage.path(), &[SOURCE, VIEW], &changes).await;
    assert_eq!(
        names(&version(storage.path(), 2)),
        ["gen", "peak", "totals"]
    );

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start()
        .await
        .expect("the bootstrap restates and the catalog keeps its order");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reformatted_definition_restates_after_a_commit() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[]).await;

    let reformatted =
        "CREATE MATERIALIZED VIEW IF NOT EXISTS totals AS\n    SELECT COUNT(*) AS n\n    FROM gen";
    let db = open(storage.path(), DELIVERY, &[SOURCE, reformatted]).await;
    db.start()
        .await
        .expect("layout and IF NOT EXISTS do not change a definition");
    db.shutdown().await.expect("shutdown");
    assert_eq!(version_count(storage.path()), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_committed_definitions_restate_in_any_order() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[ADDED_SOURCE]).await;
    assert_eq!(
        names(&version(storage.path(), 2)),
        ["gen", "totals", "other"]
    );

    for order in [[SOURCE, ADDED_SOURCE, VIEW], [ADDED_SOURCE, VIEW, SOURCE]] {
        let db = open(storage.path(), DELIVERY, &order).await;
        db.start()
            .await
            .unwrap_or_else(|error| panic!("{order:?}: {error}"));
        db.shutdown().await.expect("shutdown");
        drop(db);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_application_source_and_a_table_restore_after_a_commit() {
    const EVENTS: &str = "CREATE SOURCE events (id BIGINT)";
    const PRICES: &str = "CREATE TABLE prices (id BIGINT PRIMARY KEY, px DOUBLE)";
    let delivery = DeliveryGuarantee::BestEffort;
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), delivery, &[EVENTS, SOURCE, VIEW, PRICES]).await;
    db.start().await.expect("start");
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), delivery, &[VIEW]).await;
    db.source_untyped("events")
        .expect("restating a later definition installed the application source before it");
    for statement in [EVENTS, SOURCE, PRICES] {
        db.execute(statement).await.expect(statement);
    }
    db.start().await.expect("start");
    db.execute("SELECT id, px FROM prices")
        .await
        .expect("the table restored");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_that_cannot_record_its_definitions_fails() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
    db.stop_pipeline().await.expect("stop");
    db.execute(ADDED_VIEW).await.expect("add");
    std::fs::write(version_path(storage.path(), 2), b"{}").unwrap();

    let error = db
        .start()
        .await
        .expect_err("the catalog holds an unreadable version")
        .to_string();
    assert!(
        error.contains("local catalog version 2 is invalid"),
        "{error}"
    );
    let _ = db.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_first_started_empty_restores_what_was_added_after_a_commit() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[], &[SOURCE, VIEW]).await;
    assert_eq!(names(&version(storage.path(), 1)), [] as [&str; 0]);

    let db = reopen(storage.path()).await;
    db.start()
        .await
        .expect("no definitions restate the empty bootstrap");
    db.execute("SELECT n FROM totals")
        .await
        .expect("the view was restored");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_start_does_not_seal_a_committed_namespace_without_a_catalog() {
    let storage = tempfile::tempdir().unwrap();
    committed(storage.path(), &[SOURCE, VIEW], &[]).await;
    std::fs::remove_dir_all(storage.path().join(CATALOG)).unwrap();

    let db = reopen(storage.path()).await;
    db.start().await.expect("an empty start runs no pipeline");
    db.shutdown().await.expect("shutdown");
    drop(db);
    assert_eq!(version_count(storage.path()), 0);

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start()
        .await
        .expect("the definitions the checkpoint was taken with");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_records_its_definitions_over_another_process_s_version() {
    let storage = tempfile::tempdir().unwrap();
    let first = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    first.start().await.expect("start");
    first
        .stop_pipeline()
        .await
        .expect("stop releases the namespace");

    let second = open(storage.path(), DELIVERY, &[SOURCE, VIEW, ADDED_VIEW]).await;
    second.start().await.expect("another process starts");
    second
        .shutdown()
        .await
        .expect("shutdown without a checkpoint");
    drop(second);
    assert_eq!(
        names(&version(storage.path(), 2)),
        ["gen", "totals", "peak"]
    );

    first.start().await.expect("restart");
    assert_eq!(names(&version(storage.path(), 3)), ["gen", "totals"]);
    checkpoint(&first).await;
    first.shutdown().await.expect("shutdown");
    drop(first);

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start()
        .await
        .expect("the definitions the checkpoint was taken with");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quoted_name_with_surrounding_spaces_restores_after_a_commit() {
    let storage = tempfile::tempdir().unwrap();
    let padded = r#"CREATE MATERIALIZED VIEW " totals " AS SELECT COUNT(*) AS n FROM gen"#;
    committed(storage.path(), &[SOURCE, padded], &[]).await;
    assert_eq!(names(&version(storage.path(), 1)), ["gen", " totals "]);

    let db = open(storage.path(), DELIVERY, &[SOURCE, padded]).await;
    db.start().await.expect("the padded view restates");
    db.shutdown().await.expect("shutdown");
}
