//! A committed checkpoint binds the sources, streams, views and sinks it was taken with. A local
//! database refuses topology DDL it could not recover from, and says what to do instead.

#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;

use checkpointed_db::{checkpoint, open};
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::LaminarDB;

const SOURCE: &str = "CREATE SOURCE gen FROM GENERATOR ('max.rows' = '1000000', \
                      'rows.per.second' = '1000', 'batch.max.size' = '64')";
const VIEW: &str = "CREATE MATERIALIZED VIEW totals AS SELECT COUNT(*) AS n FROM gen";
const ADDED_VIEW: &str = "CREATE MATERIALIZED VIEW peak AS SELECT MAX(seq) AS top FROM gen";
const ADDED_SOURCE: &str = "CREATE SOURCE other FROM GENERATOR ('max.rows' = '1')";
const STEPS: &str = "keep the definitions it was taken with, or start over from an empty \
                     checkpoint directory";
const RECOVERY_STEPS: &str = "use the ones it was taken with, or start over from an empty \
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_checkpoint_keeps_the_topology_while_running_and_after_stop() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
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
async fn a_stopped_database_without_a_committed_checkpoint_takes_topology_ddl() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
    db.stop_pipeline().await.expect("stop");

    db.execute(ADDED_VIEW)
        .await
        .expect("nothing committed binds the topology yet");
    db.start().await.expect("start with the added view");
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarting_with_changed_definitions_names_the_recovery_steps() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW]).await;
    db.start().await.expect("start");
    checkpoint(&db).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = open(storage.path(), DELIVERY, &[SOURCE, VIEW, ADDED_VIEW]).await;
    let error = db
        .start()
        .await
        .expect_err("the checkpoint was taken for other definitions")
        .to_string();
    assert!(error.contains("LDB-6041"), "{error}");
    assert!(error.contains(RECOVERY_STEPS), "{error}");
}
