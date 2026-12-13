//! A running exactly-once pipeline migrates its topology, and each of its exactly-once Delta
//! sinks commits every id once: one the migration keeps commits each id once, and one it removes
//! and one it adds split the ids between them, the removed one up to the migration's checkpoint
//! and the added one from it. This holds across the migration, a `kill -9` at any point of it,
//! and an abandon after a kill before the migrated pipeline's first commit. A stopped
//! exactly-once pipeline is refused.

#![cfg(feature = "delta-lake")]

#[path = "common/checkpointed_db.rs"]
mod checkpointed_db;
// Only the committed-id reader serves these tests.
#[allow(dead_code)]
#[path = "common/committed_ids.rs"]
mod committed_ids;
// Its child process and table location serve these tests, not its pipeline runner.
#[allow(dead_code)]
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/live_migration_kills.rs"]
mod live_migration_kills;
// Its version reader serves other tests.
#[allow(dead_code)]
#[path = "common/local_catalog.rs"]
mod local_catalog;

use std::path::Path;
use std::time::Duration;

use checkpointed_db::{checkpoint, open};
use committed_ids::{committed, Committed};
use killed_pipeline::location;
use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{ExecuteResult, LaminarDB, ObjectChange};
use live_migration_kills::{kill_live_migrating_child, live_child_paths, LiveKillPoint};
use local_catalog::{await_namespace_released, version_count};

const DELIVERY: DeliveryGuarantee = DeliveryGuarantee::ExactlyOnce;
/// The ids `0..ROWS` the generator's two splits produce.
const ROWS: i64 = 20_000;
/// Ids the kept sink commits before the migration.
const PARENT_IDS: usize = 2_000;
const DEADLINE: Duration = Duration::from_secs(120);
const KILL_ATTEMPTS: usize = 5;
const CHILD_TEST: &str = "live_migrating_exactly_once_child";

fn source() -> String {
    format!(
        "CREATE SOURCE gen FROM GENERATOR ('splits' = '2', 'max.rows' = '{ROWS}', \
         'rows.per.second' = '4000', 'batch.max.size' = '64')"
    )
}

const FORWARDED: &str = "CREATE STREAM forwarded AS SELECT seq AS id FROM gen";

fn sink(name: &str, storage: &Path) -> String {
    format!(
        "CREATE SINK {name} FROM forwarded INTO \"delta-lake\" ('table.path' = '{}', \
         'write.mode' = 'append', 'auto.create' = 'true')",
        location(&storage.join("tables").join(name))
    )
}

fn parent(storage: &Path) -> Vec<String> {
    vec![
        source(),
        FORWARDED.to_owned(),
        sink("kept", storage),
        sink("removed", storage),
    ]
}

fn migration(storage: &Path) -> String {
    format!("DROP SINK removed; {}", sink("added", storage))
}

/// Checkpoints the running `db` until its kept sink has committed `ids` ids, and returns them.
async fn checkpoint_until_kept_holds(db: &LaminarDB, storage: &Path, ids: usize) -> Committed {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    loop {
        let kept = committed(&storage.join("tables/kept")).await;
        if kept.len() >= ids {
            return kept;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the kept sink committed {} of {ids} ids",
            kept.len()
        );
        checkpoint(db).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Checkpoints the running `db` until its kept sink has committed every id, then checks that it
/// committed each once, and that the removed and the added sink each committed every id that
/// the other did not, once.
async fn assert_every_id_committed_once(db: &LaminarDB, storage: &Path) {
    let tables = storage.join("tables");
    let kept = checkpoint_until_kept_holds(db, storage, ROWS as usize).await;
    let removed = committed(&tables.join("removed")).await;
    let added = committed(&tables.join("added")).await;
    for id in 0..ROWS {
        let count = |ids: &Committed| ids.get(&id).copied().unwrap_or(0);
        assert_eq!(count(&kept), 1, "the kept sink committed id {id}");
        assert_eq!(
            count(&removed) + count(&added),
            1,
            "id {id}: the removed sink committed it {} times and the added one {}",
            count(&removed),
            count(&added)
        );
    }
    assert_eq!(
        kept.len() as i64,
        ROWS,
        "the kept sink committed ids never produced"
    );
}

async fn reopen(storage: &Path, ddl: &[impl AsRef<str>]) -> std::sync::Arc<LaminarDB> {
    await_namespace_released(storage).await;
    open(storage, DELIVERY, ddl).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_pipeline_migrates_and_each_exactly_once_sink_commits_every_id_once() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &parent(storage.path())).await;
    db.start().await.expect("start");
    checkpoint_until_kept_holds(&db, storage.path(), PARENT_IDS).await;

    let script = migration(storage.path());
    let ExecuteResult::TopologyMigration(receipt) = db.execute(&script).await.expect("migrate")
    else {
        panic!("the script did not migrate");
    };
    let changes: Vec<_> = receipt
        .objects
        .iter()
        .map(|object| (object.name.as_str(), object.change))
        .collect();
    assert_eq!(
        changes,
        [
            ("added", ObjectChange::Added),
            ("forwarded", ObjectChange::Kept),
            ("gen", ObjectChange::Kept),
            ("kept", ObjectChange::Kept),
            ("removed", ObjectChange::Removed),
        ]
    );
    assert_every_id_committed_once(&db, storage.path()).await;
    db.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_exactly_once_pipeline_is_refused_and_migrates_once_running() {
    let storage = tempfile::tempdir().unwrap();
    let db = open(storage.path(), DELIVERY, &parent(storage.path())).await;
    db.start().await.expect("start");
    checkpoint_until_kept_holds(&db, storage.path(), PARENT_IDS).await;
    db.shutdown().await.expect("shutdown");
    drop(db);

    let db = reopen(storage.path(), &parent(storage.path())).await;
    let error = db
        .migrate_topology(&migration(storage.path()))
        .await
        .expect_err("a stopped exactly-once pipeline is refused")
        .to_string();
    assert!(
        error.contains("start the pipeline, then migrate it while it runs"),
        "{error}"
    );
    assert_eq!(version_count(storage.path()), 1);

    db.start().await.expect("start");
    db.execute(&migration(storage.path()))
        .await
        .expect("the running pipeline migrates");
    assert_every_id_committed_once(&db, storage.path()).await;
    db.shutdown().await.expect("shutdown");
}

/// Child role: commit the parent, migrate it while it runs, then checkpoint until killed. The
/// marker file is created just before the migration starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_migrating_exactly_once_child() {
    let Some((storage, marker)) = live_child_paths() else {
        return;
    };
    let db = open(&storage, DELIVERY, &parent(&storage)).await;
    db.start().await.expect("start");
    checkpoint_until_kept_holds(&db, &storage, PARENT_IDS).await;
    std::fs::write(&marker, b"").expect("marker");
    db.execute(&migration(&storage)).await.expect("migrate");
    loop {
        checkpoint(&db).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_migration_killed_at_any_point_commits_every_id_once() {
    for kill_point in [
        LiveKillPoint::Started,
        LiveKillPoint::CheckpointTaken,
        LiveKillPoint::Recorded,
        LiveKillPoint::TargetAttemptOpen,
        LiveKillPoint::TargetCommitted,
    ] {
        let storage = tempfile::tempdir().unwrap();
        let is_recorded = kill_live_migrating_child(storage.path(), CHILD_TEST, kill_point).await;
        assert_eq!(
            is_recorded,
            kill_point.is_after_recording(),
            "the kill at {kill_point:?} missed its window"
        );
        let db = reopen(storage.path(), &parent(storage.path())).await;
        db.start().await.expect("start after the kill");
        assert_every_id_committed_once(&db, storage.path()).await;
        db.shutdown().await.expect("shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_migration_killed_with_its_first_attempt_open_is_abandoned_and_commits_every_id_once() {
    for _ in 0..KILL_ATTEMPTS {
        let storage = tempfile::tempdir().unwrap();
        kill_live_migrating_child(storage.path(), CHILD_TEST, LiveKillPoint::TargetAttemptOpen)
            .await;
        let db = reopen(storage.path(), &[] as &[&str]).await;
        let abandoned = db.abandon_topology_migration().await;
        db.shutdown().await.expect("shutdown");
        drop(db);
        if let Err(error) = &abandoned {
            assert!(
                error.to_string().contains("has committed a checkpoint"),
                "{error}"
            );
            continue;
        }
        let db = reopen(storage.path(), &parent(storage.path())).await;
        db.start()
            .await
            .expect("the parent settles the abandoned pipeline's attempt");
        assert_every_id_committed_once(&db, storage.path()).await;
        assert!(
            committed(&storage.path().join("tables/added"))
                .await
                .is_empty(),
            "the abandoned sink committed nothing"
        );
        db.shutdown().await.expect("shutdown");
        return;
    }
    panic!("every kill landed after the migrated pipeline's first commit");
}
