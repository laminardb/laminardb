//! A live topology migration run in a child process, this test binary re-executed, that the
//! parent kills at a chosen point of the migration.

use std::path::{Path, PathBuf};
use std::time::Duration;

use laminar_db::{ExecuteResult, LaminarDB};

use super::checkpointed_db::checkpoint;
use super::killed_pipeline::ChildPipeline;
use super::local_catalog::{version, version_path};

const CHILD_STORAGE: &str = "LAMINARDB_LIVE_MIGRATING_CHILD_STORAGE";
const CHILD_MARKER: &str = "LAMINARDB_LIVE_MIGRATING_CHILD_MARKER";
const KILL_DEADLINE: Duration = Duration::from_secs(60);
const KILL_ATTEMPTS: usize = 5;

/// When the parent kills the live-migrating child.
#[derive(Clone, Copy, Debug)]
pub enum LiveKillPoint {
    /// As soon as the migration has started: while it compiles.
    Started,
    /// Once the migration's checkpoint has committed: while it stops, before its catalog version
    /// exists.
    CheckpointTaken,
    /// Once the migration's catalog version exists.
    Recorded,
    /// Once the migrated pipeline has started, and so loaded the tables it adds, and has committed
    /// no checkpoint.
    TargetStarted,
    /// Once the migrated pipeline holds its exactly-once sinks' first epoch open and has committed
    /// no checkpoint. The migration's stop closes the parent's epoch before the version exists.
    TargetAttemptOpen,
    /// Once the migrated pipeline has committed a checkpoint.
    TargetCommitted,
}

impl LiveKillPoint {
    /// Whether the kill must land before the migrated pipeline's first commit.
    fn is_before_target_commit(self) -> bool {
        matches!(self, Self::TargetStarted | Self::TargetAttemptOpen)
    }

    pub fn is_after_recording(self) -> bool {
        match self {
            Self::Started | Self::CheckpointTaken => false,
            Self::Recorded
            | Self::TargetStarted
            | Self::TargetAttemptOpen
            | Self::TargetCommitted => true,
        }
    }
}

/// The checkpoint decision head under `storage`, once one exists.
pub fn decision_head(storage: &Path) -> Option<serde_json::Value> {
    let deployment = std::fs::read_dir(storage.join("checkpoint-decisions"))
        .ok()?
        .next()?
        .ok()?
        .path();
    serde_json::from_slice(&std::fs::read(deployment.join("head")).ok()?).ok()
}

/// Whether the checkpoint-committable sinks under `storage` hold an epoch open.
fn has_open_sink_epoch(storage: &Path) -> bool {
    std::fs::read(storage.join("checkpoint-sink-open-witness/witness.json"))
        .ok()
        .and_then(|slot| serde_json::from_slice::<serde_json::Value>(&slot).ok())
        .is_some_and(|slot| slot["state"]["status"] == "open")
}

/// The child's migration, once a catalog version after the first records it. A version that only
/// names the process functions can come before that one.
fn recorded_migration(storage: &Path) -> Option<serde_json::Value> {
    (2..)
        .take_while(|&sequence| version_path(storage, sequence).exists())
        .map(|sequence| version(storage, sequence)["migration"].take())
        .find(|migration| !migration.is_null())
}

/// Whether the migrated pipeline has committed a checkpoint, once the migration's catalog version
/// exists: the latest commit is no longer the parent cut it records.
fn has_target_committed(storage: &Path) -> bool {
    recorded_migration(storage).is_some_and(|migration| {
        decision_head(storage).is_some_and(|head| {
            head["latest_commit"]["committed_checkpoint"] != migration["crossing"]["parent_cut"]
        })
    })
}

/// Whether the decision head under `storage` has committed past the one the child recorded in
/// `marker` as the migration started.
fn has_committed_since_marker(storage: &Path, marker: &Path) -> bool {
    let Ok(recorded) = std::fs::read(marker) else {
        return false;
    };
    let at_marker: serde_json::Value = serde_json::from_slice(&recorded).expect("marker head");
    decision_head(storage).is_some_and(|head| head["latest_commit"] != at_marker)
}

/// Child role: the storage directory to migrate in, and the marker file to create just before
/// the migration starts; `None` outside a child.
pub fn live_child_paths() -> Option<(PathBuf, PathBuf)> {
    Some((
        std::env::var_os(CHILD_STORAGE)?.into(),
        std::env::var_os(CHILD_MARKER)?.into(),
    ))
}

/// Runs this binary's test `child_test`, which migrates while running, in a child process and
/// kills it at `kill_point`; returns whether the migration's catalog version is on disk.
pub async fn kill_live_migrating_child(
    storage: &Path,
    child_test: &str,
    kill_point: LiveKillPoint,
) -> bool {
    let markers = tempfile::tempdir().unwrap();
    let marker = markers.path().join("migrating");
    let mut child = ChildPipeline::spawn(
        child_test,
        &[
            (CHILD_STORAGE, storage.as_os_str()),
            (CHILD_MARKER, marker.as_os_str()),
        ],
    );
    let is_recorded = || recorded_migration(storage).is_some();
    let deadline = tokio::time::Instant::now() + KILL_DEADLINE;
    loop {
        child.assert_running();
        // The head is read only once the marker or the version exists, as the child's timing
        // windows are short.
        let is_reached = match kill_point {
            LiveKillPoint::Started => marker.exists(),
            LiveKillPoint::CheckpointTaken => has_committed_since_marker(storage, &marker),
            LiveKillPoint::Recorded => is_recorded(),
            LiveKillPoint::TargetStarted => started_marker(&marker).exists(),
            LiveKillPoint::TargetAttemptOpen => {
                is_recorded() && has_open_sink_epoch(storage) && !has_target_committed(storage)
            }
            LiveKillPoint::TargetCommitted => has_target_committed(storage),
        };
        if is_reached {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the child never reached {kill_point:?}"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    drop(child);
    is_recorded()
}

/// The file the child creates once the migrated pipeline has started.
fn started_marker(marker: &Path) -> PathBuf {
    marker.with_extension("started")
}

/// Kills a live-migrating child at `kill_point` in fresh storage, and returns that storage.
pub async fn kill_live_migration_at(
    child_test: &str,
    kill_point: LiveKillPoint,
) -> tempfile::TempDir {
    kill_live_migration_in(child_test, kill_point, || tempfile::tempdir().unwrap()).await
}

/// Kills a live-migrating child at `kill_point` in the storage that `prepare` makes, and returns
/// that storage. The parent polls while the child runs on, so a kill can land past its window; such
/// an attempt is retried in new storage.
pub async fn kill_live_migration_in<S: AsRef<Path>>(
    child_test: &str,
    kill_point: LiveKillPoint,
    prepare: impl Fn() -> S,
) -> S {
    for _ in 0..KILL_ATTEMPTS {
        let storage = prepare();
        let is_recorded = kill_live_migrating_child(storage.as_ref(), child_test, kill_point).await;
        let is_past_window =
            kill_point.is_before_target_commit() && has_target_committed(storage.as_ref());
        if is_recorded == kill_point.is_after_recording() && !is_past_window {
            return storage;
        }
    }
    panic!("every kill at {kill_point:?} missed its window");
}

/// Child role tail: marks that the live migration of the DDL `script` starts, with the decision
/// head under `storage` it starts from, runs it on the running `db`, marks that the migrated
/// pipeline has started, then checkpoints until the parent kills this process. Each checkpoint
/// waits a moment first, so the parent can kill the migrated pipeline before its first commit.
pub async fn migrate_until_killed(db: &LaminarDB, storage: &Path, marker: &Path, script: &str) {
    let head = decision_head(storage).expect("the parent committed before migrating");
    let pending = marker.with_extension("pending");
    std::fs::write(
        &pending,
        serde_json::to_vec(&head["latest_commit"]).unwrap(),
    )
    .expect("marker");
    std::fs::rename(&pending, marker).expect("marker");
    let migrated = db.execute(script).await.expect(script);
    assert!(
        matches!(migrated, ExecuteResult::TopologyMigration(_)),
        "{script} did not migrate: {migrated:?}"
    );
    std::fs::write(started_marker(marker), b"").expect("started marker");
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        checkpoint(db).await;
    }
}
