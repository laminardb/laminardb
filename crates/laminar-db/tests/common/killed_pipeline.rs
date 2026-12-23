//! A pipeline in a child process, this test binary re-executed, that the parent kills without
//! warning.

use std::ffi::OsStr;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::Arc;
use std::time::{Duration, Instant};

use laminar_db::{DeliveryGuarantee, LaminarDB};

/// `path` as a table location.
pub fn location(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Child role: run `statements` with `delivery` and checkpoints every 200 ms under `storage`,
/// each bounded by `checkpoint_timeout` when one is given, until the parent kills this process.
pub async fn run_until_killed(
    storage: &Path,
    statements: &[String],
    delivery: DeliveryGuarantee,
    checkpoint_timeout: Option<Duration>,
) {
    let db = open(storage, delivery, checkpoint_timeout).await;
    for statement in statements {
        execute(&db, statement).await;
    }
    start_until_killed(&db).await;
}

/// How long a child waits for the checkpoint lock that the previous generation may still hold.
const LOCK_WAIT: Duration = Duration::from_secs(60);

/// Open a database that checkpoints every 200 ms under `storage`.
pub async fn open(
    storage: &Path,
    delivery: DeliveryGuarantee,
    checkpoint_timeout: Option<Duration>,
) -> Arc<LaminarDB> {
    let timeout_ms = checkpoint_timeout
        .map(|timeout| u64::try_from(timeout.as_millis()).expect("checkpoint timeout in ms"));
    LaminarDB::builder()
        .storage_dir(storage)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: Some(200),
            timeout_ms,
            ..Default::default()
        })
        .delivery_guarantee(delivery)
        .build()
        .await
        .expect("open")
}

pub async fn execute(db: &LaminarDB, statement: &str) {
    let deadline = Instant::now() + LOCK_WAIT;
    while let Err(error) = db.execute(statement).await {
        assert!(Instant::now() < deadline, "{statement}: {error}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Start the pipeline and watch it until the parent kills this process.
pub async fn start_until_killed(db: &Arc<LaminarDB>) {
    let deadline = Instant::now() + LOCK_WAIT;
    while let Err(error) = db.start().await {
        assert!(Instant::now() < deadline, "start: {error}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    loop {
        assert_eq!(db.last_fault(), None, "pipeline fault");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The child pipeline process, killed when dropped so a failed run leaves none behind.
pub struct ChildPipeline(Child);

impl ChildPipeline {
    /// Run this binary's test `child_test` with `env`, which tells it what to run.
    pub fn spawn(child_test: &str, env: &[(&str, &OsStr)]) -> Self {
        Self(
            Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", child_test, "--nocapture", "--test-threads=1"])
                .envs(env.iter().copied())
                .spawn()
                .expect("spawn child pipeline"),
        )
    }

    pub fn assert_running(&mut self) {
        if let Some(status) = self.0.try_wait().expect("child status") {
            panic!("the child pipeline exited: {status}");
        }
    }

    /// Kill the pipeline, which must still run: a generation that exited by itself failed.
    pub fn kill(mut self) {
        self.assert_running();
    }
}

impl Drop for ChildPipeline {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Start a generation with `spawn` and kill it, `kills` times in all, each once `committed_rows`
/// counts rows it committed of its own, after `check_committed` reads what is committed; returns
/// the generation started after the last kill.
///
/// Every kill follows a committed epoch while later reads are uncommitted, so a broken abort or
/// resume shows up as a row committed twice.
pub async fn kill_after_progress(
    kills: u64,
    spawn: impl Fn() -> ChildPipeline,
    committed_rows: impl AsyncFn() -> u64,
    check_committed: impl AsyncFn(),
) -> ChildPipeline {
    let mut seen = committed_rows().await;
    let mut child = spawn();
    for kill in 0..kills {
        let deadline = Instant::now() + Duration::from_secs(60);
        while committed_rows().await <= seen {
            child.assert_running();
            assert!(
                Instant::now() < deadline,
                "generation {kill} committed nothing new"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        check_committed().await;
        tokio::time::sleep(Duration::from_millis(100 + 173 * kill % 400)).await;
        child.kill();
        // Only what the next generation commits counts as its progress.
        seen = committed_rows().await;
        eprintln!("kill {kill}: {seen} rows committed");
        child = spawn();
    }
    child
}
