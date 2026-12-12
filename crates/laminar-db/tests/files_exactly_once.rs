//! Exactly-once delivery from a files source into a Delta Lake append sink across process kills.
//! The parent writes JSON-lines files of ids `0..` into a directory while a child process (this
//! test binary, re-executed) runs an exactly-once pipeline that forwards them through a stream
//! into an append table, and the parent kills the child without warning several times. Each file
//! holds more rows than one poll returns, and a backlog is written before the first child starts,
//! so checkpoints cut inside files. Every written id must be committed to the table exactly once:
//! from a local directory, and from an S3 directory unsplit and with `splits`. This is
//! process-kill evidence only; it does not model power loss.
//!
//! The S3 cases are ignored by default: they need S3 on localhost:9000 with a `warehouse` bucket,
//! which `tests/docker/iceberg-compose.yml` provides (start it with its own `-p` project name).

#![cfg(all(feature = "files", feature = "delta-lake"))]

use std::ffi::OsStr;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[path = "common/committed_ids.rs"]
mod committed_ids;
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[cfg(feature = "aws")]
#[path = "common/s3_bucket.rs"]
mod s3_bucket;

use committed_ids::{assert_every_id_once, forward_ids_to_output, kill_generations, output_table};
use killed_pipeline::{location, run_until_killed, ChildPipeline};

const CHILD_DIR: &str = "LAMINAR_FILES_EXACT_DIR";
const CHILD_SOURCE: &str = "LAMINAR_FILES_EXACT_SOURCE";
/// The S3 secret, which durable DDL may name only as a variable.
const CHILD_S3_SECRET: &str = "LAMINAR_FILES_EXACT_S3_SECRET";
const KILLS: u64 = 4;
/// More rows than one engine poll takes (1,024), so a cut can fall inside a file.
const ROWS_PER_FILE: i64 = 2_500;
/// Files written before the first child starts.
const BACKLOG_FILES: i64 = 8;
const WRITE_INTERVAL: Duration = Duration::from_secs(1);

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn exact_child_pipeline() {
    let (Some(dir), Ok(source_options)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_SOURCE),
    ) else {
        return;
    };
    let mut statements = vec![format!(
        "CREATE SOURCE events (id BIGINT NOT NULL) FROM FILES ({source_options}, \
         'poll_interval' = '50ms') FORMAT JSON"
    )];
    statements.extend(forward_ids_to_output(&dir));
    run_until_killed(
        &dir.join("storage"),
        &statements,
        laminar_db::DeliveryGuarantee::ExactlyOnce,
        None,
    )
    .await;
}

/// Where the parent writes the input files.
enum InputDirectory {
    /// A local directory; each file is written beside it and renamed in whole.
    Local {
        directory: PathBuf,
        staging: PathBuf,
    },
    /// A prefix of the test bucket.
    #[cfg(feature = "aws")]
    S3 { prefix: String },
}

impl InputDirectory {
    async fn put(&self, name: &str, ids: Range<i64>) {
        match self {
            Self::Local { directory, staging } => {
                let body: String = ids.map(|id| format!("{{\"id\":{id}}}\n")).collect();
                let staged = staging.join(name);
                tokio::fs::write(&staged, body).await.expect("stage a file");
                tokio::fs::rename(&staged, directory.join(name))
                    .await
                    .expect("move a file into the directory");
            }
            #[cfg(feature = "aws")]
            Self::S3 { prefix } => {
                let key = format!("{prefix}/{name}");
                s3_bucket::put_ids(s3_bucket::bucket().as_ref(), &key, ids).await;
            }
        }
    }

    /// Write files of `ROWS_PER_FILE` ids `0..`, `BACKLOG_FILES` at once and then one per
    /// `WRITE_INTERVAL`, until `stop`; returns how many ids were written.
    async fn write(self, stop: Arc<AtomicBool>) -> i64 {
        let mut files = 0;
        while files < BACKLOG_FILES || !stop.load(Ordering::Acquire) {
            let first = files * ROWS_PER_FILE;
            self.put(&format!("{files:06}.json"), first..first + ROWS_PER_FILE)
                .await;
            files += 1;
            if files >= BACKLOG_FILES {
                tokio::time::sleep(WRITE_INTERVAL).await;
            }
        }
        files * ROWS_PER_FILE
    }
}

fn spawn_child(dir: &Path, source_options: &str) -> ChildPipeline {
    ChildPipeline::spawn(
        "exact_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_SOURCE, OsStr::new(source_options)),
            (CHILD_S3_SECRET, OsStr::new("minioadmin")),
        ],
    )
}

/// Kill the child pipeline `KILLS` times while files are written, then require every written id
/// in the output exactly once; `case` names the run in the report.
async fn process_kills_commit_every_id_once(
    case: &str,
    input: InputDirectory,
    source_options: &str,
) {
    let dir = tempfile::tempdir().expect("dir");
    let output = output_table(dir.path());
    let stop = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn(input.write(Arc::clone(&stop)));
    let child = kill_generations(&output, KILLS, || spawn_child(dir.path(), source_options)).await;
    stop.store(true, Ordering::Release);
    let written = writer.await.expect("writer");
    assert_every_id_once(child, &output, written).await;
    eprintln!(
        "exactly-once files process-kill run ({case}): {KILLS} kills, {written} ids committed once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_local_file_row_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let root = tempfile::tempdir().expect("input root");
    let (directory, staging) = (root.path().join("landing"), root.path().join("staging"));
    std::fs::create_dir(&directory).expect("input directory");
    std::fs::create_dir(&staging).expect("staging directory");
    let options = format!(
        "'path' = '{}', 'stabilisation_delay' = '50ms'",
        location(&directory)
    );
    process_kills_commit_every_id_once(
        "local directory",
        InputDirectory::Local { directory, staging },
        &options,
    )
    .await;
}

/// The S3 case over a fresh prefix named after `name`, with `splits` when given.
#[cfg(feature = "aws")]
async fn process_kills_commit_every_object_row_once(name: &str, splits: Option<u32>) {
    // A persistent bucket may still hold an earlier run's objects under a reused process id.
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after 1970")
        .as_nanos();
    let prefix = format!("files-exactly-once/{name}-{}-{started}", std::process::id());
    let splits = splits.map_or_else(String::new, |splits| format!(", 'splits' = '{splits}'"));
    let options = format!(
        "{}{splits}",
        s3_bucket::files_source_options(&prefix, CHILD_S3_SECRET)
    );
    process_kills_commit_every_id_once(
        &format!("S3 {name}"),
        InputDirectory::S3 { prefix },
        &options,
    )
    .await;
}

#[cfg(feature = "aws")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs S3 on localhost:9000"]
async fn process_kills_commit_every_object_row_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    process_kills_commit_every_object_row_once("single", None).await;
}

#[cfg(feature = "aws")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs S3 on localhost:9000"]
async fn process_kills_commit_every_split_object_row_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    process_kills_commit_every_object_row_once("split", Some(4)).await;
}
