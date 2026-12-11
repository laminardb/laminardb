//! Exactly-once delivery from a NATS JetStream replay source into a Delta Lake append sink across
//! process kills. The parent publishes ids `0..` to a stream while a child process (this test
//! binary, re-executed) runs an exactly-once pipeline that forwards them through a stream into an
//! append table, and the parent kills the child without warning several times. Every
//! acknowledged id must be committed to the table exactly once: unsplit, and with `splits` over
//! the stream's subject partitions. This is process-kill evidence only; it does not model power
//! loss.
//!
//! Needs `crates/laminar-connectors/tests/docker-compose.nats.yml`; skips when the broker is
//! unreachable unless `LAMINAR_REQUIRE_NATS=1`.

#![cfg(all(feature = "nats", feature = "delta-lake"))]

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, stream::Config as StreamConfig};

#[path = "common/committed_ids.rs"]
mod committed_ids;
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/nats.rs"]
mod nats;

use committed_ids::{assert_every_id_once, forward_ids_to_output, kill_generations, output_table};
use killed_pipeline::{run_until_killed, ChildPipeline};
use nats::{broker, partitioned_stream, NATS_URL};

const CHILD_DIR: &str = "LAMINAR_NATS_EXACT_DIR";
const CHILD_SOURCE: &str = "LAMINAR_NATS_EXACT_SOURCE";
const KILLS: u64 = 4;
const PUBLISH_INTERVAL: Duration = Duration::from_millis(2);
const SPLITS: u32 = 4;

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
        "CREATE SOURCE events (id BIGINT NOT NULL) FROM NATS ('servers' = '{NATS_URL}', \
         {source_options}, 'consumer.mode' = 'replay', 'fetch.max.wait.ms' = '200') \
         FORMAT JSON"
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

fn spawn_child(dir: &Path, source_options: &str) -> ChildPipeline {
    ChildPipeline::spawn(
        "exact_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_SOURCE, OsStr::new(source_options)),
        ],
    )
}

/// Publish ids `0..` until `stop`, each to the subject `subject_of` gives it once the stream
/// acknowledged the one before, and return how many the stream acknowledged.
async fn publish(
    ctx: jetstream::Context,
    subject_of: impl Fn(i64) -> String,
    stop: Arc<AtomicBool>,
) -> i64 {
    let mut id = 0;
    while !stop.load(Ordering::Acquire) {
        ctx.publish(subject_of(id), format!(r#"{{"id":{id}}}"#).into())
            .await
            .expect("publish")
            .await
            .expect("publish ack");
        id += 1;
        tokio::time::sleep(PUBLISH_INTERVAL).await;
    }
    id
}

/// Kill the child pipeline `KILLS` times while ids are published, then require every
/// acknowledged id in the output exactly once.
async fn process_kills_commit_every_id_once(
    ctx: jetstream::Context,
    stream: StreamConfig,
    subject_of: impl Fn(i64) -> String + Send + 'static,
    source_options: &str,
) {
    let _ = ctx.delete_stream(&stream.name).await;
    ctx.create_stream(stream.clone())
        .await
        .expect("create stream");
    let dir = tempfile::tempdir().expect("dir");
    let output = output_table(dir.path());
    let stop = Arc::new(AtomicBool::new(false));
    let publisher = tokio::spawn(publish(ctx.clone(), subject_of, Arc::clone(&stop)));
    let child = kill_generations(&output, KILLS, || spawn_child(dir.path(), source_options)).await;
    stop.store(true, Ordering::Release);
    let published = publisher.await.expect("publisher");
    assert_every_id_once(child, &output, published).await;
    let _ = ctx.delete_stream(&stream.name).await;
    eprintln!(
        "exactly-once NATS process-kill run ({source_options}): {KILLS} kills, {published} ids \
         committed once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_message_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let Some(ctx) = broker().await else {
        return;
    };
    let subject = format!("exact.single.{}", std::process::id());
    let stream = StreamConfig {
        name: format!("EXACT_SINGLE_{}", std::process::id()),
        subjects: vec![subject.clone()],
        ..Default::default()
    };
    let options = format!("'stream' = '{}', 'subject' = '{subject}'", stream.name);
    process_kills_commit_every_id_once(ctx, stream, move |_| subject.clone(), &options).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_partition_exactly_once() {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let Some(ctx) = broker().await else {
        return;
    };
    let subject = format!("exact.split.{}", std::process::id());
    let stream = partitioned_stream(
        format!("EXACT_SPLIT_{}", std::process::id()),
        &subject,
        SPLITS,
    );
    let options = format!(
        "'stream' = '{}', 'subject' = '{subject}.>', 'splits' = '{SPLITS}'",
        stream.name
    );
    process_kills_commit_every_id_once(ctx, stream, move |id| format!("{subject}.{id}"), &options)
        .await;
}
