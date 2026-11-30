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
#![allow(clippy::disallowed_types)]

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use async_nats::jetstream::{self, stream::Config as StreamConfig};

#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/nats.rs"]
mod nats;

use killed_pipeline::{location, run_until_killed, ChildPipeline};
use nats::{broker, partitioned_stream, NATS_URL};

const CHILD_DIR: &str = "LAMINAR_NATS_EXACT_DIR";
const CHILD_SOURCE: &str = "LAMINAR_NATS_EXACT_SOURCE";
const KILLS: u64 = 4;
const PUBLISH_INTERVAL: Duration = Duration::from_millis(2);
const SPLITS: u32 = 4;

/// How often the sink committed each id.
type Committed = BTreeMap<i64, u32>;

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn exact_child_pipeline() {
    let (Some(dir), Ok(source_options)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_SOURCE),
    ) else {
        return;
    };
    let statements = [
        format!(
            "CREATE SOURCE events (id BIGINT NOT NULL) FROM NATS ('servers' = '{NATS_URL}', \
             {source_options}, 'consumer.mode' = 'replay', 'fetch.max.wait.ms' = '200') \
             FORMAT JSON"
        ),
        "CREATE STREAM forwarded AS SELECT id FROM events".to_string(),
        format!(
            "CREATE SINK out FROM forwarded INTO \"delta-lake\" ('table.path' = '{}', \
             'write.mode' = 'append', 'auto.create' = 'true')",
            location(&dir.join("output"))
        ),
    ];
    run_until_killed(&dir.join("storage"), &statements).await;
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

/// The ids the sink committed; empty until it created the table.
async fn committed(output: &Path) -> Committed {
    let mut ids = Committed::new();
    let ctx = datafusion::prelude::SessionContext::new();
    if laminar_connectors::lakehouse::delta_table_provider::register_delta_table(
        &ctx,
        "t",
        &location(output),
        HashMap::new(),
    )
    .await
    .is_err()
    {
        return ids;
    }
    for batch in ctx
        .sql("SELECT id FROM t")
        .await
        .expect("plan the output scan")
        .collect()
        .await
        .expect("read the output table")
    {
        for id in batch.column(0).as_primitive::<Int64Type>().values() {
            *ids.entry(*id).or_default() += 1;
        }
    }
    ids
}

fn total(ids: &Committed) -> u64 {
    ids.values().map(|count| u64::from(*count)).sum()
}

fn assert_committed_once(ids: &Committed) {
    let twice: Vec<_> = ids
        .iter()
        .filter(|(_, count)| **count > 1)
        .take(8)
        .collect();
    assert!(
        twice.is_empty(),
        "ids committed more than once (id, count): {twice:?}"
    );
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
    let output = dir.path().join("output");
    let stop = Arc::new(AtomicBool::new(false));
    let publisher = tokio::spawn(publish(ctx.clone(), subject_of, Arc::clone(&stop)));
    let mut child = spawn_child(dir.path(), source_options);

    // Each generation commits new ids before it is killed, so every kill follows a committed
    // epoch while later reads are uncommitted: a broken abort or resume shows up as an id
    // committed twice.
    let mut seen = 0;
    for kill in 0..KILLS {
        let deadline = Instant::now() + Duration::from_secs(60);
        let now = loop {
            child.assert_running();
            let now = committed(&output).await;
            if total(&now) > seen {
                break now;
            }
            assert!(
                Instant::now() < deadline,
                "generation {kill} committed nothing new"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_committed_once(&now);
        tokio::time::sleep(Duration::from_millis(100 + 173 * kill % 400)).await;
        drop(child);
        // Only what the next generation commits counts as its progress.
        seen = total(&committed(&output).await);
        child = spawn_child(dir.path(), source_options);
    }
    stop.store(true, Ordering::Release);
    let published = publisher.await.expect("publisher");

    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        child.assert_running();
        let got = committed(&output).await;
        assert_committed_once(&got);
        if got.len() as i64 == published {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "after {KILLS} kills, {} of the {published} published ids were committed",
            got.len()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    // The child may still commit until it is gone, so the final table is read after it.
    drop(child);
    let got = committed(&output).await;
    assert_committed_once(&got);
    assert_eq!(got.len() as i64, published, "the final table lost ids");
    let outside: Vec<_> = got
        .keys()
        .filter(|id| !(0..published).contains(*id))
        .collect();
    assert!(outside.is_empty(), "ids never published: {outside:?}");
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
