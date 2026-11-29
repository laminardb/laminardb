//! `consumer.mode=replay` against a real `nats-server`, started as in `nats_integration.rs`:
//!
//! ```text
//! docker compose -f crates/laminar-connectors/tests/docker-compose.nats.yml up -d --wait
//! cargo test --test nats_replay_integration --features nats -- --ignored --test-threads=1
//! ```
//!
//! One thread, because one test restarts the broker the others use.
//!
//! Each test owns its stream. A cursor taken with `checkpoint()` stands for a committed
//! checkpoint; dropping a source without one stands for a crash.

#![cfg(feature = "nats")]
#![allow(clippy::disallowed_types)] // test code: std::HashMap is fine

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use futures_util::TryStreamExt as _;

use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::ConnectorConfig;
use laminar_connectors::connector::{
    DeliveryGuarantee, SourceConnector, SourcePosition, SourceStart,
};
use laminar_connectors::nats::NatsSource;
use laminar_core::checkpoint::CheckpointAttempt;

const NATS_URL: &str = "nats://127.0.0.1:4222";
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

async fn connect() -> jetstream::Context {
    jetstream::new(
        async_nats::connect(NATS_URL)
            .await
            .expect("connect to NATS"),
    )
}

async fn reset_stream(ctx: &jetstream::Context, config: StreamConfig) {
    let _ = ctx.delete_stream(&config.name).await;
    ctx.create_stream(config).await.expect("create stream");
}

fn stream_config(name: &str, subjects: &[&str]) -> StreamConfig {
    StreamConfig {
        name: name.into(),
        subjects: subjects
            .iter()
            .map(|subject| (*subject).to_owned())
            .collect(),
        ..Default::default()
    }
}

async fn publish(ctx: &jetstream::Context, subject: &str, ids: std::ops::Range<i64>) {
    for id in ids {
        ctx.publish(subject.to_owned(), format!(r#"{{"id": {id}}}"#).into())
            .await
            .expect("publish")
            .await
            .expect("publish ack");
    }
}

fn config(stream: &str, subject: &str, extra: &[(&str, &str)]) -> ConnectorConfig {
    let mut properties: HashMap<String, String> = [
        ("servers", NATS_URL),
        ("stream", stream),
        ("subject", subject),
        ("consumer.mode", "replay"),
        ("format", "json"),
        ("fetch.max.wait.ms", "200"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    for (key, value) in extra {
        properties.insert((*key).to_owned(), (*value).to_owned());
    }
    ConnectorConfig::with_properties("nats", properties)
}

async fn open(config: ConnectorConfig, position: SourcePosition) -> NatsSource {
    let mut source = NatsSource::new(schema(), None);
    try_open(&mut source, config, position)
        .await
        .expect("open replay source");
    source
}

async fn try_open(
    source: &mut NatsSource,
    config: ConnectorConfig,
    position: SourcePosition,
) -> Result<(), laminar_connectors::error::ConnectorError> {
    let start = SourceStart::new(config, position, DeliveryGuarantee::AtLeastOnce).unwrap();
    source.start(start).await
}

fn resume(checkpoint: SourceCheckpoint) -> SourcePosition {
    SourcePosition::Resume {
        attempt: CheckpointAttempt::canonical(1),
        checkpoint,
    }
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    let column = batch
        .column_by_name("id")
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .expect("id column");
    column.values().to_vec()
}

/// Read until `expected` ids arrived, then a little longer to catch any extra.
async fn drain(source: &mut NatsSource, expected: usize) -> Vec<i64> {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    let mut read = Vec::new();
    while read.len() < expected && tokio::time::Instant::now() < deadline {
        match source.poll_batch(64).await.expect("poll") {
            Some(batch) => read.extend(ids(&batch.records)),
            None => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    let settle = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < settle {
        if let Some(batch) = source.poll_batch(64).await.expect("poll") {
            read.extend(ids(&batch.records));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    read
}

/// Poll until the source faults, returning the fault.
async fn poll_until_fault(source: &mut NatsSource) -> String {
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        match source.poll_batch(64).await {
            Err(error) => return error.to_string(),
            Ok(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    panic!("the source did not fault within {DRAIN_TIMEOUT:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn resumes_after_a_crash_without_loss_or_duplicate() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_RESUME", &["replay.resume"])).await;
    publish(&ctx, "replay.resume", 0..10).await;
    let config = config("REPLAY_RESUME", "replay.resume", &[]);

    let mut first = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut first, 10).await, (0..10).collect::<Vec<_>>());
    let committed = first.checkpoint();
    assert_eq!(committed.get_offset("next_sequence"), Some("11"));
    publish(&ctx, "replay.resume", 10..20).await;
    assert_eq!(drain(&mut first, 10).await, (10..20).collect::<Vec<_>>());
    drop(first);

    let mut second = open(config, resume(committed)).await;
    assert_eq!(drain(&mut second, 10).await, (10..20).collect::<Vec<_>>());
    second.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn reopens_after_close_on_the_same_instance() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_REOPEN", &["replay.reopen"])).await;
    publish(&ctx, "replay.reopen", 0..5).await;
    let config = config("REPLAY_REOPEN", "replay.reopen", &[]);

    let mut source = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 5).await, (0..5).collect::<Vec<_>>());
    let committed = source.checkpoint();
    source.close().await.unwrap();

    publish(&ctx, "replay.reopen", 5..8).await;
    try_open(&mut source, config, resume(committed))
        .await
        .expect("reopen");
    assert_eq!(drain(&mut source, 3).await, vec![5, 6, 7]);
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn refuses_a_cursor_that_retention_passed() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        StreamConfig {
            max_messages: 5,
            ..stream_config("REPLAY_RETENTION", &["replay.retention"])
        },
    )
    .await;
    publish(&ctx, "replay.retention", 0..3).await;
    let config = config("REPLAY_RETENTION", "replay.retention", &[]);

    let mut source = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 3).await, vec![0, 1, 2]);
    let committed = source.checkpoint();
    source.close().await.unwrap();

    publish(&ctx, "replay.retention", 3..13).await;
    let mut source = NatsSource::new(schema(), None);
    let error = try_open(&mut source, config, resume(committed))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("retention removed it"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn faults_when_retention_overtakes_a_stalled_reader() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        StreamConfig {
            max_messages: 5,
            ..stream_config("REPLAY_STALL", &["replay.stall"])
        },
    )
    .await;
    publish(&ctx, "replay.stall", 0..3).await;
    // One message per fetch and a two-message hand-over queue: the reader stalls on the third.
    let config = config("REPLAY_STALL", "replay.stall", &[("fetch.batch", "1")]);
    let mut source = open(config, SourcePosition::Initial).await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    publish(&ctx, "replay.stall", 3..20).await;
    let error = poll_until_fault(&mut source).await;
    assert!(error.contains("retention removed it"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_quiet_filter_beside_a_busy_subject_keeps_its_cursor_current() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        StreamConfig {
            max_messages: 5,
            ..stream_config("REPLAY_QUIET", &["quiet.>"])
        },
    )
    .await;
    publish(&ctx, "quiet.read", 0..1).await;
    let config = config("REPLAY_QUIET", "quiet.read", &[]);

    let mut source = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 1).await, vec![0]);
    // Retention turns over on the busy subject. Between publishes, idle fetches prove its
    // sequences hold no match, so the quiet cursor keeps ahead of the stream's head.
    for id in 100..110 {
        publish(&ctx, "quiet.other", id..id + 1).await;
        assert!(drain(&mut source, 0).await.is_empty());
    }
    let committed = source.checkpoint();
    assert_eq!(committed.get_offset("next_sequence"), Some("12"));
    source.close().await.unwrap();

    publish(&ctx, "quiet.read", 1..2).await;
    let mut source = open(config, resume(committed)).await;
    assert_eq!(drain(&mut source, 1).await, vec![1]);
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_deleted_consumer_is_replaced_without_duplicates() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_DELETED", &["replay.deleted"])).await;
    publish(&ctx, "replay.deleted", 0..5).await;
    let config = config("REPLAY_DELETED", "replay.deleted", &[]);

    let mut source = open(config, SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 5).await, (0..5).collect::<Vec<_>>());
    let stream = ctx.get_stream("REPLAY_DELETED").await.unwrap();
    let names: Vec<String> = stream.consumer_names().try_collect().await.unwrap();
    assert!(!names.is_empty());
    for name in names {
        stream.delete_consumer(&name).await.unwrap();
    }

    publish(&ctx, "replay.deleted", 5..10).await;
    assert_eq!(drain(&mut source, 5).await, (5..10).collect::<Vec<_>>());
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn refuses_a_cursor_of_a_recreated_stream() {
    let ctx = connect().await;
    let stream = stream_config("REPLAY_RECREATED", &["replay.recreated"]);
    reset_stream(&ctx, stream.clone()).await;
    publish(&ctx, "replay.recreated", 0..3).await;
    let config = config("REPLAY_RECREATED", "replay.recreated", &[]);

    let mut source = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 3).await, vec![0, 1, 2]);
    let committed = source.checkpoint();
    source.close().await.unwrap();

    reset_stream(&ctx, stream).await;
    publish(&ctx, "replay.recreated", 0..3).await;
    let mut source = NatsSource::new(schema(), None);
    let error = try_open(&mut source, config, resume(committed))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("recreated"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn sealed_start_resolves_validates_and_installs() {
    let ctx = connect().await;
    let stream = stream_config("REPLAY_SEALED", &["replay.sealed"]);
    reset_stream(&ctx, stream.clone()).await;
    publish(&ctx, "replay.sealed", 0..4).await;
    let config = config(
        "REPLAY_SEALED",
        "replay.sealed",
        &[("deliver.policy", "new")],
    );

    let mut source = NatsSource::new(schema(), None);
    let sealed = source.resolve_initial_position(&config).await.unwrap();
    assert_eq!(sealed.get_offset("next_sequence"), Some("5"));
    source
        .validate_initial_position(&config, &sealed)
        .await
        .unwrap();

    publish(&ctx, "replay.sealed", 4..6).await;
    try_open(
        &mut source,
        config.clone(),
        SourcePosition::Initialized {
            checkpoint: sealed.clone(),
        },
    )
    .await
    .unwrap();
    assert_eq!(drain(&mut source, 2).await, vec![4, 5]);
    source.close().await.unwrap();

    reset_stream(&ctx, stream).await;
    let error = source
        .validate_initial_position(&config, &sealed)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("recreated"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_start_time_resolves_to_the_first_later_sequence() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_TIME", &["replay.time"])).await;
    publish(&ctx, "replay.time", 0..3).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let cutoff = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    publish(&ctx, "replay.time", 3..6).await;

    let config = config(
        "REPLAY_TIME",
        "replay.time",
        &[("deliver.policy", "by_start_time"), ("start.time", &cutoff)],
    );
    let mut source = open(config, SourcePosition::Initial).await;
    assert_eq!(source.checkpoint().get_offset("next_sequence"), Some("4"));
    assert_eq!(drain(&mut source, 3).await, vec![3, 4, 5]);
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_message_that_does_not_decode_halts_the_source_naming_it() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_POISON", &["replay.poison"])).await;
    publish(&ctx, "replay.poison", 0..1).await;
    ctx.publish("replay.poison".to_owned(), "not json".into())
        .await
        .unwrap()
        .await
        .unwrap();
    let mut source = open(
        config("REPLAY_POISON", "replay.poison", &[]),
        SourcePosition::Initial,
    )
    .await;
    let error = poll_until_fault(&mut source).await;
    assert!(error.contains("sequence 2 does not decode"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn an_all_start_on_a_stream_at_its_limit_reads_while_retention_turns_over() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        StreamConfig {
            max_messages: 5,
            ..stream_config("REPLAY_EDGE", &["replay.edge"])
        },
    )
    .await;
    publish(&ctx, "replay.edge", 0..5).await;
    // The publisher runs until the source has read enough, so retention turns over throughout.
    let stop = Arc::new(AtomicBool::new(false));
    let publisher = {
        let (ctx, stop) = (ctx.clone(), Arc::clone(&stop));
        tokio::spawn(async move {
            let mut id = 5;
            while !stop.load(Ordering::Acquire) {
                publish(&ctx, "replay.edge", id..id + 1).await;
                id += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };

    // Every publish trims the head, so a start anchored to the first sequence at open would
    // already be behind retention at the first fetch.
    let mut source = open(
        config("REPLAY_EDGE", "replay.edge", &[]),
        SourcePosition::Initial,
    )
    .await;
    let read = drain(&mut source, 20).await;
    stop.store(true, Ordering::Release);
    publisher.await.unwrap();
    assert!(read.len() >= 20, "read only {read:?}");
    // The first id read may be any retained one; after it, none may be skipped.
    assert!(
        read.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "{read:?}"
    );
    source.close().await.unwrap();
}

/// Restart the compose broker; its file-backed streams survive, its memory consumers do not.
fn restart_broker() {
    let compose_file = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/docker-compose.nats.yml");
    let status = std::process::Command::new("docker")
        .args(["compose", "-f", compose_file, "restart", "nats"])
        .status()
        .expect("docker compose restart nats");
    assert!(status.success(), "docker compose restart exited non-zero");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up; restarts the broker"]
async fn reads_on_after_a_broker_restart_without_loss_or_fault() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_RESTART", &["replay.restart"])).await;
    publish(&ctx, "replay.restart", 0..5).await;
    let mut source = open(
        config("REPLAY_RESTART", "replay.restart", &[]),
        SourcePosition::Initial,
    )
    .await;
    assert_eq!(drain(&mut source, 5).await, (0..5).collect::<Vec<_>>());

    restart_broker();
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    let ctx = loop {
        if let Ok(client) = async_nats::connect(NATS_URL).await {
            let ctx = jetstream::new(client);
            if ctx.get_stream("REPLAY_RESTART").await.is_ok() {
                break ctx;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the stream never came back"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    publish(&ctx, "replay.restart", 5..10).await;
    assert_eq!(drain(&mut source, 5).await, (5..10).collect::<Vec<_>>());
    source.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_message_that_is_not_one_row_halts_the_source_naming_it() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("REPLAY_CSV", &["replay.csv"])).await;
    for payload in ["1", "2\n3"] {
        ctx.publish("replay.csv".to_owned(), payload.into())
            .await
            .unwrap()
            .await
            .unwrap();
    }
    let mut source = open(
        config("REPLAY_CSV", "replay.csv", &[("format", "csv")]),
        SourcePosition::Initial,
    )
    .await;
    let error = poll_until_fault(&mut source).await;
    assert!(error.contains("sequence 2"), "{error}");
}
