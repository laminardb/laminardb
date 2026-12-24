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

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_nats::jetstream::{
    self,
    stream::{Config as StreamConfig, SubjectTransform},
};
use futures_util::TryStreamExt as _;

use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::ConnectorConfig;
use laminar_connectors::connector::{
    schema_with_source_mutations_and_row_positions, schema_with_source_row_positions,
    source_row_positions, DeliveryGuarantee, SourceBatch, SourceConnector, SourceDrainRequest,
    SourceDrainSettlement, SourcePosition, SourceRowPositionCapability, SourceStart,
};
use laminar_connectors::nats::NatsSource;
use laminar_core::checkpoint::{AssignmentDrainId, CheckpointAttempt};
use laminar_core::state::{NodeId, SourceChannelRoute, VnodeRegistry};

const NATS_URL: &str = "nats://127.0.0.1:4222";
/// Covers a consumer request lost in a broker restart, which fails only at the client's request
/// timeout (10 s) before the reader retries.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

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
    drain_nodes(&mut [source], expected).await.remove(0)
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
async fn a_quiet_filter_from_an_all_start_beside_a_busy_subject_reads_on() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        StreamConfig {
            max_messages: 5,
            ..stream_config("REPLAY_QUIET_ALL", &["quietall.>"])
        },
    )
    .await;
    publish(&ctx, "quietall.other", 0..5).await;
    let config = config("REPLAY_QUIET_ALL", "quietall.read", &[]);

    // Nothing matches when reading begins, and retention turns over on the busy subject during
    // every fetch, by fewer messages than the stream holds.
    let busy = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            for id in 100..130 {
                publish(&ctx, "quietall.other", id..id + 1).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    });
    let mut source = open(config, SourcePosition::Initial).await;
    while !busy.is_finished() {
        assert!(drain(&mut source, 0).await.is_empty());
    }
    busy.await.expect("busy publisher");
    publish(&ctx, "quietall.read", 1..2).await;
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
    let sealed = source
        .resolve_initial_position(&config, DeliveryGuarantee::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(sealed.get_offset("next_sequence"), Some("5"));
    source
        .validate_initial_position(&config, DeliveryGuarantee::AtLeastOnce, &sealed)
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
        .validate_initial_position(&config, DeliveryGuarantee::AtLeastOnce, &sealed)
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

// ── splits ──

/// The source identity that routes split channels to vnodes.
const SPLIT_SOURCE: &str = "orders";
const VNODES: u32 = 8;

/// A stream whose subject transform stores `<prefix>.<key>` as `<prefix>.<partition>.<key>`.
fn partitioned_stream(name: &str, prefix: &str, partitions: u32) -> StreamConfig {
    StreamConfig {
        subject_transform: Some(SubjectTransform {
            source: format!("{prefix}.*"),
            destination: format!("{prefix}.{{{{partition({partitions},1)}}}}.{{{{wildcard(1)}}}}"),
        }),
        ..stream_config(name, &[&format!("{prefix}.*")])
    }
}

/// Publish each id under its own key, so the ids spread over the partitions.
async fn publish_keyed(ctx: &jetstream::Context, prefix: &str, ids: std::ops::Range<i64>) {
    for id in ids {
        publish(ctx, &format!("{prefix}.{id}"), id..id + 1).await;
    }
}

fn split_config(stream: &str, prefix: &str, splits: u32) -> ConnectorConfig {
    let splits = splits.to_string();
    config(
        stream,
        &format!("{prefix}.>"),
        &[("splits", &splits), ("laminar.source.name", SPLIT_SOURCE)],
    )
}

/// One polled batch: each row's id and the input channel its row position names.
struct Drained {
    ids: Vec<i64>,
    channels: Vec<Vec<u8>>,
}

fn drained(source: &NatsSource, batch: SourceBatch) -> Drained {
    let schema = source.schema();
    let records = batch
        .into_records_with_metadata(
            SourceRowPositionCapability::OrderedDeterministic,
            &schema_with_source_row_positions(&schema).unwrap(),
            &schema_with_source_mutations_and_row_positions(&schema).unwrap(),
        )
        .expect("a replay batch names every row's position");
    let positions = source_row_positions(&records)
        .unwrap()
        .expect("row positions");
    Drained {
        ids: ids(&records),
        channels: (0..positions.len())
            .map(|row| positions.get(row).unwrap().partition.to_vec())
            .collect(),
    }
}

/// Each source's batches, read until `expected` ids arrived in all, then for a settle window that
/// catches any extra. Ids are published in order, so a batch's ids ascend in stream order.
async fn drain_batches(sources: &mut [&mut NatsSource], expected: usize) -> Vec<Vec<Drained>> {
    let mut read: Vec<Vec<Drained>> = sources.iter().map(|_| Vec::new()).collect();
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    let mut settle_until = None;
    loop {
        let waited_out = match settle_until {
            Some(until) => tokio::time::Instant::now() >= until,
            None => tokio::time::Instant::now() >= deadline,
        };
        if waited_out {
            return read;
        }
        let mut polled = false;
        for (source, read) in sources.iter_mut().zip(&mut read) {
            if let Some(batch) = source.poll_batch(64).await.expect("poll") {
                let batch = drained(source, batch);
                assert!(
                    batch.ids.is_sorted(),
                    "a batch out of stream order: {:?}",
                    batch.ids
                );
                read.push(batch);
                polled = true;
            }
        }
        let total: usize = read.iter().flatten().map(|batch| batch.ids.len()).sum();
        if settle_until.is_none() && total >= expected {
            settle_until = Some(tokio::time::Instant::now() + Duration::from_millis(500));
        }
        if !polled {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Each source's ids, read as `drain_batches` reads them.
async fn drain_nodes(sources: &mut [&mut NatsSource], expected: usize) -> Vec<Vec<i64>> {
    drain_batches(sources, expected)
        .await
        .into_iter()
        .map(|batches| batches.into_iter().flat_map(|batch| batch.ids).collect())
        .collect()
}

/// Require every row to name the split channel of the partition its message was stored under,
/// `<prefix>.<partition>.<id>`.
async fn assert_rows_name_their_partition(
    ctx: &jetstream::Context,
    stream: &str,
    prefix: &str,
    batches: &[Drained],
) {
    let stream = ctx.get_stream(stream).await.expect("stream");
    let subjects: Vec<(String, usize)> = stream
        .info_with_subjects(format!("{prefix}.>"))
        .await
        .expect("stream subjects")
        .try_collect()
        .await
        .expect("stream subjects");
    let partition_of: HashMap<i64, u32> = subjects
        .into_iter()
        .filter_map(|(subject, _)| {
            let (partition, id) = subject
                .strip_prefix(&format!("{prefix}."))?
                .split_once('.')?;
            Some((id.parse().ok()?, partition.parse().ok()?))
        })
        .collect();
    for batch in batches {
        for (id, channel) in batch.ids.iter().zip(&batch.channels) {
            assert_eq!(
                channel,
                &split_channel(partition_of[id]),
                "id {id} names another channel than its partition"
            );
        }
    }
}

/// The input channel identity of split channel `index`: the source name's length and bytes, then
/// the index, big-endian.
fn split_channel(index: u32) -> Vec<u8> {
    let name = SPLIT_SOURCE.as_bytes();
    let mut channel = u32::try_from(name.len()).unwrap().to_be_bytes().to_vec();
    channel.extend_from_slice(name);
    channel.extend_from_slice(&index.to_be_bytes());
    channel
}

fn sorted(mut ids: Vec<i64>) -> Vec<i64> {
    ids.sort_unstable();
    ids
}

/// Owners of `VNODES` vnodes under which node 1 reads the even channels and node 2 the odd ones,
/// where the route keeps them apart.
fn alternating_owners(splits: u32) -> Vec<NodeId> {
    let mut owners = vec![NodeId(1); VNODES as usize];
    for channel in 0..splits {
        let vnode = SourceChannelRoute::V1.vnode(SPLIT_SOURCE, channel, VNODES.try_into().unwrap());
        owners[vnode as usize] = NodeId(1 + u64::from(channel % 2));
    }
    owners
}

async fn cluster_node(
    config: ConnectorConfig,
    position: SourcePosition,
    registry: &Arc<VnodeRegistry>,
    node: u64,
) -> NatsSource {
    let mut source = NatsSource::new(schema(), None);
    source
        .set_vnode_assignment(SPLIT_SOURCE, Arc::clone(registry), NodeId(node))
        .unwrap();
    try_open(&mut source, config, position)
        .await
        .expect("open split replay source");
    source.drive_control_plane();
    assert!(source.checkpoint_ready().unwrap());
    source
}

/// The cut a commit merges from every participant's cursor.
fn merged(parts: &[SourceCheckpoint], assignment_version: u64) -> SourceCheckpoint {
    let mut merged = SourceCheckpoint::new();
    let mut channels = Vec::new();
    for part in parts {
        for (key, value) in part.offsets() {
            merged.set_offset(key.clone(), value.clone());
        }
        for (key, value) in part.metadata() {
            merged.set_metadata(key.clone(), value.clone());
        }
        channels.extend(
            part.input_channels()
                .expect("split channels")
                .iter()
                .cloned(),
        );
    }
    channels.sort_unstable();
    merged.set_input_channels(channels).unwrap();
    merged.bind_assignment_version(NonZeroU64::new(assignment_version).unwrap());
    merged
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_split_source_reads_every_partition_once_across_a_crash() {
    let ctx = connect().await;
    reset_stream(&ctx, partitioned_stream("SPLIT_RESUME", "split.resume", 4)).await;
    publish_keyed(&ctx, "split.resume", 0..40).await;
    let config = split_config("SPLIT_RESUME", "split.resume", 4);

    let mut first = open(config.clone(), SourcePosition::Initial).await;
    let batches = drain_batches(&mut [&mut first], 40).await.remove(0);
    assert_rows_name_their_partition(&ctx, "SPLIT_RESUME", "split.resume", &batches).await;
    let read = batches.into_iter().flat_map(|batch| batch.ids).collect();
    assert_eq!(sorted(read), (0..40).collect::<Vec<_>>());
    let committed = first.checkpoint();
    assert_eq!(committed.offsets().len(), 4, "{:?}", committed.offsets());
    publish_keyed(&ctx, "split.resume", 40..80).await;
    assert_eq!(drain(&mut first, 40).await.len(), 40);
    drop(first);

    let mut second = open(config, resume(committed)).await;
    assert_eq!(
        sorted(drain(&mut second, 40).await),
        (40..80).collect::<Vec<_>>()
    );
    second.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn split_channels_move_between_nodes_at_a_committed_drain() {
    let ctx = connect().await;
    reset_stream(&ctx, partitioned_stream("SPLIT_MOVE", "split.move", 4)).await;
    publish_keyed(&ctx, "split.move", 0..40).await;
    let config = split_config("SPLIT_MOVE", "split.move", 4);
    let registry = Arc::new(VnodeRegistry::new_unassigned(VNODES));
    registry.set_assignment_and_version(alternating_owners(4).into(), 1);
    let mut a = cluster_node(config.clone(), SourcePosition::Initial, &registry, 1).await;
    let mut b = cluster_node(config, SourcePosition::Initial, &registry, 2).await;

    let batches = drain_batches(&mut [&mut a, &mut b], 40).await;
    for node in &batches {
        assert_rows_name_their_partition(&ctx, "SPLIT_MOVE", "split.move", node).await;
    }
    let read: Vec<Vec<i64>> = batches
        .into_iter()
        .map(|node| node.into_iter().flat_map(|batch| batch.ids).collect())
        .collect();
    assert!(read.iter().all(|ids| !ids.is_empty()), "{read:?}");
    let a_ids: BTreeSet<i64> = read[0].iter().copied().collect();
    assert!(read[1].iter().all(|id| !a_ids.contains(id)), "{read:?}");
    assert_eq!(sorted(read.concat()), (0..40).collect::<Vec<_>>());

    let round = AssignmentDrainId {
        predecessor_version: 1,
        target_version: 2,
        digest: [7; 32],
    };
    let request = SourceDrainRequest::new(round).unwrap();
    let deadline = tokio::time::Instant::now() + DRAIN_TIMEOUT;
    for node in [&mut a, &mut b] {
        node.begin_drain(&request, deadline).unwrap();
        assert!(node.poll_drain_ready(round).unwrap());
    }
    publish_keyed(&ctx, "split.move", 40..60).await;
    for _ in 0..10 {
        for node in [&mut a, &mut b] {
            assert!(
                node.poll_batch(64).await.unwrap().is_none(),
                "read while draining"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let cut = merged(&[a.checkpoint(), b.checkpoint()], 1);
    registry.set_assignment_and_version(vec![NodeId(2); VNODES as usize].into(), 2);
    let settlement =
        SourceDrainSettlement::commit(round, CheckpointAttempt::canonical(2), Arc::new(cut));
    for node in [&mut a, &mut b] {
        node.finish_drain(settlement.clone(), deadline)
            .await
            .unwrap();
    }
    assert_eq!(a.checkpoint().offsets().len(), 0);
    assert_eq!(b.checkpoint().offsets().len(), 4);

    let read = drain_nodes(&mut [&mut a, &mut b], 20).await;
    assert!(read[0].is_empty(), "{read:?}");
    assert_eq!(sorted(read[1].clone()), (40..60).collect::<Vec<_>>());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_failed_node_s_split_channels_resume_from_the_committed_cut() {
    let ctx = connect().await;
    reset_stream(
        &ctx,
        partitioned_stream("SPLIT_FAILOVER", "split.failover", 4),
    )
    .await;
    publish_keyed(&ctx, "split.failover", 0..40).await;
    let config = split_config("SPLIT_FAILOVER", "split.failover", 4);
    let registry = Arc::new(VnodeRegistry::new_unassigned(VNODES));
    registry.set_assignment_and_version(alternating_owners(4).into(), 1);
    let mut a = cluster_node(config.clone(), SourcePosition::Initial, &registry, 1).await;
    let mut b = cluster_node(config.clone(), SourcePosition::Initial, &registry, 2).await;
    assert_eq!(
        drain_nodes(&mut [&mut a, &mut b], 40).await.concat().len(),
        40
    );
    let cut = merged(&[a.checkpoint(), b.checkpoint()], 1);

    // Both read on past the cut; node 1 dies with its reads uncommitted.
    publish_keyed(&ctx, "split.failover", 40..60).await;
    assert_eq!(
        drain_nodes(&mut [&mut a, &mut b], 20).await.concat().len(),
        20
    );
    drop(a);
    drop(b);

    let recovered = Arc::new(VnodeRegistry::new_unassigned(VNODES));
    recovered.set_assignment_and_version(vec![NodeId(2); VNODES as usize].into(), 2);
    let mut survivor = cluster_node(config, resume(cut), &recovered, 2).await;
    assert_eq!(
        sorted(drain(&mut survivor, 20).await),
        (40..60).collect::<Vec<_>>()
    );
    survivor.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_split_source_refuses_a_repartitioned_stream() {
    let ctx = connect().await;
    let stream = partitioned_stream("SPLIT_EDIT", "split.edit", 2);
    reset_stream(&ctx, stream.clone()).await;
    publish_keyed(&ctx, "split.edit", 0..10).await;
    let config = split_config("SPLIT_EDIT", "split.edit", 2);

    let mut source = open(config.clone(), SourcePosition::Initial).await;
    assert_eq!(drain(&mut source, 10).await.len(), 10);
    let committed = source.checkpoint();
    let mut regrouped = stream.clone();
    regrouped.subject_transform = Some(SubjectTransform {
        source: "split.edit.*".into(),
        destination: "split.edit.{{partition(2,1)}}.x.{{wildcard(1)}}".into(),
    });
    ctx.update_stream(&regrouped)
        .await
        .expect("edit the transform");
    publish_keyed(&ctx, "split.edit", 10..12).await;
    let fault = poll_until_fault(&mut source).await;
    assert!(
        fault.contains("LDB-5059") && fault.contains("now writes"),
        "{fault}"
    );
    drop(source);

    let mut source = NatsSource::new(schema(), None);
    let error = try_open(&mut source, config, resume(committed))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("subject transform changed"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs docker compose -f docker-compose.nats.yml up"]
async fn a_split_source_refuses_a_stream_its_channels_do_not_cover() {
    let ctx = connect().await;
    reset_stream(&ctx, stream_config("SPLIT_PLAIN", &["split.plain.*"])).await;
    let mut source = NatsSource::new(schema(), None);
    let error = try_open(
        &mut source,
        split_config("SPLIT_PLAIN", "split.plain", 2),
        SourcePosition::Initial,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("LDB-5059") && error.contains("no subject transform"),
        "{error}"
    );

    reset_stream(&ctx, partitioned_stream("SPLIT_COUNT", "split.count", 2)).await;
    let error = try_open(
        &mut source,
        split_config("SPLIT_COUNT", "split.count", 4),
        SourcePosition::Initial,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("writes 2 partitions"), "{error}");
}
