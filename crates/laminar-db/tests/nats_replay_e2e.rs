//! NATS JetStream through the public SQL path with `consumer.mode = 'replay'`: `CREATE SOURCE ...
//! FROM NATS` with a watermark, a stream and a files sink, across a restart from the committed
//! stream sequence.
//!
//! Needs `crates/laminar-connectors/tests/docker-compose.nats.yml`; skips when the broker is
//! unreachable unless `LAMINAR_REQUIRE_NATS=1`.

#![cfg(all(feature = "nats", feature = "files"))]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, stream::Config as StreamConfig};
use laminar_db::{DeliveryGuarantee, LaminarDB};

const NATS_URL: &str = "nats://127.0.0.1:4222";
const CONVERGE: Duration = Duration::from_secs(30);

async fn broker() -> Option<jetstream::Context> {
    match tokio::time::timeout(Duration::from_secs(3), async_nats::connect(NATS_URL)).await {
        Ok(Ok(client)) => Some(jetstream::new(client)),
        _ if std::env::var("LAMINAR_REQUIRE_NATS").is_ok_and(|value| value == "1") => {
            panic!("NATS is required but {NATS_URL} is unreachable")
        }
        _ => {
            eprintln!("skipping: NATS not reachable");
            None
        }
    }
}

async fn publish(ctx: &jetstream::Context, subject: &str, ids: std::ops::Range<i64>) {
    for id in ids {
        let payload = format!(r#"{{"id":{id},"event_time":{}}}"#, 1_795_000_000_000 + id);
        ctx.publish(subject.to_owned(), payload.into())
            .await
            .expect("publish")
            .await
            .expect("publish ack");
    }
}

async fn open(storage: &Path) -> Arc<LaminarDB> {
    LaminarDB::builder()
        .storage_dir(storage)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .build()
        .await
        .expect("open database")
}

async fn pipeline(db: &LaminarDB, stream: &str, subject: &str, out: &Path) {
    db.execute(&format!(
        "CREATE SOURCE events (
             id BIGINT NOT NULL,
             event_time TIMESTAMP NOT NULL,
             WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
         ) FROM NATS (
             'servers' = '{NATS_URL}', 'stream' = '{stream}', 'subject' = '{subject}',
             'consumer.mode' = 'replay', 'fetch.max.wait.ms' = '200'
         ) FORMAT JSON"
    ))
    .await
    .expect("create source");
    db.execute("CREATE STREAM forwarded AS SELECT id, event_time FROM events")
        .await
        .expect("create stream");
    db.execute(&format!(
        "CREATE SINK out FROM forwarded INTO FILES (path = '{}') FORMAT JSON",
        out.display().to_string().replace('\\', "/")
    ))
    .await
    .expect("create sink");
}

/// How often each id appears in the sink's files.
fn sink_ids(out: &Path) -> BTreeMap<i64, usize> {
    let mut ids = BTreeMap::new();
    for entry in std::fs::read_dir(out).expect("sink directory").flatten() {
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("jsonl") {
            continue;
        }
        for line in std::fs::read_to_string(&path).expect("sink file").lines() {
            let value: serde_json::Value = serde_json::from_str(line).expect("json row");
            *ids.entry(value["id"].as_i64().expect("id")).or_insert(0) += 1;
        }
    }
    ids
}

/// Checkpoint until the sink holds every id in `expected`.
async fn checkpoint_until(db: &LaminarDB, out: &Path, expected: std::ops::Range<i64>) {
    let deadline = tokio::time::Instant::now() + CONVERGE;
    loop {
        assert!(db.checkpoint().await.expect("checkpoint").success);
        let ids = sink_ids(out);
        if expected.clone().all(|id| ids.contains_key(&id)) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sink never held {expected:?}: {ids:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replay_source_resumes_from_the_committed_sequence_after_a_restart() {
    let Some(ctx) = broker().await else {
        return;
    };
    let stream = format!("E2E_REPLAY_{}", std::process::id());
    let subject = format!("e2e.replay.{}", std::process::id());
    let _ = ctx.delete_stream(&stream).await;
    ctx.create_stream(StreamConfig {
        name: stream.clone(),
        subjects: vec![subject.clone()],
        ..Default::default()
    })
    .await
    .expect("create stream");
    let dir = tempfile::tempdir().unwrap();
    let (storage, out) = (dir.path().join("storage"), dir.path().join("out"));
    std::fs::create_dir_all(&out).unwrap();

    publish(&ctx, &subject, 0..100).await;
    {
        let db = open(&storage).await;
        pipeline(&db, &stream, &subject, &out).await;
        db.start().await.expect("start");
        checkpoint_until(&db, &out, 0..100).await;
        // Read after the last checkpoint: replayed after the restart.
        publish(&ctx, &subject, 100..150).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        db.shutdown().await.expect("shutdown");
    }
    publish(&ctx, &subject, 150..200).await;
    {
        let db = open(&storage).await;
        pipeline(&db, &stream, &subject, &out).await;
        db.start().await.expect("restart");
        checkpoint_until(&db, &out, 0..200).await;
        db.shutdown().await.expect("shutdown");
    }
    let ids = sink_ids(&out);
    assert!(ids.keys().all(|id| (0..200).contains(id)), "{ids:?}");
    // The restart resumed at the committed sequence, so nothing before it was read twice.
    assert!(
        (0..100).all(|id| ids[&id] == 1),
        "committed ids were replayed: {ids:?}"
    );
    let _ = ctx.delete_stream(&stream).await;
}
