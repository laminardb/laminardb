//! Exactly-once MongoDB sinks that apply changes to documents (`upsert` and `cdc_replay`) across
//! process kills. The parent writes to a collection while a child process (this test binary,
//! re-executed) keeps two copies of it in another database: one that a `changelog` source upserts,
//! one that a `history` source replays. The parent kills the child without warning, most times
//! while one of its transactions is open, and follows the copies through a change stream of its
//! own. Every write to the collection makes a new version of a document and ids are never reused,
//! so a copy that takes a change twice, or takes back a newer one, shows it: each document's
//! versions must only grow in the upserted copy, must grow by one in the replayed copy, and nothing
//! may follow its delete. At the end both copies must equal the collection. Another pipeline
//! inserts rows so large that a checkpoint takes several transactions, and is killed between them.
//! Append sinks are covered further by `mongodb_exactly_once.rs`.
//!
//! Needs `docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait`. A test skips when
//! the fixture is unreachable, unless `LAMINAR_REQUIRE_MONGODB_CDC=1` is set.

#![cfg(feature = "mongodb-cdc")]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::TryStreamExt;
use laminar_db::DeliveryGuarantee;
use mongodb::bson::{doc, Document};
use mongodb::change_stream::event::{ChangeStreamEvent, OperationType};
use mongodb::change_stream::ChangeStream;
use mongodb::Client;

#[path = "common/killed_pipeline.rs"]
#[allow(dead_code)]
mod killed_pipeline;
#[path = "common/mongodb.rs"]
#[allow(dead_code)]
mod mongodb_fixture;
#[path = "common/mongodb_writer.rs"]
mod mongodb_writer;
#[path = "common/sharded_mongodb.rs"]
mod sharded_mongodb;

use killed_pipeline::{run_until_killed, ChildPipeline};
use mongodb_fixture::{mongo, unique, MONGO_URI};
use mongodb_writer::{collection_versions, new_collection, seed, version, write};
use sharded_mongodb::{shard_by_hashed_id, MONGO_SHARDED_URI};

const CHILD_DIR: &str = "LAMINAR_MONGODB_SINK_DIR";
/// The child pipeline's SQL statements, as a JSON array.
const CHILD_STATEMENTS: &str = "LAMINAR_MONGODB_SINK_STATEMENTS";
const CHILD_DELIVERY: &str = "LAMINAR_MONGODB_SINK_DELIVERY";
/// The name by which the server knows the sinks' connections.
const SINK_APP: &str = "laminardb-exact-sink";
const COPIES: [&str; 2] = ["upserted", "replayed"];
/// The collection beside the copies whose first document ends their change stream.
const END: &str = "end";
/// The collection beside the copies that holds the commit markers.
const COMMITS: &str = "laminardb_commits";
const KILLS: u32 = 8;
/// Documents in the collection before the first generation starts: a copy of several commits.
const SEED: i64 = 100_000;
const CATCH_UP: Duration = Duration::from_secs(180);
/// How long a generation may apply no change. The copy itself takes minutes on a slow machine.
const STALLED: Duration = Duration::from_secs(60);

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn killed_child_pipeline() {
    let (Some(dir), Ok(statements), Ok(delivery)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_STATEMENTS),
        std::env::var(CHILD_DELIVERY),
    ) else {
        return;
    };
    let statements: Vec<String> = serde_json::from_str(&statements).expect("statements");
    let delivery = delivery.parse().expect("delivery guarantee");
    run_until_killed(&dir.join("storage"), &statements, delivery).await;
}

fn spawn_child(dir: &Path, statements: &[String], delivery: DeliveryGuarantee) -> ChildPipeline {
    let statements = serde_json::to_string(statements).expect("statements");
    ChildPipeline::spawn(
        "killed_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_STATEMENTS, OsStr::new(&statements)),
            (CHILD_DELIVERY, OsStr::new(&delivery.to_string())),
        ],
    )
}

/// Copy collection `docs` of `database` into both collections of `copies`.
fn statements(uri: &str, database: &str, copies: &str) -> Vec<String> {
    let source = format!(
        "'connection.uri' = '{uri}', 'database' = '{database}', 'collection' = 'docs', \
         'full.document.mode' = 'required', 'snapshot.mode' = 'initial'"
    );
    // An at-least-once sink then writes between checkpoints; an exactly-once one ignores it.
    let sink = format!(
        "'connection.uri' = '{uri}&appName={SINK_APP}', 'database' = '{copies}', \
         'flush.interval.ms' = '20'"
    );
    vec![
        format!(
            "CREATE SOURCE changes (_id BIGINT NOT NULL, v BIGINT, __weight BIGINT NOT NULL, \
             PRIMARY KEY (_id)) FROM \"mongodb-cdc\" ({source}, 'output.mode' = 'changelog')"
        ),
        format!("CREATE SOURCE history FROM \"mongodb-cdc\" ({source})"),
        format!(
            "CREATE SINK upserted FROM changes INTO \"mongodb-sink\" ({sink}, \
             'collection' = 'upserted', 'write.mode' = 'upsert', \
             'write.mode.key_fields' = '_id')"
        ),
        format!(
            "CREATE SINK replayed FROM history INTO \"mongodb-sink\" ({sink}, \
             'collection' = 'replayed', 'write.mode' = 'cdc_replay', \
             'replay.source.namespace' = '{database}.docs')"
        ),
    ]
}

/// Follow the copies until a document reaches `END`, counting their changes in `applied`. Returns
/// the changes that repeat or take back an earlier one.
async fn follow_copies(
    mut stream: ChangeStream<ChangeStreamEvent<Document>>,
    applied: Arc<AtomicU64>,
) -> Vec<String> {
    let mut repeated = Vec::new();
    // Each document's version in a copy, or `None` once it is deleted.
    let mut current = BTreeMap::<(String, i64), Option<i64>>::new();
    loop {
        let event = stream.try_next().await.expect("change stream");
        let event = event.expect("an open change stream");
        let copy = event.ns.and_then(|namespace| namespace.coll);
        let copy = copy.expect("collection");
        if copy == END {
            return repeated;
        }
        if !COPIES.contains(&copy.as_str()) {
            continue;
        }
        let key = event.document_key.expect("document key");
        let id = key.get_i64("_id").expect("_id");
        let next = match event.operation_type {
            OperationType::Delete => None,
            OperationType::Update => {
                let update = event.update_description.expect("update");
                Some(version(&update.updated_fields))
            }
            _ => Some(version(&event.full_document.expect("full document"))),
        };
        let previous = current.insert((copy.clone(), id), next);
        let is_next = match (previous, next) {
            (None, Some(_)) => true,
            (None | Some(None), _) => false,
            (Some(Some(_)), None) => true,
            (Some(Some(before)), Some(after)) if copy == "replayed" => after == before + 1,
            (Some(Some(before)), Some(after)) => after > before,
        };
        if !is_next {
            repeated.push(format!("{copy} {id}: {previous:?} -> {next:?}"));
        }
        applied.fetch_add(1, Ordering::AcqRel);
    }
}

/// How many transactions of the sinks are open.
async fn open_transactions(client: &Client) -> usize {
    let admin = client.database("admin");
    let operations = admin
        .aggregate([
            doc! { "$currentOp": { "allUsers": true, "idleSessions": true } },
            doc! { "$match": { "transaction.parameters.autocommit": false, "appName": SINK_APP } },
        ])
        .await
        .expect("current operations");
    let operations: Vec<Document> = operations.try_collect().await.expect("current operations");
    operations.len()
}

/// Kill the child `KILLS` times, each once a generation has applied changes of its own and, with
/// `inside_transactions`, while a transaction of its sinks is open. The later half waits until both
/// copies hold the seeded documents, so it falls between changes of the writer. Returns the
/// generation started after the last kill and how many kills left a transaction open.
async fn kill_while_applying(
    client: &Client,
    applied: &AtomicU64,
    inside_transactions: bool,
    spawn: impl Fn() -> ChildPipeline,
) -> (ChildPipeline, u32) {
    let mut child = spawn();
    let (mut seen, mut left_open) = (0, 0);
    for kill in 0..KILLS {
        if kill == KILLS / 2 {
            seen = seen.max(2 * SEED.unsigned_abs());
        }
        let (mut reached, mut deadline) = (0, Instant::now() + STALLED);
        while reached <= seen {
            child.assert_running();
            let changes = applied.load(Ordering::Acquire);
            if changes > reached {
                (reached, deadline) = (changes, Instant::now() + STALLED);
            }
            assert!(
                Instant::now() < deadline,
                "generation {kill} stopped at {reached} changes"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        while inside_transactions && open_transactions(client).await == 0 {
            assert!(Instant::now() < deadline, "generation {kill} is idle");
        }
        child.kill();
        left_open += u32::from(open_transactions(client).await > 0);
        // What this generation has applied reaches the change stream first.
        tokio::time::sleep(Duration::from_millis(300)).await;
        seen = applied.load(Ordering::Acquire);
        eprintln!("kill {kill}: {seen} changes applied, {left_open} transactions left open");
        child = spawn();
    }
    (child, left_open)
}

/// Kill a pipeline that copies a changing collection, and return the changes that a copy took again
/// once both copies equal the collection.
async fn repeated_changes(
    uri: &'static str,
    delivery: DeliveryGuarantee,
) -> Option<(Vec<String>, u32)> {
    let client = mongo(uri).await?;
    let is_sharded = uri == MONGO_SHARDED_URI;
    let (database, copies) = (unique("applied_source"), unique("applied"));
    let docs = new_collection(&client, &database).await;
    let output = client.database(&copies);
    if is_sharded {
        shard_by_hashed_id(&client, &database, "docs").await;
    }
    for copy in COPIES {
        output.create_collection(copy).await.expect("copy");
        if is_sharded {
            shard_by_hashed_id(&client, &copies, copy).await;
        }
    }
    let applied = Arc::new(AtomicU64::new(0));
    let stream = output.watch().await.expect("change stream");
    let follower = tokio::spawn(follow_copies(stream, Arc::clone(&applied)));
    seed(&docs, SEED).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn(write(
        client.clone(),
        docs.clone(),
        SEED,
        Arc::new(AtomicBool::new(true)),
        Arc::clone(&stop),
    ));

    let dir = tempfile::tempdir().expect("dir");
    let statements = statements(uri, &database, &copies);
    let spawn = || spawn_child(dir.path(), &statements, delivery);
    // A mongos does not report the transactions of the other one.
    let inside_transactions = delivery == DeliveryGuarantee::ExactlyOnce && !is_sharded;
    let (mut child, left_open) =
        kill_while_applying(&client, &applied, inside_transactions, spawn).await;
    stop.store(true, Ordering::Release);
    let (rounds, _) = writer.await.expect("writer");

    let source = collection_versions(&docs).await;
    let deadline = Instant::now() + CATCH_UP;
    for copy in COPIES {
        while collection_versions(&output.collection(copy)).await != source {
            child.assert_running();
            assert!(Instant::now() < deadline, "'{copy}' is not the collection");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    child.kill();
    // A sink transaction first replaces its commit marker, which must be unchanged. So the delete
    // waits for an open transaction, and a later one finds no marker and cannot commit.
    let markers = output.collection::<Document>(COMMITS);
    markers.delete_many(doc! {}).await.expect("commit markers");
    let end = output.collection::<Document>(END);
    end.insert_one(doc! {}).await.expect("end");
    let followed = tokio::time::timeout(CATCH_UP, follower).await;
    let repeated = followed.expect("the end of the changes").expect("follower");
    let _ = client.database(&database).drop().await;
    let _ = output.drop().await;
    eprintln!(
        "{delivery} MongoDB copies: {KILLS} kills ({left_open} left a transaction open), {rounds} \
         write rounds, {} changes applied, {} of them again",
        applied.load(Ordering::Acquire),
        repeated.len()
    );
    Some((repeated, left_open))
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_apply_every_change_once() {
    let run = repeated_changes(MONGO_URI, DeliveryGuarantee::ExactlyOnce).await;
    let Some((repeated, left_open)) = run else {
        return;
    };
    assert!(
        repeated.is_empty(),
        "{:?}",
        &repeated[..repeated.len().min(8)]
    );
    assert!(left_open > 0, "no kill left a transaction open");
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_apply_every_change_of_a_sharded_collection_once() {
    let run = repeated_changes(MONGO_SHARDED_URI, DeliveryGuarantee::ExactlyOnce).await;
    let Some((repeated, _)) = run else {
        return;
    };
    assert!(
        repeated.is_empty(),
        "{:?}",
        &repeated[..repeated.len().min(8)]
    );
}

/// Each checkpoint holds more than the 16 MiB that one transaction takes, and every kill comes
/// after a part of one is committed, so the next generation must add exactly the rest.
#[tokio::test(flavor = "multi_thread")]
async fn kills_between_the_transactions_of_a_checkpoint_insert_every_row_once() {
    let Some(client) = mongo(MONGO_URI).await else {
        return;
    };
    let database = unique("split");
    let output = client.database(&database);
    output.create_collection("out").await.expect("target");
    let statements = [
        "CREATE SOURCE numbers FROM GENERATOR ('rows.per.second' = '1500')".to_owned(),
        "CREATE STREAM wide AS SELECT seq, REPEAT('x', 65536) AS pad FROM numbers".to_owned(),
        format!(
            "CREATE SINK out FROM wide INTO \"mongodb-sink\" ('connection.uri' = '{MONGO_URI}', \
             'database' = '{database}', 'collection' = 'out', 'epoch.max.bytes' = '268435456')"
        ),
    ];
    let dir = tempfile::tempdir().expect("dir");
    let spawn = || spawn_child(dir.path(), &statements, DeliveryGuarantee::ExactlyOnce);
    let markers = output.collection::<Document>(COMMITS);
    let split_checkpoint = async || {
        let marker = markers.find_one(doc! {}).await.expect("commit marker")?;
        let cursor = marker.get_document("publishing").ok()?;
        Some(cursor.get_i64("checkpoint_id").expect("checkpoint_id"))
    };

    let mut child = spawn();
    let (mut kills, mut split) = (0, None);
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        while split_checkpoint().await <= split {
            child.assert_running();
            assert!(
                Instant::now() < deadline,
                "{kills} kills, no checkpoint is split after {split:?}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        child.kill();
        // Rows of a later checkpoint show a gap if the end of a split one is missing.
        if kills == 4 {
            break;
        }
        // The transaction that was open can still have completed the checkpoint.
        if let Some(checkpoint) = split_checkpoint().await {
            split = Some(checkpoint);
            kills += 1;
            eprintln!("kill {kills}: a part of checkpoint {checkpoint} is published");
        }
        child = spawn();
    }

    let target = output.collection::<Document>("out");
    let found = target.find(doc! {}).projection(doc! { "seq": 1 }).await;
    let rows: Vec<Document> = found.expect("find").try_collect().await.expect("rows");
    let mut numbers: Vec<i64> = rows.iter().map(|row| row.get_i64("seq").unwrap()).collect();
    numbers.sort_unstable();
    eprintln!(
        "{} rows after {kills} kills between transactions",
        numbers.len()
    );
    let wrong = (0..)
        .zip(&numbers)
        .find(|(expected, number)| expected != *number);
    assert_eq!(wrong, None, "a row is missing or there twice");
    let _ = output.drop().await;
}

/// The same kills show changes again without exactly-once, so the tests above can fail.
#[tokio::test(flavor = "multi_thread")]
async fn an_at_least_once_sink_applies_changes_again() {
    let run = repeated_changes(MONGO_URI, DeliveryGuarantee::AtLeastOnce).await;
    let Some((repeated, _)) = run else {
        return;
    };
    assert!(!repeated.is_empty(), "no change was applied again");
}
