//! Three-node soaks for a MongoDB change-stream source (`output.mode=history`,
//! `snapshot.mode=never`), which one node at a time follows. A writer inserts documents with ids
//! `0..` into a replica-set collection, acknowledged by the majority. The node that owns the
//! source's home vnode reads the change stream, and a stream forwards each insert's id: at least
//! once to a MongoDB sink that an independent oracle reads, exactly once to a Delta table on S3.
//! The observed leader and each follower are killed inside a checkpoint and rejoin
//! (`kill_rejoin`): when the reading node dies a survivor resumes the stream after the committed
//! resume token, and when the source moves at a rejoin the acquirer resumes after the handoff cut.
//! One more round freezes the reading node with `SIGSTOP` until a survivor reads the stream;
//! resumed, the frozen node must exit fenced.
//!
//! The sharded leg reads the same stream through two mongos. Its collection is sharded by hashed
//! `_id`, so consecutive ids come from different shards, and a quarter of it moves to the other
//! shard after every kill.
//!
//! A new change stream starts at the latest change, so the writer starts only once the owner has
//! read a warm-up update and two checkpoints have committed its position.
//!
//! Every acknowledged id must reach the output and no other id may; at least once, duplicates are
//! reported, and exactly once, the table may hold no id twice after any round. More than one node
//! must have read the stream, and every node must keep committing checkpoints.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc --test cluster_soak \
//!   mongodb_source::three_node_mongodb_source_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc,delta-lake-s3 --test cluster_soak \
//!   mongodb_source::three_node_mongodb_source_delta_eo_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc,delta-lake-s3 --test cluster_soak \
//!   mongodb_source::three_node_sharded_mongodb_source_delta_eo_kill9_soak -- --ignored --exact \
//!   --nocapture
//! ```
//!
//! It reads the shared `LAMINAR_SOAK_CHECKPOINT_URL`, `LAMINAR_SOAK_S3_*`,
//! `LAMINAR_SOAK_KEY_GROUPS`, `LAMINAR_SOAK_INTERVAL_MS`, `LAMINAR_SOAK_MAX_RECOVERY_MS` and
//! `LAMINAR_SOAK_DISCOVERY` knobs, plus `LAMINAR_SOAK_KILLS` (default 4), `LAMINAR_SOAK_SECONDS`
//! (steady phase after the kills, default 30), `LAMINAR_SOAK_RPS` (default 400), the replica set
//! in `LAMINAR_SOAK_MONGODB_SOURCE_URI`, or for the sharded leg the cluster in
//! `LAMINAR_SOAK_MONGODB_SHARDED_URI`, and the output database of the MongoDB sink soak. The
//! exactly-once legs also read `LAMINAR_SOAK_DELTA_BUCKET`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mongodb::bson::{doc, Document};
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::options::{CollectionOptions, WriteConcern};
use mongodb::{Client, Collection};

use super::forwarded_output::ForwardedOutput;
use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, paused_reader_round, record_consumers, steady_phase,
    SoakSettings, CHECKPOINTS_COMPLETED, EVENTS_INGESTED,
};
use super::multi_writer_sinks::block_on;
use super::multi_writer_sinks::mongo::MongoDb;
use super::temporal_pricing::Worker;
use super::{
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    JoinDelivery, Node, ResolvedExecutable, NODES,
};

/// Passed to the nodes as a reference, because a connection URI can carry credentials.
pub(super) const SOURCE_URI: &str = "LAMINAR_SOAK_MONGODB_SOURCE_URI";
const SHARDED_URI: &str = "LAMINAR_SOAK_MONGODB_SHARDED_URI";
pub(super) const SOURCE_DATABASE: &str = "laminar_soak_source";
/// The id of the document warm-up updates change, above any id the writer reaches. The input
/// holds it before any node starts, and the output keeps inserts only.
const WARM_UP: i64 = 1 << 40;
pub(super) const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const WRITE_ATTEMPTS: u32 = 40;
const DUPLICATE_KEY: i32 = 11_000;
/// How long the reading node's ingest must grow, at the writer's rate, to tell it from the others.
const READ_WINDOW: Duration = Duration::from_secs(2);

#[test]
#[ignore = "spawns 3 real laminardb processes with S3 and MongoDB"]
fn three_node_mongodb_source_kill9_soak() {
    soak(JoinDelivery::AtLeastOnce, Deployment::ReplicaSet);
}

#[cfg(feature = "delta-lake-s3")]
#[test]
#[ignore = "spawns 3 real laminardb processes with S3, MongoDB and a Delta sink"]
fn three_node_mongodb_source_delta_eo_kill9_soak() {
    soak(JoinDelivery::ExactlyOnce, Deployment::ReplicaSet);
}

#[cfg(feature = "delta-lake-s3")]
#[test]
#[ignore = "spawns 3 real laminardb processes with S3, sharded MongoDB and a Delta sink"]
fn three_node_sharded_mongodb_source_delta_eo_kill9_soak() {
    soak(JoinDelivery::ExactlyOnce, Deployment::ShardedCluster);
}

/// The MongoDB deployment the source reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Deployment {
    ReplicaSet,
    #[cfg_attr(not(feature = "delta-lake-s3"), allow(dead_code))]
    ShardedCluster,
}

impl Deployment {
    /// The variable that holds its connection URI, for this test and for the nodes.
    pub(super) fn uri_variable(self) -> &'static str {
        match self {
            Self::ReplicaSet => SOURCE_URI,
            Self::ShardedCluster => SHARDED_URI,
        }
    }
}

fn soak(delivery: JoinDelivery, deployment: Deployment) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(delivery);
    let uri_variable = deployment.uri_variable();
    let source_uri = std::env::var(uri_variable)
        .unwrap_or_else(|_| panic!("the MongoDB source soak requires {uri_variable}"));
    let run_id = soak_run_id();
    let checkpoint_url =
        scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints");
    let input = format!("source_{}", run_id.replace('-', "_"));
    block_on(create_input(&source_uri, &input, deployment));
    let (output, sink) = ForwardedOutput::create(
        delivery,
        MongoDb::from_environment,
        &run_id,
        "mongodb-source",
        "history_output",
        "history_forwarded",
    );
    // The rounds check the output while the liveness check holds it.
    let output = RefCell::new(output);

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir: PathBuf = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: MongoDB source node logs in {}", log_dir.display());
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &checkpoint_url,
        "",
        &workload(uri_variable, &input, &sink),
    );

    let mut consumers = BTreeSet::new();
    let mut latest = boot(
        &mut nodes,
        &mut || output.borrow_mut().assert_running(),
        &settings,
        CHECKPOINTS_COMPLETED,
    );
    latest = warm_up(&mut nodes, &source_uri, &input, &settings, latest);
    let acknowledged = Arc::new(AtomicU64::new(0));
    let mut writer = spawn_writer(
        source_uri.clone(),
        input.clone(),
        settings.rps,
        Arc::clone(&acknowledged),
    );
    let mut live = || {
        writer.assert_running();
        output.borrow_mut().assert_running();
    };
    record_consumers(&nodes, &mut consumers);
    let mut killed_followers = BTreeSet::new();
    for round in 0..settings.kills {
        (_, latest) = kill_round(
            &mut nodes,
            &mut live,
            round,
            &mut killed_followers,
            &settings,
            CHECKPOINTS_COMPLETED,
            latest,
        );
        record_consumers(&nodes, &mut consumers);
        // The writer inserts an id only after the majority acknowledged every lower one, so a
        // committed id is at most the count read afterwards.
        #[cfg(feature = "delta-lake-s3")]
        output
            .borrow()
            .assert_round(round, || acknowledged.load(Ordering::Acquire) + 1);
        if deployment == Deployment::ShardedCluster {
            let shard = if round % 2 == 0 { "sh1" } else { "sh2" };
            block_on(move_chunk(&source_uri, &input, shard));
        }
    }
    latest = paused_reader_round(
        &mut nodes,
        &mut live,
        &settings,
        "the change stream",
        READ_WINDOW,
        latest,
    );
    record_consumers(&nodes, &mut consumers);
    steady_phase(
        &mut nodes,
        &mut live,
        settings.steady,
        CHECKPOINTS_COMPLETED,
    );
    wait_for_converged_durable_checkpoint(
        &mut nodes,
        Instant::now() + settings.recovery_ceiling,
        "steady durable progress",
        Some(latest),
    );
    record_consumers(&nodes, &mut consumers);

    let written = writer.stop();
    let duplicates = output
        .into_inner()
        .finish(written, settings.recovery_ceiling);
    assert!(
        consumers.len() > 1,
        "only node {consumers:?} ever read the stream: the source never moved"
    );
    eprintln!(
        "soak: MongoDB source ({deployment:?}, {delivery:?}) across {NODES} nodes: \
         written={written} lost=0 \
         duplicates={duplicates} consumers={consumers:?} kills={} (followers \
         {killed_followers:?})",
        settings.kills
    );
    drop(nodes);
    block_on(async {
        let input = connect(&source_uri, &input).await;
        input.drop().await.expect("drop the input collection");
    });
}

fn workload(uri_variable: &str, input: &str, sink: &str) -> String {
    format!(
        r#"
[[source]]
name = "history_input"
connector = "mongodb-cdc"
[source.properties]
"connection.uri" = "$${{{uri_variable}}}"
database = "{SOURCE_DATABASE}"
collection = "{input}"

# A cluster sink may not read a source directly. The document key is {{"_id": <id>}} in
# canonical Extended JSON, so its digits are the id.
[[pipeline]]
name = "history_forwarded"
sql = "SELECT CAST(regexp_replace(document_key, '[^0-9]', '', 'g') AS BIGINT) AS id FROM history_input WHERE operation = 'insert'"
{sink}"#
    )
}

/// Create the input collection and its warm-up document before any node starts: the source binds
/// the collection's UUID.
async fn create_input(uri: &str, name: &str, deployment: Deployment) {
    let database = connect_database(uri).await;
    database
        .create_collection(name)
        .await
        .expect("create the input collection");
    if deployment == Deployment::ShardedCluster {
        shard_by_hashed_id(uri, name).await;
    }
    connect(uri, name)
        .await
        .insert_one(doc! { "_id": WARM_UP, "updates": 0 })
        .await
        .expect("insert the warm-up document");
}

/// Shard the empty collection `name` by its hashed `_id`, with the quarter that [`move_chunk`]
/// moves on sh2.
pub(super) async fn shard_by_hashed_id(uri: &str, name: &str) {
    let sharded = doc! {
        "shardCollection": format!("{SOURCE_DATABASE}.{name}"),
        "key": { "_id": "hashed" },
    };
    connect_database(uri)
        .await
        .client()
        .database("admin")
        .run_command(sharded)
        .await
        .unwrap_or_else(|error| panic!("shard collection {name}: {error}"));
    move_chunk(uri, name, "sh2").await;
}

/// Move a quarter of the sharded collection `name` to `shard`.
pub(super) async fn move_chunk(uri: &str, name: &str, shard: &str) {
    let moved = connect_database(uri)
        .await
        .client()
        .database("admin")
        .run_command(doc! {
            "moveRange": format!("{SOURCE_DATABASE}.{name}"),
            "min": { "_id": 0_i64 },
            "max": { "_id": i64::MAX / 2 },
            "toShard": shard,
        })
        .await;
    moved.unwrap_or_else(|error| panic!("move a chunk of {name} to {shard}: {error}"));
}

/// The input database, through a client owned by the calling runtime: the driver monitors the
/// server from tasks on that runtime.
async fn connect_database(uri: &str) -> mongodb::Database {
    Client::with_uri_str(uri)
        .await
        .expect("connect to MongoDB")
        .database(SOURCE_DATABASE)
}

/// Create a collection with pre- and post-images before any node starts: a source binds its UUID.
pub(super) async fn create_with_images(uri: &str, name: &str) {
    connect_database(uri)
        .await
        .run_command(doc! {"create": name, "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap_or_else(|error| panic!("create collection {name}: {error}"));
}

/// The input collection, written with the majority's acknowledgement.
pub(super) async fn connect(uri: &str, name: &str) -> Collection<Document> {
    connect_database(uri).await.collection_with_options(
        name,
        CollectionOptions::builder()
            .write_concern(WriteConcern::majority())
            .build(),
    )
}

/// Update the warm-up document until the owner has read a change, then wait for two checkpoints so
/// the committed cut holds the stream's position. Returns the last of them.
fn warm_up(
    nodes: &mut [Node],
    uri: &str,
    input: &str,
    settings: &SoakSettings,
    latest: super::DurableCheckpointStatus,
) -> super::DurableCheckpointStatus {
    wait_for(
        "the source owner to read a warm-up update",
        settings.recovery_ceiling,
        || {
            block_on(async {
                connect(uri, input)
                    .await
                    .update_one(doc! { "_id": WARM_UP }, doc! { "$inc": { "updates": 1 } })
                    .await
            })
            .expect("update the warm-up document");
            nodes
                .iter()
                .any(|node| node.metric(EVENTS_INGESTED).is_some_and(|rows| rows > 0.0))
        },
    );
    let deadline = Instant::now() + settings.recovery_ceiling;
    let first = wait_for_converged_durable_checkpoint(nodes, deadline, "warm-up", Some(latest));
    wait_for_converged_durable_checkpoint(nodes, deadline, "warm-up", Some(first))
}

/// Insert `{_id: id}`. A duplicate key means an earlier attempt already wrote it.
async fn insert(collection: &Collection<Document>, id: u64) -> Result<(), String> {
    let id = i64::try_from(id).expect("ids fit i64");
    let write = tokio::time::timeout(WRITE_TIMEOUT, collection.insert_one(doc! { "_id": id }));
    match write.await.map_err(|_| "insert timed out".to_owned())? {
        Ok(_) => Ok(()),
        Err(error) => match error.kind.as_ref() {
            ErrorKind::Write(WriteFailure::WriteError(failure))
                if failure.code == DUPLICATE_KEY =>
            {
                Ok(())
            }
            _ => Err(error.to_string()),
        },
    }
}

/// Paced writer of ids `0..`. An id is retried until the majority acknowledges it, so the written
/// ids are the prefix `0..written` and no later id reaches the collection; `acknowledged` follows
/// `written`.
fn spawn_writer(uri: String, input: String, rps: u64, acknowledged: Arc<AtomicU64>) -> Worker {
    Worker::spawn("MongoDB writer", move |stop| async move {
        write(&connect(&uri, &input).await, rps, &acknowledged, &stop).await
    })
}

async fn write(
    collection: &Collection<Document>,
    rps: u64,
    acknowledged: &AtomicU64,
    stop: &AtomicBool,
) -> u64 {
    let start = tokio::time::Instant::now();
    let mut written = 0_u64;
    let mut failures = 0_u32;
    // A failed id is retried even after the stop, so the written ids stay a prefix.
    while failures > 0 || !stop.load(Ordering::Acquire) {
        tokio::time::sleep_until(start + Duration::from_secs_f64(written as f64 / rps as f64))
            .await;
        match insert(collection, written).await {
            Ok(()) => {
                written += 1;
                acknowledged.store(written, Ordering::Release);
                failures = 0;
            }
            Err(error) => {
                failures += 1;
                assert!(
                    failures < WRITE_ATTEMPTS,
                    "MongoDB never acknowledged id {written}: {error}"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    written
}
