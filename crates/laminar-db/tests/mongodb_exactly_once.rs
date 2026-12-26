//! Exactly-once delivery from a MongoDB change stream into Delta Lake, Iceberg and Kafka append
//! sinks across process kills. The parent seeds a collection and keeps writing to it (inserts,
//! `$inc` updates, deletes and multi-document transactions) while a child process (this test
//! binary, re-executed) runs an exactly-once pipeline that copies the collection, follows its
//! change stream and forwards every change through a stream into an append table or topic. The
//! parent kills the child without warning several times, the first time inside the copy. Every
//! write makes a new version `(_id, v)` of a document, and ids are never reused, so the output may
//! hold each version at most once, and at the end it must hold every change of the collection.
//! Deletes start once the copy has committed rows, so every document the writer inserted reaches
//! the output, by the copy or by the stream, and every acknowledged insert and delete must be in
//! it. This is process-kill evidence only; it does not model power loss.
//!
//! On a sharded cluster chunks move between the shards and transactions span both meanwhile. One
//! test there follows the change stream without a copy: the parent replaces every document until
//! the first generation has committed a change of each, and starts writing once that generation is
//! dead.
//!
//! Needs `docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait`; the Iceberg test
//! also needs `tests/docker/iceberg-compose.yml`, and the Kafka test the `redpanda` service of
//! `tests/docker/compose.yml`. A test skips when its fixture is unreachable, unless
//! `LAMINAR_REQUIRE_MONGODB_CDC=1`, `LAMINAR_REQUIRE_ICEBERG` or `LAMINAR_KAFKA_BROKERS` is set.

#![cfg(all(feature = "mongodb-cdc", feature = "delta-lake"))]

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Int64Type};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::{Client, Collection};

#[path = "common/delta_table.rs"]
mod delta_table;
#[cfg(feature = "kafka")]
#[path = "common/exactly_once_topics.rs"]
mod exactly_once_topics;
#[cfg(feature = "iceberg")]
#[path = "common/iceberg_table.rs"]
mod iceberg_table;
#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/mongodb.rs"]
mod mongodb_fixture;
#[path = "common/sharded_mongodb.rs"]
mod sharded_mongodb;

use delta_table::query_table;
use killed_pipeline::{kill_after_progress, location, run_until_killed, ChildPipeline};
use mongodb_fixture::{collection_with_images, mongo, unique, MONGO_RS3_URI, MONGO_URI};
use sharded_mongodb::{shard_by_hashed_id, MONGO_SHARDED_URI};

const CHILD_DIR: &str = "LAMINAR_MONGODB_EXACT_DIR";
/// The child pipeline's SQL statements, as a JSON array.
const CHILD_STATEMENTS: &str = "LAMINAR_MONGODB_EXACT_STATEMENTS";
#[cfg(feature = "iceberg")]
const CHILD_S3_SECRET: &str = "LAMINAR_MONGODB_EXACT_S3_SECRET";
/// Kills in all, the first inside the copy.
const KILLS: u64 = 4;
/// Documents in the collection before the first generation starts: a copy of several commits.
const SEED: i64 = 100_000;
/// Kills of the pipeline that reads the sharded collection without a copy, the first once the
/// stream is open: more than over a copy, because a generation commits changes sooner.
const SHARDED_KILLS: u64 = 10;
/// Documents in that collection before its first generation starts.
const SHARDED_SEED: i64 = 200;
/// The one mongos the writer uses, whose count of two-phase commits is then the writer's.
const WRITER_MONGOS_URI: &str = "mongodb://127.0.0.1:27401/?tls=false";
/// Between chunk moves.
const MOVE_INTERVAL: Duration = Duration::from_millis(500);
const WRITE_INTERVAL: Duration = Duration::from_millis(2);
const CATCH_UP: Duration = Duration::from_secs(180);
/// What the history stream forwards of each row.
const HISTORY_COLUMNS: &str = "operation, document_key, full_document";

/// The MongoDB deployment that a pipeline copies from, and what happens to it between the kills.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Deployment {
    SingleMember,
    /// Three members; the primary steps down once.
    ReplicaSet,
    /// Two shards; chunks move and transactions span both.
    ShardedCluster,
}

impl Deployment {
    fn uri(self) -> &'static str {
        match self {
            Self::SingleMember => MONGO_URI,
            Self::ReplicaSet => MONGO_RS3_URI,
            Self::ShardedCluster => MONGO_SHARDED_URI,
        }
    }

    fn writer_uri(self) -> &'static str {
        match self {
            Self::SingleMember | Self::ReplicaSet => self.uri(),
            Self::ShardedCluster => WRITER_MONGOS_URI,
        }
    }
}

/// How the source shapes changes, and so what the output table holds.
#[derive(Clone, Copy, Debug)]
enum OutputMode {
    /// Retractions and additions of whole documents: `(_id, v, __weight)`.
    Changelog,
    /// One row per copied document and per change: the operation and the document's images.
    History,
}

impl OutputMode {
    fn name(self) -> &'static str {
        match self {
            Self::Changelog => "changelog",
            Self::History => "history",
        }
    }

    fn statements(self, uri: &str, database: &str, snapshot_mode: &str, sink: &str) -> Vec<String> {
        let options = format!(
            "'connection.uri' = '{uri}', 'database' = '{database}', 'collection' = 'docs', \
             'full.document.mode' = 'required', 'snapshot.mode' = '{snapshot_mode}'"
        );
        let (source, columns) = match self {
            Self::Changelog => (
                format!(
                    "CREATE SOURCE docs (_id BIGINT NOT NULL, v BIGINT, __weight BIGINT NOT NULL, \
                     PRIMARY KEY (_id)) FROM \"mongodb-cdc\" ({options}, \
                     'output.mode' = 'changelog')"
                ),
                "_id, v",
            ),
            Self::History => (
                format!("CREATE SOURCE docs FROM \"mongodb-cdc\" ({options})"),
                HISTORY_COLUMNS,
            ),
        };
        vec![
            source,
            format!("CREATE STREAM changes AS SELECT {columns} FROM docs"),
            format!("CREATE SINK out FROM changes INTO {sink}"),
        ]
    }
}

/// The table or topic the child pipeline's sink commits to.
enum Output {
    DeltaChangelog(PathBuf),
    DeltaHistory(PathBuf),
    #[cfg(feature = "iceberg")]
    IcebergHistory(String),
    #[cfg(feature = "kafka")]
    KafkaHistory(HistoryTopic),
}

impl Output {
    /// The output mode of the source behind the sink.
    fn mode(&self) -> OutputMode {
        match self {
            Self::DeltaChangelog(_) => OutputMode::Changelog,
            _ => OutputMode::History,
        }
    }

    /// What `CREATE SINK` writes into.
    fn sink(&self) -> String {
        match self {
            Self::DeltaChangelog(path) | Self::DeltaHistory(path) => format!(
                "\"delta-lake\" ('table.path' = '{}', 'write.mode' = 'append', \
                 'auto.create' = 'true')",
                location(path)
            ),
            #[cfg(feature = "iceberg")]
            Self::IcebergHistory(table) => format!(
                "\"iceberg\" ({})",
                iceberg_table::sink_options(table, CHILD_S3_SECRET)
            ),
            #[cfg(feature = "kafka")]
            Self::KafkaHistory(topic) => format!(
                "KAFKA ('bootstrap.servers' = '{}', 'topic' = '{}', \
                 'key.column' = 'document_key', 'key.format' = 'text', 'commit.topic' = '{}') \
                 FORMAT JSON",
                topic.brokers, topic.name, topic.commits
            ),
        }
    }
}

/// A Kafka output topic and the topic its commits are marked in.
#[cfg(feature = "kafka")]
struct HistoryTopic {
    brokers: String,
    name: String,
    commits: String,
}

#[cfg(feature = "kafka")]
impl HistoryTopic {
    async fn create(brokers: String) -> Self {
        let (name, commits) = (unique("history"), unique("commits"));
        exactly_once_topics::create_topics(&brokers, &[&name], &commits).await;
        Self {
            brokers,
            name,
            commits,
        }
    }
}

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn exact_child_pipeline() {
    let (Some(dir), Ok(statements)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_STATEMENTS),
    ) else {
        return;
    };
    let statements: Vec<String> = serde_json::from_str(&statements).expect("statements");
    run_until_killed(
        &dir.join("storage"),
        &statements,
        laminar_db::DeliveryGuarantee::ExactlyOnce,
    )
    .await;
}

/// A new collection `docs` with pre- and post-images.
async fn new_collection(client: &Client, database: &str) -> Collection<Document> {
    let db = client.database(database);
    collection_with_images(&db, "docs").await;
    db.collection("docs")
}

/// Ids whose insert or delete the server acknowledged, with the version an acknowledged delete
/// removed.
type Acknowledged = BTreeMap<i64, Option<i64>>;

/// Insert the documents `0..count` at version 0.
async fn seed(docs: &Collection<Document>, count: i64) {
    for start in (0..count).step_by(10_000) {
        docs.insert_many(
            (start..count.min(start + 10_000)).map(|id| doc! { "_id": id, "v": 0_i64 }),
        )
        // In order, a mongos would send each run of ids on one shard by itself.
        .ordered(false)
        .await
        .expect("seed");
    }
}

/// Two `$inc`s of one document, an insert and an update of a new document, and a delete, if
/// `deleted` is given, in one transaction; returns the version of the document it deleted.
async fn transaction(
    client: &Client,
    docs: &Collection<Document>,
    updated: i64,
    inserted: i64,
    deleted: Option<i64>,
) -> mongodb::error::Result<Option<i64>> {
    let mut session = client.start_session().await?;
    session.start_transaction().await?;
    let increment = doc! { "$inc": { "v": 1_i64 } };
    for id in [updated, updated] {
        docs.update_one(doc! { "_id": id }, increment.clone())
            .session(&mut session)
            .await?;
    }
    docs.insert_one(doc! { "_id": inserted, "v": 0_i64 })
        .session(&mut session)
        .await?;
    docs.update_one(doc! { "_id": inserted }, increment)
        .session(&mut session)
        .await?;
    let removed = match deleted {
        Some(id) => {
            docs.find_one_and_delete(doc! { "_id": id })
                .session(&mut session)
                .await?
        }
        None => None,
    };
    session.commit_transaction().await?;
    Ok(removed.as_ref().map(version))
}

/// Cycle an insert of a new id from `seeded` up, an update of any id written so far, a delete of an
/// id the writer inserted, and a transaction, until `stop`; deletes wait for `deleting`, so no
/// document lives and dies before the copy's snapshot time. Returns the rounds written and the
/// acknowledged ids. A write may fail across a primary election or a chunk move, and the oracle
/// reads the collection for it; a new id is never tried twice, since a failed insert may still have
/// been applied.
async fn write(
    client: Client,
    docs: Collection<Document>,
    seeded: i64,
    deleting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> (u64, Acknowledged) {
    let mut next_id = seeded;
    let (mut round, mut failed) = (0_u64, 0_u64);
    let mut acknowledged = Acknowledged::new();
    while !stop.load(Ordering::Acquire) {
        tokio::time::sleep(WRITE_INTERVAL).await;
        let step = i64::try_from(round).expect("round");
        let any = step * 7919 % next_id;
        let inserted_before = seeded + step * 31 % (next_id - seeded + 1);
        let deleted = deleting.load(Ordering::Acquire).then_some(inserted_before);
        let written = match (round % 4, deleted) {
            (0, _) => {
                let id = next_id;
                next_id += 1;
                docs.insert_one(doc! { "_id": id, "v": 0_i64 })
                    .await
                    .map(|_| {
                        acknowledged.insert(id, None);
                    })
            }
            (1, _) => docs
                .update_one(doc! { "_id": any }, doc! { "$inc": { "v": 1_i64 } })
                .await
                .map(drop),
            (2, Some(id)) => docs
                .find_one_and_delete(doc! { "_id": id })
                .await
                .map(|removed| {
                    if let Some(document) = removed {
                        acknowledged.insert(id, Some(version(&document)));
                    }
                }),
            (2, None) => Ok(()),
            _ => {
                let id = next_id;
                next_id += 1;
                transaction(&client, &docs, any, id, deleted)
                    .await
                    .map(|removed| {
                        acknowledged.insert(id, None);
                        if let (Some(id), Some(version)) = (deleted, removed) {
                            acknowledged.insert(id, Some(version));
                        }
                    })
            }
        };
        if let Err(error) = written {
            failed += 1;
            eprintln!("write in round {round} failed: {error}");
        }
        round += 1;
    }
    assert!(
        failed * 10 <= round,
        "{failed} of {round} write rounds failed"
    );
    (round, acknowledged)
}

fn version(document: &Document) -> i64 {
    document.get_i64("v").expect("v")
}

/// The version `v` of every document in the collection.
async fn collection_versions(docs: &Collection<Document>) -> BTreeMap<i64, i64> {
    docs.find(doc! {})
        .await
        .expect("find")
        .try_collect::<Vec<_>>()
        .await
        .expect("read the collection")
        .into_iter()
        .map(|document| (document.get_i64("_id").expect("_id"), version(&document)))
        .collect()
}

fn strings(column: &ArrayRef) -> Vec<Option<String>> {
    let column = arrow::compute::cast(column, &DataType::Utf8).expect("text");
    let column = column.as_string::<i32>();
    (0..column.len())
        .map(|row| column.is_valid(row).then(|| column.value(row).to_string()))
        .collect()
}

/// An Int64 field of a canonical Extended JSON document.
fn extjson_i64(document: &str, field: &str) -> i64 {
    let document: serde_json::Value = serde_json::from_str(document).expect("Extended JSON");
    document[field]["$numberLong"]
        .as_str()
        .and_then(|number| number.parse().ok())
        .unwrap_or_else(|| panic!("no Int64 {field} in {document}"))
}

/// What the output committed: how often each document version was added and retracted
/// (changelog) or appeared (history), how often each id was deleted (history), and the ids whose
/// history begins with a row of the copy or with a replacement that opened the stream.
#[derive(Default)]
struct Committed {
    versions: BTreeMap<(i64, i64, i64), u32>,
    deletes: BTreeMap<i64, u32>,
    opened: BTreeSet<i64>,
}

impl Committed {
    async fn read(output: &Output) -> Self {
        let mut committed = Self::default();
        match output {
            Output::DeltaChangelog(path) => {
                for batch in query_table(path, "SELECT _id, v, __weight FROM t").await {
                    committed.add_changelog(&batch);
                }
            }
            Output::DeltaHistory(path) => {
                let query = format!("SELECT {HISTORY_COLUMNS} FROM t");
                for batch in query_table(path, &query).await {
                    committed.add_history(&batch);
                }
            }
            #[cfg(feature = "iceberg")]
            Output::IcebergHistory(table) => {
                for batch in iceberg_table::read_table(table).await {
                    committed.add_history(&batch);
                }
            }
            #[cfg(feature = "kafka")]
            Output::KafkaHistory(topic) => {
                let records =
                    exactly_once_topics::read_topic(&topic.brokers, &topic.name, "read_committed");
                for (_, value) in records {
                    let value = value.expect("an append sink writes no tombstone");
                    let row: serde_json::Value =
                        serde_json::from_str(&value).expect("history record");
                    let text = |column: &str| row[column].as_str();
                    committed.add_history_row(
                        text("operation").expect("operation"),
                        text("document_key").expect("document key"),
                        text("full_document"),
                    );
                }
            }
        }
        committed
    }

    fn add_changelog(&mut self, batch: &RecordBatch) {
        let column = |index| batch.column(index).as_primitive::<Int64Type>();
        let (ids, versions, weights) = (column(0), column(1), column(2));
        for row in 0..batch.num_rows() {
            let version = (ids.value(row), versions.value(row), weights.value(row));
            *self.versions.entry(version).or_default() += 1;
        }
    }

    fn add_history(&mut self, batch: &RecordBatch) {
        let text = |name| strings(batch.column_by_name(name).expect("history column"));
        let (operations, keys, images) = (
            text("operation"),
            text("document_key"),
            text("full_document"),
        );
        for row in 0..batch.num_rows() {
            self.add_history_row(
                operations[row].as_deref().expect("operation"),
                keys[row].as_deref().expect("document key"),
                images[row].as_deref(),
            );
        }
    }

    fn add_history_row(
        &mut self,
        operation: &str,
        document_key: &str,
        full_document: Option<&str>,
    ) {
        let id = extjson_i64(document_key, "_id");
        if operation == "delete" {
            *self.deletes.entry(id).or_default() += 1;
            return;
        }
        let image = full_document.expect("post-image");
        *self
            .versions
            .entry((id, extjson_i64(image, "v"), 1))
            .or_default() += 1;
        if matches!(operation, "snapshot" | "replace") {
            self.opened.insert(id);
        }
    }

    /// `kill_once_the_stream_is_open` replaces the documents in order of id, round after round, so
    /// from the change that opened the stream on, the output holds an unbroken run of those writes.
    fn holds_an_unbroken_run(&self, documents: i64) -> bool {
        let mut writes: Vec<i64> = self
            .versions
            .keys()
            .map(|(id, version, _)| version * documents + id)
            .collect();
        writes.sort_unstable();
        writes.windows(2).all(|pair| pair[1] == pair[0] + 1)
    }

    fn rows(&self) -> u64 {
        self.versions
            .values()
            .chain(self.deletes.values())
            .map(|count| u64::from(*count))
            .sum()
    }

    /// How many rows the writer's changes made: retractions, or history rows after the first of
    /// each document that was there before.
    fn streamed_rows(&self, mode: OutputMode) -> u64 {
        match mode {
            OutputMode::Changelog => self
                .versions
                .iter()
                .filter(|((_, _, weight), _)| *weight < 0)
                .map(|(_, count)| u64::from(*count))
                .sum(),
            OutputMode::History => {
                self.rows() - u64::try_from(self.opened.len()).expect("opened documents")
            }
        }
    }

    /// No version was added or retracted twice, and no id was deleted twice.
    fn assert_committed_once(&self) {
        let twice: Vec<_> = self
            .versions
            .iter()
            .filter(|(_, count)| **count > 1)
            .map(|(version, count)| format!("{version:?} x{count}"))
            .chain(
                self.deletes
                    .iter()
                    .filter(|(_, count)| **count > 1)
                    .map(|(id, count)| format!("delete {id} x{count}")),
            )
            .take(8)
            .collect();
        assert!(twice.is_empty(), "committed more than once: {twice:?}");
    }

    /// Whether the committed changes are exactly the collection's: every acknowledged id has a
    /// version, so the checks that follow also demand its delete; under a changelog, each
    /// version's weights net to 1 if the collection holds it and to 0 otherwise; under history,
    /// each document's versions run without a gap from its first row or its insert at 0 to its
    /// version in the collection, or to the one its acknowledged delete removed.
    fn matches(
        &self,
        mode: OutputMode,
        collection: &BTreeMap<i64, i64>,
        acknowledged: &Acknowledged,
    ) -> bool {
        let versioned = |id: &i64| {
            self.versions
                .range((*id, i64::MIN, i64::MIN)..=(*id, i64::MAX, i64::MAX))
                .next()
                .is_some()
        };
        if !acknowledged.keys().all(versioned) {
            return false;
        }
        match mode {
            OutputMode::Changelog => {
                let mut net = BTreeMap::<(i64, i64), i64>::new();
                for ((id, version, weight), count) in &self.versions {
                    *net.entry((*id, *version)).or_default() += weight * i64::from(*count);
                }
                net.retain(|_, weight| *weight != 0);
                net.iter().all(|((id, version), weight)| {
                    *weight == 1 && collection.get(id) == Some(version)
                }) && net.len() == collection.len()
            }
            OutputMode::History => {
                let mut documents = BTreeMap::<i64, Vec<i64>>::new();
                for (id, version, _) in self.versions.keys() {
                    documents.entry(*id).or_default().push(*version);
                }
                let gapless = documents.iter().all(|(id, versions)| {
                    let first = versions[0];
                    (first == 0 || self.opened.contains(id))
                        && versions
                            .iter()
                            .zip(first..)
                            .all(|(version, next)| *version == next)
                });
                let live: BTreeMap<_, _> = documents
                    .iter()
                    .filter(|(id, _)| !self.deletes.contains_key(id))
                    .filter_map(|(id, versions)| Some((*id, *versions.last()?)))
                    .collect();
                let complete_at_delete = acknowledged.iter().all(|(id, deleted_at)| {
                    deleted_at.is_none_or(|version| documents[id].last() == Some(&version))
                });
                gapless
                    && complete_at_delete
                    && self.deletes.keys().all(|id| documents.contains_key(id))
                    && &live == collection
            }
        }
    }
}

fn spawn_child(dir: &Path, statements: &[String]) -> ChildPipeline {
    let statements = serde_json::to_string(statements).expect("statements");
    ChildPipeline::spawn(
        "exact_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_STATEMENTS, OsStr::new(&statements)),
            #[cfg(feature = "iceberg")]
            (CHILD_S3_SECRET, OsStr::new(iceberg_table::S3_SECRET)),
        ],
    )
}

/// Kill the first generation as soon as it commits copied rows, while the copy still runs.
async fn kill_inside_the_copy(mut child: ChildPipeline, output: &Output) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Committed::read(output).await.rows() == 0 {
        child.assert_running();
        assert!(Instant::now() < deadline, "the copy committed nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    child.kill();
    let committed = Committed::read(output).await;
    committed.assert_committed_once();
    // Every document is copied before any change is emitted, and the copy holds at least the
    // seeded ones.
    assert!(
        committed.rows() < u64::try_from(SEED).expect("seed"),
        "the first kill came after the copy: {} rows committed",
        committed.rows()
    );
    eprintln!("kill inside the copy: {} rows committed", committed.rows());
}

/// Step the primary down once the writer and a generation are running.
async fn step_down_later(client: Client) {
    tokio::time::sleep(Duration::from_secs(3)).await;
    let admin = client.database("admin");
    let before = admin.run_command(doc! {"hello": 1}).await.expect("hello");
    // The driver retries elections for the writer and the change stream.
    let _ = admin
        .run_command(doc! {"replSetStepDown": 10, "secondaryCatchUpPeriodSecs": 5})
        .await;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let hello = admin.run_command(doc! {"hello": 1}).await.ok();
        let primary = hello
            .as_ref()
            .and_then(|hello| hello.get_str("primary").ok());
        if primary.is_some_and(|primary| Some(primary) != before.get_str("primary").ok()) {
            eprintln!("primary stepped down to {primary:?}");
            return;
        }
        assert!(Instant::now() < deadline, "no other primary was elected");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Seed a collection on `deployment`, write to it while killing the child pipeline `KILLS` times,
/// the first inside the copy, then require `output` to hold every change once.
async fn process_kills_commit_every_change_once(deployment: Deployment, output: Output) {
    let Some(client) = mongo(deployment.writer_uri()).await else {
        return;
    };
    let mode = output.mode();
    let database = unique(&format!("exact_{}", mode.name()));
    let docs = new_collection(&client, &database).await;
    let is_sharded = deployment == Deployment::ShardedCluster;
    if is_sharded {
        shard_by_hashed_id(&client, &database, "docs").await;
    }
    seed(&docs, SEED).await;
    let dir = tempfile::tempdir().expect("dir");
    let deleting = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let moving_chunks = if is_sharded {
        Some(MovingChunks::start(&client, &database, &stop).await)
    } else {
        None
    };
    let writer = tokio::spawn(write(
        client.clone(),
        docs.clone(),
        SEED,
        Arc::clone(&deleting),
        Arc::clone(&stop),
    ));
    let statements = mode.statements(deployment.uri(), &database, "initial", &output.sink());
    let spawn = || spawn_child(dir.path(), &statements);

    kill_inside_the_copy(spawn(), &output).await;
    deleting.store(true, Ordering::Release);
    let election = (deployment == Deployment::ReplicaSet)
        .then(|| tokio::spawn(step_down_later(client.clone())));
    // Each later generation finishes the copy, if it is not done, and commits changes of its own
    // before it is killed.
    let child = kill_later_generations(KILLS - 1, spawn, &output).await;
    if let Some(election) = election {
        election.await.expect("step-down");
    }
    stop.store(true, Ordering::Release);
    let (rounds, acknowledged) = writer.await.expect("writer");
    let rows = committed_every_change_once(child, &output, &docs, &acknowledged).await;
    if let Some(moving_chunks) = moving_chunks {
        moving_chunks.assert_moved(&client).await;
    }
    let _ = client.database(&database).drop().await;
    eprintln!(
        "exactly-once MongoDB {} run: {KILLS} kills, {rounds} write rounds, {rows} rows \
         committed once",
        mode.name()
    );
}

/// Kill `kills` generations after the first, each once it has committed changes of its own; returns
/// the one started after the last kill.
async fn kill_later_generations(
    kills: u64,
    spawn: impl Fn() -> ChildPipeline,
    output: &Output,
) -> ChildPipeline {
    kill_after_progress(
        kills,
        spawn,
        async || {
            let committed = Committed::read(output).await;
            committed.assert_committed_once();
            committed.streamed_rows(output.mode())
        },
        async || {},
    )
    .await
}

/// Wait until `output` holds every change of the collection, which nothing writes to any more,
/// once; returns its rows.
async fn committed_every_change_once(
    mut child: ChildPipeline,
    output: &Output,
    docs: &Collection<Document>,
    acknowledged: &Acknowledged,
) -> u64 {
    let collection = collection_versions(docs).await;
    let deadline = Instant::now() + CATCH_UP;
    loop {
        child.assert_running();
        let committed = Committed::read(output).await;
        committed.assert_committed_once();
        if committed.matches(output.mode(), &collection, acknowledged) {
            return committed.rows();
        }
        assert!(
            Instant::now() < deadline,
            "after the kills, {} committed rows do not match the {} documents",
            committed.rows(),
            collection.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Replace every document until the output holds a change of each, then kill the generation. The
/// stream begins at the latest change when it first opens, so what precedes that is not in it; from
/// the first commit on, nothing may be missing.
async fn kill_once_the_stream_is_open(
    mut child: ChildPipeline,
    docs: &Collection<Document>,
    output: &Output,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let seeded = usize::try_from(SHARDED_SEED).expect("seed");
    for version in 1_i64.. {
        for id in 0..SHARDED_SEED {
            docs.replace_one(doc! { "_id": id }, doc! { "_id": id, "v": version })
                .await
                .expect("replace");
        }
        let committed = Committed::read(output).await;
        if committed.opened.len() == seeded {
            assert!(
                committed.holds_an_unbroken_run(SHARDED_SEED),
                "a replacement is missing after the stream opened: {:?}",
                committed.versions
            );
            break;
        }
        child.assert_running();
        assert!(
            Instant::now() < deadline,
            "the stream committed no change of some document"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    child.kill();
}

/// Move a quarter of the sharded collection from shard to shard until `stop`; returns the moves.
async fn move_chunks(client: Client, namespace: String, stop: Arc<AtomicBool>) -> u32 {
    let admin = client.database("admin");
    let mut moves = 0;
    for shard in ["sh1", "sh2"].into_iter().cycle() {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let moved = admin
            .run_command(doc! {
                "moveRange": &namespace,
                "min": { "_id": 0_i64 },
                "max": { "_id": i64::MAX / 2 },
                "toShard": shard,
            })
            .await;
        match moved {
            Ok(_) => moves += 1,
            Err(error) => eprintln!("move to {shard} failed: {error}"),
        }
        tokio::time::sleep(MOVE_INTERVAL).await;
    }
    moves
}

/// Chunks of a sharded collection that move while transactions are written to it.
struct MovingChunks {
    mover: tokio::task::JoinHandle<u32>,
    commits_before: i64,
}

impl MovingChunks {
    /// Move chunks of `docs` in `database` until `stop`.
    async fn start(client: &Client, database: &str, stop: &Arc<AtomicBool>) -> Self {
        let commits_before = two_phase_commits(client).await;
        let namespace = format!("{database}.docs");
        let mover = tokio::spawn(move_chunks(client.clone(), namespace, Arc::clone(stop)));
        Self {
            mover,
            commits_before,
        }
    }

    /// Require that chunks moved and that transactions spanned both shards meanwhile.
    async fn assert_moved(self, client: &Client) {
        let moves = self.mover.await.expect("mover");
        let across_shards = two_phase_commits(client).await - self.commits_before;
        assert!(moves >= 3, "only {moves} chunk moves");
        assert!(
            across_shards >= 3,
            "only {across_shards} transactions spanned both shards"
        );
        eprintln!("{moves} chunk moves, {across_shards} transactions across shards");
    }
}

/// The transactions this client's mongos committed on more than one shard.
async fn two_phase_commits(client: &Client) -> i64 {
    client
        .database("admin")
        .run_command(doc! { "serverStatus": 1 })
        .await
        .expect("serverStatus")
        .get_document("transactions")
        .and_then(|transactions| transactions.get_document("commitTypes"))
        .and_then(|types| types.get_document("twoPhaseCommit"))
        .and_then(|commits| commits.get_i64("successful"))
        .expect("two-phase commits")
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_change_of_a_copied_collection_once() {
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::DeltaChangelog(dir.path().join("output"));
    process_kills_commit_every_change_once(Deployment::SingleMember, output).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_and_an_election_commit_every_history_change_once() {
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::DeltaHistory(dir.path().join("output"));
    process_kills_commit_every_change_once(Deployment::ReplicaSet, output).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_change_of_a_copied_sharded_collection_once() {
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::DeltaChangelog(dir.path().join("output"));
    process_kills_commit_every_change_once(Deployment::ShardedCluster, output).await;
}

#[cfg(feature = "iceberg")]
#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_history_change_to_iceberg_once() {
    if !iceberg_table::catalog_is_reachable() {
        return;
    }
    let output = Output::IcebergHistory(unique("history"));
    process_kills_commit_every_change_once(Deployment::SingleMember, output).await;
}

#[cfg(feature = "kafka")]
#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_history_change_to_kafka_once() {
    let Some(brokers) = exactly_once_topics::broker() else {
        return;
    };
    let output = Output::KafkaHistory(HistoryTopic::create(brokers).await);
    process_kills_commit_every_change_once(Deployment::SingleMember, output).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_change_of_a_sharded_collection_once() {
    let Some(client) = mongo(WRITER_MONGOS_URI).await else {
        return;
    };
    let dir = tempfile::tempdir().expect("dir");
    let output = Output::DeltaHistory(dir.path().join("output"));
    let database = unique("exact_sharded");
    let docs = new_collection(&client, &database).await;
    shard_by_hashed_id(&client, &database, "docs").await;
    seed(&docs, SHARDED_SEED).await;
    let statements =
        output
            .mode()
            .statements(MONGO_SHARDED_URI, &database, "never", &output.sink());
    let spawn = || spawn_child(dir.path(), &statements);
    kill_once_the_stream_is_open(spawn(), &docs, &output).await;

    let stop = Arc::new(AtomicBool::new(false));
    let moving_chunks = MovingChunks::start(&client, &database, &stop).await;
    let writer = tokio::spawn(write(
        client.clone(),
        docs.clone(),
        SHARDED_SEED,
        Arc::new(AtomicBool::new(true)),
        Arc::clone(&stop),
    ));
    let child = kill_later_generations(SHARDED_KILLS - 1, spawn, &output).await;
    stop.store(true, Ordering::Release);
    let (rounds, acknowledged) = writer.await.expect("writer");
    let rows = committed_every_change_once(child, &output, &docs, &acknowledged).await;
    moving_chunks.assert_moved(&client).await;
    let _ = client.database(&database).drop().await;
    eprintln!(
        "exactly-once sharded MongoDB run: {SHARDED_KILLS} kills, {rounds} write rounds, {rows} \
         rows committed once"
    );
}

#[test]
fn a_replacement_lost_after_the_stream_opens_breaks_the_run() {
    let unbroken = |rows: &[(i64, i64)]| {
        let committed = Committed {
            versions: rows.iter().map(|(id, v)| ((*id, *v, 1), 1)).collect(),
            ..Committed::default()
        };
        committed.holds_an_unbroken_run(3)
    };
    let mut rows = vec![(1, 4), (2, 4), (0, 5), (1, 5), (2, 5), (0, 6)];
    assert!(unbroken(&rows));
    rows.retain(|row| *row != (0, 5));
    assert!(!unbroken(&rows));
}

/// A document inserted and deleted after the copy whose every change is missing leaves the
/// collection as it is, so only the acknowledged writes reveal the loss.
#[test]
fn a_lost_inserted_and_deleted_document_does_not_match() {
    let acknowledged = Acknowledged::from([(7, Some(0))]);
    let collection = BTreeMap::new();
    for mode in [OutputMode::Changelog, OutputMode::History] {
        assert!(!Committed::default().matches(mode, &collection, &acknowledged));
    }
    let undeleted = Committed {
        versions: BTreeMap::from([((7, 0, 1), 1)]),
        ..Committed::default()
    };
    for mode in [OutputMode::Changelog, OutputMode::History] {
        assert!(!undeleted.matches(mode, &collection, &acknowledged));
    }

    let changelog = Committed {
        versions: BTreeMap::from([((7, 0, 1), 1), ((7, 0, -1), 1)]),
        ..Committed::default()
    };
    assert!(changelog.matches(OutputMode::Changelog, &collection, &acknowledged));
    let history = Committed {
        versions: BTreeMap::from([((7, 0, 1), 1)]),
        deletes: BTreeMap::from([(7, 1)]),
        ..Committed::default()
    };
    assert!(history.matches(OutputMode::History, &collection, &acknowledged));
    let updated_before_the_delete = Acknowledged::from([(7, Some(1))]);
    assert!(!history.matches(OutputMode::History, &collection, &updated_before_the_delete));
}
