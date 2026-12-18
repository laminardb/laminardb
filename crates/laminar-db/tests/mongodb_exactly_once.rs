//! Exactly-once delivery from a MongoDB change stream into a Delta Lake append sink across
//! process kills. The parent seeds a collection and keeps writing to it (inserts, `$inc` updates,
//! deletes and multi-document transactions) while a child process (this test binary, re-executed)
//! runs an exactly-once pipeline that copies the collection, follows its change stream and
//! forwards every change through a stream into an append table. The parent kills the child without
//! warning several times, the first time inside the copy. Every write makes a new version
//! `(_id, v)` of a document, and ids are never reused, so the table may hold each version at most
//! once, and at the end it must hold every change of the collection. Deletes start once the copy
//! has committed rows, so every document the writer inserted reaches the table, by the copy or by
//! the stream, and every acknowledged insert and delete must be in it. This is process-kill
//! evidence only; it does not model power loss.
//!
//! Needs `docker compose -f tests/docker/mongodb-cdc-compose.yml up -d --wait`. Tests skip when
//! MongoDB is unreachable unless `LAMINAR_REQUIRE_MONGODB_CDC=1`.

#![cfg(all(feature = "mongodb-cdc", feature = "delta-lake"))]
#![allow(clippy::disallowed_types)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Int64Type};
use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::{Client, Collection};

#[path = "common/killed_pipeline.rs"]
mod killed_pipeline;
#[path = "common/mongodb.rs"]
mod mongodb_fixture;

use killed_pipeline::{kill_after_progress, location, run_until_killed, ChildPipeline};
use mongodb_fixture::{collection_with_images, mongo, unique, MONGO_RS3_URI, MONGO_URI};

const CHILD_DIR: &str = "LAMINAR_MONGODB_EXACT_DIR";
const CHILD_URI: &str = "LAMINAR_MONGODB_EXACT_URI";
const CHILD_DATABASE: &str = "LAMINAR_MONGODB_EXACT_DATABASE";
const CHILD_OUTPUT_MODE: &str = "LAMINAR_MONGODB_EXACT_OUTPUT_MODE";
/// Kills in all, the first inside the copy.
const KILLS: u64 = 4;
/// Documents in the collection before the first generation starts: a copy of several commits.
const SEED: i64 = 100_000;
const WRITE_INTERVAL: Duration = Duration::from_millis(2);
const CATCH_UP: Duration = Duration::from_secs(180);
/// What the history stream forwards of each row.
const HISTORY_COLUMNS: &str = "operation, document_key, full_document";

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

    fn statements(self, uri: &str, database: &str, output: &Path) -> Vec<String> {
        let options = format!(
            "'connection.uri' = '{uri}', 'database' = '{database}', 'collection' = 'docs', \
             'full.document.mode' = 'required', 'snapshot.mode' = 'initial'"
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
            format!(
                "CREATE SINK out FROM changes INTO \"delta-lake\" ('table.path' = '{}', \
                 'write.mode' = 'append', 'auto.create' = 'true')",
                location(output)
            ),
        ]
    }
}

/// Child role: run the pipeline until the parent kills this process.
#[tokio::test(flavor = "multi_thread")]
async fn exact_child_pipeline() {
    let (Some(dir), Ok(uri), Ok(database), Ok(mode)) = (
        std::env::var_os(CHILD_DIR).map(PathBuf::from),
        std::env::var(CHILD_URI),
        std::env::var(CHILD_DATABASE),
        std::env::var(CHILD_OUTPUT_MODE),
    ) else {
        return;
    };
    let mode = match mode.as_str() {
        "changelog" => OutputMode::Changelog,
        "history" => OutputMode::History,
        other => panic!("unknown output mode {other}"),
    };
    run_until_killed(
        &dir.join("storage"),
        &mode.statements(&uri, &database, &dir.join("output")),
        laminar_db::DeliveryGuarantee::ExactlyOnce,
        None,
    )
    .await;
}

/// A new collection `docs` with pre- and post-images, seeded with `SEED` documents at version 0.
async fn seeded_collection(client: &Client, database: &str) -> Collection<Document> {
    let db = client.database(database);
    collection_with_images(&db, "docs").await;
    let docs = db.collection::<Document>("docs");
    for start in (0..SEED).step_by(10_000) {
        docs.insert_many(
            (start..SEED.min(start + 10_000)).map(|id| doc! { "_id": id, "v": 0_i64 }),
        )
        .await
        .expect("seed");
    }
    docs
}

/// Two `$inc`s of one document, an insert and an update of a new document, and a delete, if
/// `deleted` is given, in one transaction; returns whether the delete removed a document.
async fn transaction(
    client: &Client,
    docs: &Collection<Document>,
    updated: i64,
    inserted: i64,
    deleted: Option<i64>,
) -> mongodb::error::Result<bool> {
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
            docs.delete_one(doc! { "_id": id })
                .session(&mut session)
                .await?
                .deleted_count
                == 1
        }
        None => false,
    };
    session.commit_transaction().await?;
    Ok(removed)
}

/// The writes the server acknowledged: the ids the writer inserted, and those its deletes removed.
#[derive(Default)]
struct Acknowledged {
    inserted: BTreeSet<i64>,
    deleted: BTreeSet<i64>,
}

/// Cycle an insert of a new id, an update of any id written so far, a delete of an id the writer
/// inserted, and a transaction, until `stop`; deletes wait for `deleting`, so no document lives and
/// dies before the copy's snapshot time. Returns the rounds written and the acknowledged writes. A
/// write may fail across a primary election, and the oracle reads the collection for it; a new id
/// is never tried twice, since a failed insert may still have been applied.
async fn write(
    client: Client,
    docs: Collection<Document>,
    deleting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> (u64, Acknowledged) {
    let mut next_id = SEED;
    let (mut round, mut failed) = (0_u64, 0_u64);
    let mut acknowledged = Acknowledged::default();
    while !stop.load(Ordering::Acquire) {
        tokio::time::sleep(WRITE_INTERVAL).await;
        let step = i64::try_from(round).expect("round");
        let any = step * 7919 % next_id;
        let inserted_before = SEED + step * 31 % (next_id - SEED + 1);
        let deleted = deleting.load(Ordering::Acquire).then_some(inserted_before);
        let written = match (round % 4, deleted) {
            (0, _) => {
                let id = next_id;
                next_id += 1;
                docs.insert_one(doc! { "_id": id, "v": 0_i64 })
                    .await
                    .map(|_| {
                        acknowledged.inserted.insert(id);
                    })
            }
            (1, _) => docs
                .update_one(doc! { "_id": any }, doc! { "$inc": { "v": 1_i64 } })
                .await
                .map(drop),
            (2, Some(id)) => docs.delete_one(doc! { "_id": id }).await.map(|result| {
                if result.deleted_count == 1 {
                    acknowledged.deleted.insert(id);
                }
            }),
            (2, None) => Ok(()),
            _ => {
                let id = next_id;
                next_id += 1;
                transaction(&client, &docs, any, id, deleted)
                    .await
                    .map(|removed| {
                        acknowledged.inserted.insert(id);
                        if removed {
                            acknowledged.deleted.extend(deleted);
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

/// The version `v` of every document in the collection.
async fn collection_versions(docs: &Collection<Document>) -> BTreeMap<i64, i64> {
    docs.find(doc! {})
        .await
        .expect("find")
        .try_collect::<Vec<_>>()
        .await
        .expect("read the collection")
        .into_iter()
        .map(|document| {
            (
                document.get_i64("_id").expect("_id"),
                document.get_i64("v").expect("v"),
            )
        })
        .collect()
}

/// The result of `query` over the output table, registered as `t`; empty until the sink created
/// the table.
async fn query_output(output: &Path, query: &str) -> Vec<RecordBatch> {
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
        return Vec::new();
    }
    ctx.sql(query)
        .await
        .expect("plan the output scan")
        .collect()
        .await
        .expect("read the output table")
}

fn strings(batch: &RecordBatch, column: usize) -> Vec<Option<String>> {
    let column = arrow::compute::cast(batch.column(column), &DataType::Utf8).expect("text");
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

/// How many committed rows only the change stream can have emitted: retractions, or history rows
/// of changes.
async fn streamed_rows(mode: OutputMode, output: &Path) -> u64 {
    let streamed = match mode {
        OutputMode::Changelog => "__weight < 0",
        OutputMode::History => "operation <> 'snapshot'",
    };
    query_output(output, &format!("SELECT count(*) FROM t WHERE {streamed}"))
        .await
        .first()
        .map_or(0, |count| {
            u64::try_from(count.column(0).as_primitive::<Int64Type>().value(0)).expect("count")
        })
}

/// What the output table committed: how often each document version was added and retracted
/// (changelog) or appeared (history), how often each id was deleted (history), and the ids the
/// copy emitted (history).
#[derive(Default)]
struct Committed {
    versions: BTreeMap<(i64, i64, i64), u32>,
    deletes: BTreeMap<i64, u32>,
    copied: BTreeSet<i64>,
}

impl Committed {
    async fn read(mode: OutputMode, output: &Path) -> Self {
        let mut committed = Self::default();
        match mode {
            OutputMode::Changelog => {
                for batch in query_output(output, "SELECT _id, v, __weight FROM t").await {
                    let column = |index| batch.column(index).as_primitive::<Int64Type>();
                    let (ids, versions, weights) = (column(0), column(1), column(2));
                    for row in 0..batch.num_rows() {
                        let version = (ids.value(row), versions.value(row), weights.value(row));
                        *committed.versions.entry(version).or_default() += 1;
                    }
                }
            }
            OutputMode::History => {
                let query = format!("SELECT {HISTORY_COLUMNS} FROM t");
                for batch in query_output(output, &query).await {
                    let (operations, keys, images) =
                        (strings(&batch, 0), strings(&batch, 1), strings(&batch, 2));
                    for row in 0..batch.num_rows() {
                        let operation = operations[row].as_deref().expect("operation");
                        let id = extjson_i64(keys[row].as_deref().expect("document key"), "_id");
                        if operation == "delete" {
                            *committed.deletes.entry(id).or_default() += 1;
                            continue;
                        }
                        let image = images[row].as_deref().expect("post-image");
                        let version = (id, extjson_i64(image, "v"), 1);
                        *committed.versions.entry(version).or_default() += 1;
                        if operation == "snapshot" {
                            committed.copied.insert(id);
                        }
                    }
                }
            }
        }
        committed
    }

    fn rows(&self) -> u64 {
        self.versions
            .values()
            .chain(self.deletes.values())
            .map(|count| u64::from(*count))
            .sum()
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

    /// Whether the committed changes are exactly the collection's: every acknowledged insert has a
    /// version and every acknowledged delete a delete row (history) or a retraction (changelog);
    /// under a changelog, each version's weights net to 1 if the collection holds it and to 0
    /// otherwise; under history, each document's versions run without a gap from its copy or its
    /// insert at 0 to its version in the collection, or to its delete.
    fn matches(
        &self,
        mode: OutputMode,
        collection: &BTreeMap<i64, i64>,
        acknowledged: &Acknowledged,
    ) -> bool {
        let has_row = |id: &i64, weight: i64| {
            self.versions
                .keys()
                .any(|(row_id, _, row_weight)| row_id == id && *row_weight == weight)
        };
        let deleted = |id: &i64| match mode {
            OutputMode::Changelog => has_row(id, -1),
            OutputMode::History => self.deletes.contains_key(id),
        };
        if !acknowledged.inserted.iter().all(|id| has_row(id, 1))
            || !acknowledged.deleted.iter().all(deleted)
        {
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
                    (first == 0 || self.copied.contains(id))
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
                gapless
                    && self.deletes.keys().all(|id| documents.contains_key(id))
                    && &live == collection
            }
        }
    }
}

fn spawn_child(dir: &Path, uri: &str, database: &str, mode: OutputMode) -> ChildPipeline {
    ChildPipeline::spawn(
        "exact_child_pipeline",
        &[
            (CHILD_DIR, dir.as_os_str()),
            (CHILD_URI, OsStr::new(uri)),
            (CHILD_DATABASE, OsStr::new(database)),
            (CHILD_OUTPUT_MODE, OsStr::new(mode.name())),
        ],
    )
}

/// Kill the first generation as soon as it commits copied rows, while the copy still runs.
async fn kill_inside_the_copy(mut child: ChildPipeline, mode: OutputMode, output: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Committed::read(mode, output).await.rows() == 0 {
        child.assert_running();
        assert!(Instant::now() < deadline, "the copy committed nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    child.assert_running();
    drop(child);
    let committed = Committed::read(mode, output).await;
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

/// Seed a collection on `uri`, write to it while killing the child pipeline `KILLS` times, the
/// first inside the copy, then require the table to hold every change once.
async fn process_kills_commit_every_change_once(uri: &str, mode: OutputMode, step_down: bool) {
    if std::env::var_os(CHILD_DIR).is_some() {
        return;
    }
    let Some(client) = mongo(uri).await else {
        return;
    };
    let database = unique(&format!("exact_{}", mode.name()));
    let docs = seeded_collection(&client, &database).await;
    let dir = tempfile::tempdir().expect("dir");
    let output = dir.path().join("output");
    let (deleting, stop) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let writer = tokio::spawn(write(
        client.clone(),
        docs.clone(),
        Arc::clone(&deleting),
        Arc::clone(&stop),
    ));
    let spawn = || spawn_child(dir.path(), uri, &database, mode);

    kill_inside_the_copy(spawn(), mode, &output).await;
    deleting.store(true, Ordering::Release);
    let election = step_down.then(|| tokio::spawn(step_down_later(client.clone())));
    // Each later generation finishes the copy, if it is not done, and commits changes of its own
    // before it is killed.
    let mut child = kill_after_progress(
        KILLS - 1,
        spawn,
        async || streamed_rows(mode, &output).await,
        async || Committed::read(mode, &output).await.assert_committed_once(),
    )
    .await;
    if let Some(election) = election {
        election.await.expect("step-down");
    }
    stop.store(true, Ordering::Release);
    let (rounds, acknowledged) = writer.await.expect("writer");

    let collection = collection_versions(&docs).await;
    let deadline = Instant::now() + CATCH_UP;
    let committed = loop {
        child.assert_running();
        let committed = Committed::read(mode, &output).await;
        committed.assert_committed_once();
        if committed.matches(mode, &collection, &acknowledged) {
            break committed;
        }
        assert!(
            Instant::now() < deadline,
            "after {KILLS} kills, {} committed rows do not match the {} documents",
            committed.rows(),
            collection.len()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    drop(child);
    let _ = client.database(&database).drop().await;
    eprintln!(
        "exactly-once MongoDB {} run: {KILLS} kills, {rounds} write rounds, {} rows committed \
         once",
        mode.name(),
        committed.rows()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_commit_every_change_of_a_copied_collection_once() {
    process_kills_commit_every_change_once(MONGO_URI, OutputMode::Changelog, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn process_kills_and_an_election_commit_every_history_change_once() {
    process_kills_commit_every_change_once(MONGO_RS3_URI, OutputMode::History, true).await;
}

/// A document inserted and deleted after the copy whose every change is missing leaves the
/// collection as it is, so only the acknowledged writes reveal the loss.
#[test]
fn a_lost_inserted_and_deleted_document_does_not_match() {
    let acknowledged = Acknowledged {
        inserted: BTreeSet::from([7]),
        deleted: BTreeSet::from([7]),
    };
    let collection = BTreeMap::new();
    for mode in [OutputMode::Changelog, OutputMode::History] {
        assert!(!Committed::default().matches(mode, &collection, &acknowledged));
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
}
