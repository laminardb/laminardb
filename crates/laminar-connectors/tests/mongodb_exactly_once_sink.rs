//! Exactly-once MongoDB sink protocol against real servers: staged epochs reach the target only in
//! transactions that also advance the commit marker, one writer publishes at a time, and every
//! recovery path publishes a committed checkpoint once.
//!
//! Run with: `cargo test --test mongodb_exactly_once_sink --features mongodb-cdc`, and with
//! `-- --include-ignored` for the test on a sharded cluster.

#![cfg(feature = "mongodb-cdc")]
#![cfg(not(target_os = "windows"))]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use mongodb::bson::{doc, Bson, Document};
use mongodb::options::{IndexOptions, UpdateModifications};
use mongodb::{Client, Collection, IndexModel};
use testcontainers::runners::AsyncRunner;
use tokio::time::sleep;

use futures_util::TryStreamExt;
use laminar_connectors::config::{encode_arrow_schema_ipc, ConnectorConfig};
use laminar_connectors::connector::{
    CoordinatedCommitBatch, CoordinatedCommitContext, CoordinatedCommitCursor,
    CoordinatedCommitNamespace, CoordinatedCommitPayload, SinkConnector, SinkConsistency,
};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::mongodb::MongoDbSink;
use laminar_core::checkpoint::checkpoint_manifest::PipelineIdentity;
use laminar_core::checkpoint::CheckpointAttempt;

mod mongodb_fixture;

use mongodb_fixture::{
    admin_command, mongo_image, start_mongo, start_mongo_with, start_sharded_mongo, step_down_sh1,
};

const COMMITS: &str = "laminardb_commits";
const MIB: usize = 1024 * 1024;

/// Collection `out` of a database, and the sinks that write it.
struct Target {
    uri: String,
    client: Client,
    database: &'static str,
}

impl Target {
    async fn new(uri: &str, database: &'static str) -> Self {
        Self {
            uri: uri.into(),
            client: Client::with_uri_str(uri).await.unwrap(),
            database,
        }
    }

    fn collection(&self, name: &str) -> Collection<Document> {
        self.client.database(self.database).collection(name)
    }

    fn config(&self, input: &RecordBatch, options: &[(&str, &str)]) -> ConnectorConfig {
        let mut config = ConnectorConfig::new("mongodb-sink");
        for (key, value) in [
            ("connection.uri", self.uri.as_str()),
            ("database", self.database),
            ("collection", "out"),
            ("auto.create", "true"),
            ("delivery.guarantee", "exactly-once"),
            ("_arrow_schema", &encode_arrow_schema_ipc(&input.schema())),
        ]
        .iter()
        .chain(options)
        {
            config.set(*key, *value);
        }
        config
    }

    async fn open(
        &self,
        input: &RecordBatch,
        options: &[(&str, &str)],
    ) -> Result<MongoDbSink, ConnectorError> {
        let config = self.config(input, options);
        let mut sink = MongoDbSink::from_config(input.schema(), &config)?;
        sink.open(&config).await?;
        Ok(sink)
    }

    /// A sink whose client the server knows as `app`, so that a failpoint can meet only its
    /// commands.
    async fn sink(&self, app: &str, input: &RecordBatch, options: &[(&str, &str)]) -> MongoDbSink {
        let uri = format!("{}&appName={app}", self.uri);
        let mut options = options.to_vec();
        options.push(("connection.uri", &uri));
        self.open(input, &options).await.expect("open the sink")
    }

    async fn documents(&self) -> Vec<Document> {
        let out = self.collection("out");
        let found = out.find(doc! {}).sort(doc! { "_id": 1 }).await.unwrap();
        found.try_collect().await.unwrap()
    }

    async fn count(&self) -> u64 {
        let out = self.collection("out");
        out.count_documents(doc! {}).await.unwrap()
    }

    async fn marker(&self) -> Document {
        let commits = self.collection(COMMITS);
        commits.find_one(doc! {}).await.unwrap().expect("a marker")
    }

    /// Make the server treat `command` of the clients named `app` as `data` says.
    async fn fail(&self, app: &str, command: &str, mode: Document, mut data: Document) {
        data.insert("failCommands", vec![command]);
        data.insert("appName", app);
        let failpoint = doc! { "configureFailPoint": "failCommand", "mode": mode, "data": data };
        admin_command(&self.client, failpoint).await;
    }
}

/// Rows `(n, text)`.
fn rows(numbers: impl IntoIterator<Item = i64>, text: &str) -> RecordBatch {
    let numbers: Vec<i64> = numbers.into_iter().collect();
    let texts = vec![text; numbers.len()];
    RecordBatch::try_from_iter([
        ("n", Arc::new(Int64Array::from(numbers)) as ArrayRef),
        ("text", Arc::new(StringArray::from(texts)) as ArrayRef),
    ])
    .unwrap()
}

/// How often each `n` is in the target.
async fn occurrences(target: &Target) -> BTreeMap<i64, usize> {
    let mut found = BTreeMap::new();
    for document in target.documents().await {
        *found.entry(document.get_i64("n").unwrap()).or_default() += 1;
    }
    found
}

fn once(numbers: impl IntoIterator<Item = i64>) -> BTreeMap<i64, usize> {
    numbers.into_iter().map(|number| (number, 1)).collect()
}

/// A namespace in a deployment of its own.
fn namespace() -> CoordinatedCommitNamespace {
    let deployment = uuid::Uuid::new_v4().to_string();
    CoordinatedCommitNamespace::try_new(PipelineIdentity::empty(), deployment, "out").unwrap()
}

fn cursor(checkpoint_id: u64, fencing_token: u64) -> CoordinatedCommitCursor {
    CoordinatedCommitCursor {
        checkpoint_id,
        fencing_token,
    }
}

/// The commit of `checkpoint` after the one before it, staged by one node.
fn commit(
    namespace: &CoordinatedCommitNamespace,
    checkpoint: u64,
    payload: Option<Vec<u8>>,
) -> CoordinatedCommitBatch {
    commit_of_nodes(namespace, checkpoint, [payload])
}

/// The commit of `checkpoint` after the one before it, with what each node staged.
fn commit_of_nodes(
    namespace: &CoordinatedCommitNamespace,
    checkpoint: u64,
    payloads: impl IntoIterator<Item = Option<Vec<u8>>>,
) -> CoordinatedCommitBatch {
    let predecessor = checkpoint - 1;
    CoordinatedCommitBatch {
        namespace: namespace.clone(),
        expected_predecessor: cursor(predecessor, u64::from(predecessor > 0)),
        fencing_token: 1,
        target: CheckpointAttempt::canonical(checkpoint),
        entries: (1..)
            .zip(payloads)
            .map(|(participant_id, payload)| CoordinatedCommitPayload {
                attempt: CheckpointAttempt::canonical(checkpoint),
                participant_id,
                payload,
            })
            .collect(),
    }
}

/// Stage `batches` as the epoch of `checkpoint` and return its descriptor, if there is any row.
async fn staged(
    sink: &mut MongoDbSink,
    checkpoint: u64,
    batches: &[RecordBatch],
) -> Option<Vec<u8>> {
    sink.begin_epoch(checkpoint).await.unwrap();
    for batch in batches {
        sink.write_batch(batch).await.unwrap();
    }
    sink.pre_commit(checkpoint).await.unwrap()
}

/// Stage `batches` as the epoch of `checkpoint` and return its commit.
async fn staged_commit(
    sink: &mut MongoDbSink,
    namespace: &CoordinatedCommitNamespace,
    checkpoint: u64,
    batches: &[RecordBatch],
) -> CoordinatedCommitBatch {
    let descriptor = staged(sink, checkpoint, batches).await;
    commit(
        namespace,
        checkpoint,
        Some(descriptor.expect("a descriptor")),
    )
}

async fn publish_within(
    sink: &MongoDbSink,
    batch: &CoordinatedCommitBatch,
    limit: Duration,
) -> Result<(), ConnectorError> {
    let context = CoordinatedCommitContext::new(tokio::time::Instant::now() + limit);
    let committer = sink.as_coordinated_committer().expect("a committer");
    committer.commit_aggregated(batch.clone(), context).await
}

async fn publish(sink: &MongoDbSink, batch: &CoordinatedCommitBatch) -> Result<(), ConnectorError> {
    publish_within(sink, batch, Duration::from_secs(30)).await
}

async fn committed(
    sink: &MongoDbSink,
    namespace: &CoordinatedCommitNamespace,
) -> Option<CoordinatedCommitCursor> {
    let committer = sink.as_coordinated_committer().expect("a committer");
    committer.committed_cursor(namespace).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_staged_epoch_is_invisible_until_one_idempotent_commit() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_commit").await;
    let namespace = namespace();
    let input = rows(0..3, "a");
    let mut sink = target.sink("first", &input, &[]).await;
    let config = target.config(&input, &[]);
    assert_eq!(
        sink.contract(&config).unwrap().consistency,
        SinkConsistency::CheckpointCommittable
    );

    sink.begin_epoch(1).await.unwrap();
    sink.write_batch(&rows(100..2_100, "rolled back"))
        .await
        .unwrap();
    assert!(
        sink.begin_epoch(2).await.is_err(),
        "the epoch is still open"
    );
    sink.rollback_epoch(1).await.unwrap();

    let first = staged_commit(&mut sink, &namespace, 1, std::slice::from_ref(&input)).await;
    assert_eq!(
        target.count().await,
        0,
        "nothing is written before the commit"
    );
    assert_eq!(committed(&sink, &namespace).await, None);
    publish(&sink, &first).await.unwrap();
    publish(&sink, &first).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..3));
    assert_eq!(committed(&sink, &namespace).await, Some(cursor(1, 1)));

    // A checkpoint without output advances the marker too.
    let second = commit(&namespace, 2, None);
    publish(&sink, &second).await.unwrap();
    assert_eq!(committed(&sink, &namespace).await, Some(cursor(2, 1)));

    // Another process publishes the same checkpoints again, and then the next one.
    let mut successor = target.sink("second", &input, &[]).await;
    publish(&successor, &second).await.unwrap();
    let third = staged_commit(&mut successor, &namespace, 3, &[rows(3..5, "b")]).await;
    publish(&successor, &third).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..5));

    // An epoch that is still staged at close is dropped.
    successor.begin_epoch(4).await.unwrap();
    successor.write_batch(&rows(5..7, "c")).await.unwrap();
    successor.close().await.unwrap();
    assert_eq!(target.count().await, 5);
}

/// Two nodes stage rows and a third has none. The two take turns to publish what all of them staged,
/// as leadership moves to the other node and back.
#[tokio::test(flavor = "multi_thread")]
async fn every_leader_publishes_the_rows_of_all_nodes() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_nodes").await;
    let namespace = namespace();
    let input = rows(0..1, "a");
    let mut nodes = [
        target.sink("node_1", &input, &[]).await,
        target.sink("node_2", &input, &[]).await,
    ];
    for checkpoint in 1..=4 {
        let first = i64::try_from(checkpoint - 1).unwrap() * 20;
        let mut payloads = Vec::new();
        for (node, start) in nodes.iter_mut().zip([first, first + 10]) {
            payloads.push(staged(node, checkpoint, &[rows(start..start + 10, "a")]).await);
        }
        payloads.push(None);
        let batch = commit_of_nodes(&namespace, checkpoint, payloads);
        let leader = &nodes[usize::try_from(checkpoint % 2).unwrap()];
        publish(leader, &batch).await.unwrap();
        assert_eq!(occurrences(&target).await, once(0..first + 20));
        assert_eq!(
            committed(leader, &namespace).await,
            Some(cursor(checkpoint, 1))
        );
    }
}

/// A sink whose commit of `input` hangs for `millis` with its transaction open, and that commit.
async fn stalled_writer(
    target: &Target,
    namespace: &CoordinatedCommitNamespace,
    input: &RecordBatch,
    millis: i64,
) -> (MongoDbSink, CoordinatedCommitBatch) {
    let mut sink = target.sink("stalled", input, &[]).await;
    let batch = staged_commit(&mut sink, namespace, 1, std::slice::from_ref(input)).await;
    let block = doc! { "blockConnection": true, "blockTimeMS": millis };
    target
        .fail("stalled", "commitTransaction", doc! { "times": 1 }, block)
        .await;
    let stalled = publish_within(&sink, &batch, Duration::from_secs(1)).await;
    let stalled = stalled.expect_err("the commit hangs").to_string();
    assert!(stalled.contains("deadline"), "{stalled}");
    (sink, batch)
}

/// The predecessor hangs in its commit, with its transaction open, and the successor publishes.
#[tokio::test(flavor = "multi_thread")]
async fn a_successor_ends_the_open_transaction_of_the_writer_it_replaces() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_fence").await;
    let namespace = namespace();
    let input = rows(0..2_000, "a");
    let (predecessor, batch) = stalled_writer(&target, &namespace, &input, 8_000).await;

    let started = Instant::now();
    let successor = target.sink("successor", &input, &[]).await;
    publish(&successor, &batch).await.unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(5), "took {took:?}");
    assert_eq!(occurrences(&target).await, once(0..2_000));

    // The predecessor's commit reaches the server now and must not add its rows.
    sleep(Duration::from_secs(8)).await;
    assert_eq!(occurrences(&target).await, once(0..2_000));
    publish(&predecessor, &batch).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..2_000));
}

/// A user who may not end sessions waits until the server gives the transaction up.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_right_to_end_a_session_a_successor_waits_for_its_transaction() {
    let (_container, uri) =
        start_mongo_with(&["--setParameter", "transactionLifetimeLimitSeconds=4"]).await;
    let target = Target::new(&uri, "eo_wait").await;
    let namespace = namespace();
    let input = rows(0..10, "a");
    let (_predecessor, batch) = stalled_writer(&target, &namespace, &input, 20_000).await;

    let successor = target.sink("successor", &input, &[]).await;
    let unauthorized = doc! { "errorCode": 13 };
    target
        .fail(
            "successor",
            "killSessions",
            doc! { "times": 1 },
            unauthorized,
        )
        .await;
    publish(&successor, &batch).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..10));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_whose_outcome_is_unknown_is_resolved() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_unknown").await;
    let namespace = namespace();
    let input = rows(0..10, "a");
    let mut sink = target.sink("app", &input, &[]).await;
    let write_concern = doc! { "code": 64, "errmsg": "timeout", "codeName": "WriteConcernTimeout" };
    let outcomes = [
        // The commit is not applied; the driver and then the sink send it again.
        doc! { "closeConnection": true },
        // The commit is applied but reported as uncertain.
        doc! { "writeConcernError": write_concern },
        // The server has given the transaction up.
        doc! { "errorCode": 251, "errorLabels": ["TransientTransactionError"] },
    ];
    for (checkpoint, outcome) in (1..).zip(outcomes) {
        let first = i64::try_from(checkpoint * 10).unwrap();
        let epoch = [rows(first..first + 10, "a")];
        let batch = staged_commit(&mut sink, &namespace, checkpoint, &epoch).await;
        target
            .fail("app", "commitTransaction", doc! { "times": 3 }, outcome)
            .await;
        publish(&sink, &batch).await.unwrap();
    }
    assert_eq!(occurrences(&target).await, once(10..40));
    assert_eq!(committed(&sink, &namespace).await, Some(cursor(3, 1)));
}

/// The check of the target before a checkpoint commits meets the old primary of an election.
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_is_prepared_across_an_election() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_prepare").await;
    let mut sink = target.sink("app", &rows(0..10, "a"), &[]).await;
    let not_primary = doc! { "errorCode": 10107 };
    target
        .fail("app", "listCollections", doc! { "times": 1 }, not_primary)
        .await;
    let batch = staged_commit(&mut sink, &namespace(), 1, &[rows(0..10, "a")]).await;
    publish(&sink, &batch).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..10));
}

/// 24 MiB of rows, more than one transaction takes, as eight batches.
fn large_epoch() -> Vec<RecordBatch> {
    let text = "x".repeat(MIB / 2);
    (0..8)
        .map(|part| rows(part * 6..(part + 1) * 6, &text))
        .collect()
}

/// The leader stops between the two transactions of one checkpoint, whose boundary is inside the
/// second node's rows, and that node adds the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_split_checkpoint_continues_where_a_dead_writer_stopped() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_split").await;
    let namespace = namespace();
    let epoch = large_epoch();
    let mut first = target.sink("first", &epoch[0], &[]).await;
    let mut successor = target.sink("second", &epoch[0], &[]).await;
    let (first_half, second_half) = epoch.split_at(4);
    let payloads = [
        staged(&mut first, 1, first_half).await,
        staged(&mut successor, 1, second_half).await,
    ];
    let batch = commit_of_nodes(&namespace, 1, payloads);
    let block = doc! { "blockConnection": true, "blockTimeMS": 5_000 };
    target
        .fail("first", "commitTransaction", doc! { "skip": 1 }, block)
        .await;
    publish_within(&first, &batch, Duration::from_secs(4))
        .await
        .expect_err("the second commit hangs");
    let part = target.count().await;
    assert!((25..48).contains(&part), "{part} rows are published");
    let marker = target.marker().await;
    let progress = marker.get_document("publishing").unwrap();
    assert_eq!(
        progress.get_i64("writes").unwrap(),
        i64::try_from(part).unwrap()
    );
    assert_eq!(committed(&first, &namespace).await, None);

    let other = commit(&namespace, 1, None);
    let refused = publish(&successor, &other).await.unwrap_err().to_string();
    assert!(
        refused.contains("holds a part of checkpoint 1"),
        "{refused}"
    );
    publish(&successor, &batch).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..48));
    assert!(!target.marker().await.contains_key("publishing"));
}

/// The cache of this server holds about 8 MiB of small documents of one transaction.
#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_is_split_until_it_fits_the_servers_cache() {
    let (_container, uri) = start_mongo_with(&["--wiredTigerCacheSizeGB", "0.25"]).await;
    let target = Target::new(&uri, "eo_cache").await;
    let namespace = namespace();
    let text = "x".repeat(130);
    let count = 100_000;
    let input = rows(0..1, &text);
    let mut sink = target.sink("app", &input, &[]).await;
    for checkpoint in 1..=2 {
        let first = i64::try_from(checkpoint - 1).unwrap() * count;
        let epoch: Vec<RecordBatch> = (0..10)
            .map(|part| first + part * count / 10)
            .map(|start| rows(start..start + count / 10, &text))
            .collect();
        let batch = staged_commit(&mut sink, &namespace, checkpoint, &epoch).await;
        publish(&sink, &batch).await.unwrap();
    }
    assert_eq!(target.count().await, u64::try_from(2 * count).unwrap());
    assert_eq!(committed(&sink, &namespace).await, Some(cursor(2, 1)));
    let transactions = target
        .client
        .database("admin")
        .run_command(doc! { "serverStatus": 1 })
        .await
        .unwrap();
    let aborted = transactions
        .get_document("transactions")
        .and_then(|transactions| transactions.get_i64("totalAborted"))
        .unwrap();
    assert!(aborted > 0, "the cache took every transaction");
}

/// Rows of a materialized view keyed by `n`: `(n, text, weight)`.
fn changes(changes: &[(i64, &str, i64)]) -> RecordBatch {
    let column = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let texts: Vec<&str> = changes.iter().map(|change| change.1).collect();
    RecordBatch::try_from_iter([
        ("n", column(changes.iter().map(|change| change.0).collect())),
        ("text", Arc::new(StringArray::from(texts)) as ArrayRef),
        (
            "__weight",
            column(changes.iter().map(|change| change.2).collect()),
        ),
    ])
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_checkpoint_writes_each_key_once() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_upsert").await;
    let namespace = namespace();
    let input = changes(&[(1, "a", 1), (2, "a", 1), (3, "a", 1)]);
    let options = [("write.mode", "upsert"), ("write.mode.key_fields", "n")];

    let refused = target.open(&input, &options).await.err().expect("no index");
    assert!(refused.to_string().contains("need an index"), "{refused}");
    let out = target.collection("out");
    let index = IndexModel::builder()
        .keys(doc! { "n": 1, "text": 1 })
        .build();
    out.create_index(index).await.unwrap();
    let mut sink = target.sink("app", &input, &options).await;
    let first = staged_commit(&mut sink, &namespace, 1, std::slice::from_ref(&input)).await;
    publish(&sink, &first).await.unwrap();
    let before: Vec<Bson> = target.documents().await.iter().map(id_of).collect();

    // Many flushes of one epoch change key 1, delete key 2 and bring it back, and delete key 3.
    let mut epoch = vec![changes(&[(2, "a", -1), (3, "a", -1)])];
    let mut current = "a".to_string();
    for version in 0..2_000 {
        let next = format!("v{version}");
        epoch.push(changes(&[(1, &current, -1), (1, &next, 1)]));
        current = next;
    }
    epoch.push(changes(&[(2, "back", 1)]));
    let mut changed = out.watch().await.unwrap();
    let second = staged_commit(&mut sink, &namespace, 2, &epoch).await;

    // Another client holds one of the documents for a while.
    let mut other = target.client.start_session().await.unwrap();
    other.start_transaction().await.unwrap();
    let touch: UpdateModifications = doc! { "$set": { "text": "held" } }.into();
    out.update_one(doc! { "n": 1 }, touch)
        .session(&mut other)
        .await
        .unwrap();
    let release = async {
        sleep(Duration::from_secs(1)).await;
        other.abort_transaction().await.unwrap();
    };
    let (published, ()) = tokio::join!(publish(&sink, &second), release);
    published.unwrap();
    out.insert_one(doc! { "_id": "last", "n": 9, "text": "last" })
        .await
        .unwrap();
    let mut seen = 0;
    while !matches!(
        changed.try_next().await.unwrap().unwrap().document_key,
        Some(key) if key.get_str("_id") == Ok("last")
    ) {
        seen += 1;
    }
    assert_eq!(seen, 3, "changes of three keys");
    out.delete_one(doc! { "_id": "last" }).await.unwrap();
    let after = target.documents().await;
    let texts: Vec<_> = after
        .iter()
        .map(|document| {
            (
                document.get_i64("n").unwrap(),
                document.get_str("text").unwrap(),
            )
        })
        .collect();
    assert_eq!(texts, [(1, "v1999"), (2, "back")]);
    assert_eq!(after.iter().map(id_of).collect::<Vec<_>>(), before[..2]);
}

fn id_of(document: &Document) -> Bson {
    document.get("_id").unwrap().clone()
}

/// A history record of collection `eo_replay.source`.
fn history(operation: &str, document: Option<Document>, update: Option<Document>) -> RecordBatch {
    let json = |document: Option<Document>| {
        let text = document.map(|document| Bson::Document(document).into_canonical_extjson());
        Arc::new(StringArray::from(vec![text.map(|json| json.to_string())])) as ArrayRef
    };
    let text = |value: &str| Arc::new(StringArray::from(vec![value])) as ArrayRef;
    RecordBatch::try_from_iter_with_nullable([
        ("operation", text(operation), false),
        ("database", text("eo_replay"), false),
        ("collection", text("source"), true),
        ("document_key", json(Some(doc! { "_id": 1 })), true),
        ("full_document", json(document), true),
        ("update_description", json(update), true),
    ])
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_replay_is_published_in_order() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_replay").await;
    let namespace = namespace();
    let set = |fields: Document| {
        let empty: Vec<Bson> = Vec::new();
        doc! { "updatedFields": fields, "removedFields": &empty, "truncatedArrays": &empty }
    };
    let epoch = [
        history("insert", Some(doc! { "_id": 1, "v": 0, "tags": [1] }), None),
        history("update", None, Some(set(doc! { "v": 1 }))),
        history("delete", None, None),
        history("insert", Some(doc! { "_id": 1, "v": 5 }), None),
        history("update", None, Some(set(doc! { "v": 6 }))),
    ];
    let options = [
        ("write.mode", "cdc_replay"),
        ("replay.source.namespace", "eo_replay.source"),
    ];
    let mut sink = target.sink("app", &epoch[0], &options).await;
    let batch = staged_commit(&mut sink, &namespace, 1, &epoch).await;
    publish(&sink, &batch).await.unwrap();
    assert_eq!(target.documents().await, [doc! { "_id": 1, "v": 6 }]);
}

/// A row that MongoDB refuses after the checkpoint has committed stays publishable.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_row_is_named_and_published_once_the_collection_takes_it() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_refused").await;
    let namespace = namespace();
    // More writes than one command takes, with the refused one behind them.
    let input = rows(0..10_003, "a");
    let mut sink = target.sink("app", &input, &[]).await;
    let batch = staged_commit(&mut sink, &namespace, 1, std::slice::from_ref(&input)).await;
    let database = target.client.database(target.database);
    let validate = |validator: Document| {
        let change = doc! { "collMod": "out", "validator": validator };
        database.run_command(change)
    };
    validate(doc! { "n": { "$lt": 10_002 } }).await.unwrap();
    let refused = publish(&sink, &batch).await.unwrap_err().to_string();
    let id = |field: &str| {
        let (_, rest) = refused.split_once(field).expect("a named document");
        rest.split_once(')').expect("an ObjectId").0.to_owned()
    };
    assert_eq!(
        id("insert of { \"_id\": "),
        id("\"failingDocumentId\": "),
        "{refused}"
    );
    assert!(refused.contains("code 121"), "{refused}");
    assert!(refused.contains("committed checkpoint 1"), "{refused}");
    assert_eq!(target.count().await, 0, "its transaction is not applied");

    // A later checkpoint is refused before it commits.
    sink.begin_epoch(2).await.unwrap();
    sink.write_batch(&input).await.unwrap();
    let changed = sink.pre_commit(2).await.unwrap_err().to_string();
    assert!(changed.contains("validator"), "{changed}");

    validate(doc! {}).await.unwrap();
    publish(&sink, &batch).await.unwrap();
    assert_eq!(occurrences(&target).await, once(0..10_003));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_target_stops_publication() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_replaced").await;
    let database = target.client.database(target.database);
    let recreate = async || {
        target.collection("out").drop().await.unwrap();
        database.create_collection("out").await.unwrap();
    };
    let input = rows(0..3, "a");

    // Before the first publication, when there is no marker yet.
    let mut sink = target.sink("new", &input, &[]).await;
    let first = staged_commit(&mut sink, &namespace(), 1, std::slice::from_ref(&input)).await;
    recreate().await;
    let refused = publish(&sink, &first).await.unwrap_err().to_string();
    assert!(refused.contains("recreated"), "{refused}");
    assert_eq!(target.count().await, 0);

    let namespace = namespace();
    let mut sink = target.sink("app", &input, &[]).await;
    let successor = target.sink("successor", &input, &[]).await;
    let first = staged_commit(&mut sink, &namespace, 1, std::slice::from_ref(&input)).await;
    publish(&sink, &first).await.unwrap();
    let second = staged_commit(&mut sink, &namespace, 2, &[rows(3..5, "b")]).await;
    recreate().await;
    let refused = publish(&sink, &second).await.unwrap_err().to_string();
    assert!(refused.contains("recreated"), "{refused}");
    assert_eq!(target.count().await, 0);
    let identity = sink.pre_commit(3).await.unwrap_err().to_string();
    assert!(identity.contains("identity"), "{identity}");

    // Between the two transactions of one checkpoint.
    let namespace = self::namespace();
    let epoch = large_epoch();
    let mut first = target.sink("first", &epoch[0], &[]).await;
    let split = staged_commit(&mut first, &namespace, 1, &epoch).await;
    let failure = doc! { "errorCode": 1 };
    target
        .fail("first", "bulkWrite", doc! { "skip": 1 }, failure)
        .await;
    publish(&first, &split)
        .await
        .expect_err("the second transaction fails");
    assert!(target.count().await > 0, "the first transaction is applied");
    recreate().await;
    let refused = publish(&successor, &split).await.unwrap_err().to_string();
    assert!(refused.contains("recreated"), "{refused}");
    assert_eq!(target.count().await, 0);

    // A marker lost with its history.
    let commits = target.collection(COMMITS);
    commits.delete_many(doc! {}).await.unwrap();
    let third = commit(&self::namespace(), 3, None);
    let refused = publish(&successor, &third).await.unwrap_err().to_string();
    assert!(refused.contains("cursor is absent"), "{refused}");
}

/// A committer whose authority a newer one has replaced leaves the newer one's session alone.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_authority_does_not_take_the_marker() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_authority").await;
    let namespace = namespace();
    let input = rows(0..3, "a");
    let mut newer = target.sink("newer", &input, &[]).await;
    let mut first = staged_commit(&mut newer, &namespace, 1, std::slice::from_ref(&input)).await;
    first.fencing_token = 8;
    publish(&newer, &first).await.unwrap();
    let marker = target.marker().await;

    let mut older = target.sink("older", &input, &[]).await;
    let mut second = staged_commit(&mut older, &namespace, 2, std::slice::from_ref(&input)).await;
    second.expected_predecessor = cursor(1, 8);
    second.fencing_token = 7;
    let refused = publish(&older, &second).await.unwrap_err().to_string();
    assert!(refused.contains("a successor owns the sink"), "{refused}");
    assert_eq!(target.marker().await, marker);
    assert_eq!(target.count().await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_target_without_transactions_is_refused_by_the_check_and_at_open() {
    let (_container, uri) = start_mongo().await;
    let target = Target::new(&uri, "eo_open").await;
    let database = target.client.database(target.database);
    let input = rows(0..3, "a");
    let check_input = async |input: &RecordBatch, options: &[(&str, &str)]| {
        let config = target.config(input, options);
        let mut sink = MongoDbSink::from_config(input.schema(), &config)?;
        sink.check_destination(&config).await
    };
    let check = async |options: &[(&str, &str)]| check_input(&input, options).await;
    let refusal = async |options: &[(&str, &str)]| {
        let refused = check(options).await.err();
        let refused = refused.expect("the check passed").to_string();
        let at_open = target.open(&input, options).await.err();
        assert_eq!(at_open.expect("the sink opened").to_string(), refused);
        refused
    };
    check(&[]).await.expect("the sink creates its collections");
    let upsert = [("write.mode", "upsert"), ("write.mode.key_fields", "n")];
    let unindexed = check(&upsert).await.unwrap_err().to_string();
    assert!(
        unindexed.contains("starts with the key fields"),
        "{unindexed}"
    );
    let by_id = RecordBatch::try_from_iter([("_id", Arc::clone(input.column(0)))]).unwrap();
    let id_key = [("write.mode", "upsert"), ("write.mode.key_fields", "_id")];
    check_input(&by_id, &id_key)
        .await
        .expect("a new collection has an index on _id");
    let created = database.list_collection_names().await.unwrap();
    assert!(created.is_empty(), "the check created {created:?}");

    for (name, options) in [
        (
            "capped",
            doc! { "create": "capped", "capped": true, "size": 4096 },
        ),
        (
            "a_view",
            doc! { "create": "a_view", "viewOn": "out", "pipeline": [] },
        ),
    ] {
        database.run_command(options).await.unwrap();
        let commits = refusal(&[("commit.collection", name)]).await;
        assert!(commits.contains("ordinary collection"), "{commits}");
    }
    let capped = refusal(&[("collection", "capped")]).await;
    assert!(capped.contains("not capped"), "{capped}");
    let time_series = refusal(&[("timeseries.time_field", "n")]).await;
    assert!(time_series.contains("time series"), "{time_series}");

    // Upserts keep each key's last write, which other unique indexes cannot follow.
    let unique = |keys: Document| {
        let options = IndexOptions::builder().unique(true).build();
        IndexModel::builder().keys(keys).options(options).build()
    };
    let out = target.collection("out");
    out.create_index(unique(doc! { "n": 1 })).await.unwrap();
    out.create_index(unique(doc! { "text": 1, "n": 1 }))
        .await
        .unwrap();
    check(&upsert).await.expect("both hold the key");
    target
        .open(&input, &upsert)
        .await
        .expect("both hold the key");
    out.create_index(unique(doc! { "text": 1 })).await.unwrap();
    let other = refusal(&upsert).await;
    assert!(other.contains("unique index { \"text\": 1 }"), "{other}");
    target
        .open(&input, &[])
        .await
        .expect("inserts keep every row");

    let standalone = mongo_image().start().await.unwrap();
    let port = standalone.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}/?directConnection=true&tls=false");
    let refused = refusal(&[("connection.uri", &uri)]).await;
    assert!(refused.contains("standalone"), "{refused}");
}

/// Rows land on two shards, one of which elects another primary while checkpoints are published.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts a sharded MongoDB cluster of seven servers"]
async fn checkpoints_are_published_once_across_shards_and_an_election() {
    let (container, [uri, other_uri]) = start_sharded_mongo("8.0").await;
    let target = Target::new(&uri, "eo_sharded").await;
    for command in [
        doc! { "enableSharding": "eo_sharded", "primaryShard": "sh1" },
        doc! { "shardCollection": "eo_sharded.out", "key": { "n": "hashed" } },
    ] {
        admin_command(&target.client, command).await;
    }
    let namespace = namespace();
    let text = "x".repeat(130);
    let input = rows(0..1, &text);
    let mut sink = target.sink("first", &input, &[]).await;
    let mut successor = target
        .sink("second", &input, &[("connection.uri", &other_uri)])
        .await;
    let has_elected = AtomicBool::new(false);
    let publishing = async {
        let mut published = 0;
        while published < 30 || !has_elected.load(Ordering::Acquire) {
            let checkpoint = published + 1;
            let sink = if checkpoint % 3 == 0 {
                &mut successor
            } else {
                &mut sink
            };
            let first = i64::try_from(published).unwrap() * 2_000;
            let epoch = [rows(first..first + 2_000, &text)];
            let batch = staged_commit(sink, &namespace, checkpoint, &epoch).await;
            publish(sink, &batch).await.unwrap();
            published = checkpoint;
        }
        published
    };
    let election = async {
        step_down_sh1(&container).await;
        has_elected.store(true, Ordering::Release);
    };
    let (published, ()) = tokio::join!(publishing, election);
    let numbers = 0..i64::try_from(published).unwrap() * 2_000;
    assert_eq!(occurrences(&target).await, once(numbers));
    assert_eq!(
        committed(&sink, &namespace).await,
        Some(cursor(published, 1))
    );
}
