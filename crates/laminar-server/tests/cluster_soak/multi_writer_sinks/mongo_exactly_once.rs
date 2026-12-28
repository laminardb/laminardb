//! MongoDB exactly-once: every node stages its rows in the checkpoint, and the leader publishes the
//! rows of every node in transactions that also advance a marker document. The oracle counts the
//! documents per id, as for the at-least-once leg.
//!
//! A second sink upserts how many ids each bucket holds and their sum, which the node that owns the
//! bucket stages. Both only grow, so its change stream would show an older value written over a
//! newer one, and at the end they must equal the produced ids.
//!
//! The last paused-leader round freezes the leader while its transaction is open, so its successor
//! has to end that transaction before it can publish the same checkpoint.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::TryStreamExt as _;
use mongodb::bson::{doc, Document};

use super::mongo::{snapshot_loop, unsigned, MongoDb, DATABASE};
use super::{block_on, Destination, Oracle, PauseGate};
use crate::kill_rejoin::EVENTS_INGESTED;
use crate::mongodb_source::SOURCE_URI;
use crate::{wait_until, JoinDelivery};

const BUCKETS: u64 = 16;
/// How long the server holds the write that the leader is frozen in.
const STALL_MS: i64 = 5_000;
/// The server's limit for the frozen transaction. It is longer than a recovery may take, so only
/// the leader's successor can end the transaction in time.
const FROZEN_LIMIT_SECONDS: i64 = 600;
const DEFAULT_LIMIT_SECONDS: i64 = 60;
/// How long the totals may trail the rows, which another sink publishes.
const TOTALS_DEADLINE: Duration = Duration::from_secs(60);

pub(super) struct MongoDbExactlyOnce {
    mongo: MongoDb,
}

impl MongoDbExactlyOnce {
    pub(super) fn from_environment() -> Self {
        Self {
            mongo: MongoDb::at(SOURCE_URI),
        }
    }
}

fn totals(collection: &str) -> String {
    format!("{collection}_totals")
}

impl Destination for MongoDbExactlyOnce {
    fn connector(&self) -> &'static str {
        self.mongo.connector()
    }

    fn delivery(&self) -> JoinDelivery {
        JoinDelivery::ExactlyOnce
    }

    /// The leader publishes the rows of every node, so no sink counter grows per node; each node
    /// reads its share of the source and stages what it reads.
    fn written_metric(&self) -> &'static str {
        EVENTS_INGESTED
    }

    fn format(&self) -> Option<&'static str> {
        self.mongo.format()
    }

    fn name(&self, run_id: &str) -> String {
        self.mongo.name(run_id)
    }

    fn sink_properties(&self, collection: &str) -> String {
        self.mongo.sink_properties(collection)
    }

    fn extra_workload(&self, collection: &str) -> String {
        format!(
            r#"
[[pipeline]]
name = "bucket_totals"
sql = "SELECT id % {BUCKETS} AS bucket, COUNT(*) AS n, SUM(id) AS total FROM sink_input GROUP BY id % {BUCKETS} EMIT CHANGES"

[[sink]]
name = "totals_out"
pipeline = "bucket_totals"
connector = "{connector}"
[sink.properties]
{properties}"#,
            connector = self.connector(),
            properties = self
                .mongo
                .upsert_sink_properties(&totals(collection), "bucket"),
        )
    }

    fn extra_pause_gate(&self) -> Option<PauseGate> {
        Some(PauseGate::MongoDbTransaction)
    }

    fn create(&self, collection: &str) {
        self.mongo.create(collection);
        self.mongo.create(&totals(collection));
        self.mongo
            .create_unique_index(&totals(collection), "bucket");
    }

    fn delete(&self, collection: &str) {
        self.mongo.delete(collection);
        self.mongo.delete(&totals(collection));
    }

    fn spawn_oracle(&self, collection: &str) -> Oracle {
        let (uri, collection) = (self.mongo.uri(), collection.to_owned());
        let totals = totals(&collection);
        Oracle::spawn(move |observed, stop| {
            block_on(async {
                tokio::join!(
                    watch_totals(&totals, &stop),
                    snapshot_loop(&uri, &collection, observed, &stop),
                );
            });
        })
    }

    fn verify(&self, collection: &str, produced: u64) {
        let expected: Vec<[u64; 3]> = (0..BUCKETS.min(produced))
            .map(|bucket| {
                let ids = (0..produced).filter(|id| id % BUCKETS == bucket);
                [bucket, ids.clone().count() as u64, ids.sum()]
            })
            .collect();
        let mut found = Vec::new();
        let converged = wait_until(TOTALS_DEADLINE, || {
            let documents = block_on(self.mongo.documents(&totals(collection), "bucket"));
            found = documents.iter().map(bucket_total).collect();
            found == expected
        });
        assert!(
            converged,
            "the totals are {found:?} instead of {expected:?}"
        );
    }
}

/// `[bucket, n, total]`.
fn bucket_total(document: &Document) -> [u64; 3] {
    ["bucket", "n", "total"].map(|field| unsigned(document.get(field)))
}

/// Follow every change of the totals until `stop`, and fail when a bucket gets an older value.
async fn watch_totals(collection: &str, stop: &AtomicBool) {
    let client = MongoDb::at(SOURCE_URI).client().await;
    let totals = client.database(DATABASE).collection::<Document>(collection);
    let mut changes = totals
        .watch()
        .max_await_time(Duration::from_millis(500))
        .await
        .expect("watch the totals");
    let mut newest = BTreeMap::new();
    while !stop.load(Ordering::Acquire) {
        let change = changes
            .next_if_any()
            .await
            .expect("read the totals' changes");
        let Some(document) = change.and_then(|change| change.full_document) else {
            continue;
        };
        let [bucket, n, total] = bucket_total(&document);
        let previous = newest.insert(bucket, [n, total]);
        assert!(
            previous.is_none_or(|[old_n, old_total]| old_n <= n && old_total <= total),
            "bucket {bucket} went back from {previous:?} to {:?}",
            [n, total]
        );
    }
}

async fn admin() -> mongodb::Database {
    MongoDb::at(SOURCE_URI).client().await.database("admin")
}

fn admin_command(command: Document) {
    block_on(async { admin().await.run_command(command).await })
        .expect("the replica set runs with enableTestCommands=1");
}

/// A transaction keeps the limit it started with.
fn limit_transactions(seconds: i64) {
    admin_command(doc! { "setParameter": 1, "transactionLifetimeLimitSeconds": seconds });
}

/// Make the server hold the writes of the next transaction for [`STALL_MS`], and keep that
/// transaction for [`FROZEN_LIMIT_SECONDS`].
pub(crate) fn stall_next_transaction() {
    limit_transactions(FROZEN_LIMIT_SECONDS);
    admin_command(doc! {
        "configureFailPoint": "failCommand",
        "mode": { "times": 1 },
        "data": {
            "failCommands": ["bulkWrite"],
            "blockConnection": true,
            "blockTimeMS": STALL_MS,
        },
    });
}

/// Restore the server's limit once the leader is frozen, whose transaction has to be open.
pub(crate) fn confirm_stalled_transaction() {
    limit_transactions(DEFAULT_LIMIT_SECONDS);
    assert!(
        has_open_transaction(),
        "the leader's MongoDB transaction ended before the leader stopped"
    );
}

/// Whether any transaction is open on the replica set. Only a leader's sinks open one there.
pub(crate) fn has_open_transaction() -> bool {
    let sessions = doc! { "$currentOp": { "allUsers": true, "idleSessions": true } };
    let in_transaction = doc! { "$match": { "transaction.parameters.autocommit": false } };
    block_on(async {
        let mut open = admin().await.aggregate([sessions, in_transaction]).await?;
        open.try_next().await
    })
    .expect("current operations")
    .is_some()
}
