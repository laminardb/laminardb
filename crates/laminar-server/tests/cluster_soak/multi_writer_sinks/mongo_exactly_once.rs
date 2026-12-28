//! MongoDB exactly-once: every node stages its rows in the checkpoint, and the leader publishes the
//! rows of every node in transactions that also advance a marker document. The oracle counts the
//! documents per id, as for the at-least-once leg.
//!
//! A second sink upserts how many ids each bucket holds and their sum, which the node that owns the
//! bucket stages. Both only grow, so its change stream, read once they equal the produced ids, would
//! show an older value written over a newer one.
//!
//! The last paused-leader round freezes the leader while its transaction is open, so its successor
//! has to end that transaction before it can publish the same checkpoint.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::TryStreamExt as _;
use mongodb::bson::{doc, Document, Timestamp};

use super::mongo::{unsigned, MongoDb};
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
    /// The server's time before the totals had any document.
    started_at: Timestamp,
}

impl MongoDbExactlyOnce {
    pub(super) fn from_environment() -> Self {
        Self {
            mongo: MongoDb::at(SOURCE_URI),
            started_at: admin_command(doc! { "ping": 1 })
                .get_timestamp("operationTime")
                .expect("a replica set reports its time"),
        }
    }

    /// Read every change of the totals, fail when a bucket got an older value, and return the
    /// value that each bucket got last.
    async fn last_totals(&self, collection: &str) -> Vec<[u64; 3]> {
        let totals = self.mongo.collection(&totals(collection)).await;
        let end = totals
            .insert_one(doc! {})
            .await
            .expect("mark the end of the totals")
            .inserted_id;
        let mut changes = totals
            .watch()
            .start_at_operation_time(self.started_at)
            .await
            .expect("watch the totals");
        let mut newest = BTreeMap::new();
        loop {
            let change = changes.try_next().await.expect("read the totals' changes");
            let document = change
                .and_then(|change| change.full_document)
                .expect("the totals are only inserted and replaced");
            if document.get("_id") == Some(&end) {
                break;
            }
            let row @ [bucket, n, total] = bucket_total(&document);
            let previous = newest.insert(bucket, row);
            assert!(
                previous.is_none_or(|[_, old_n, old_total]| old_n <= n && old_total <= total),
                "bucket {bucket} went back from {previous:?} to {row:?}"
            );
        }
        newest.into_values().collect()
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
        self.mongo.spawn_oracle(collection)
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
        assert_eq!(block_on(self.last_totals(collection)), expected);

        // The oracle stops once it has seen every id, so it can miss a row published again later.
        let rows = block_on(async {
            let rows = self.mongo.collection(collection).await;
            rows.count_documents(doc! {}).await
        });
        assert_eq!(
            rows.expect("count the rows"),
            produced,
            "rows were added twice"
        );
    }
}

/// `[bucket, n, total]`.
fn bucket_total(document: &Document) -> [u64; 3] {
    ["bucket", "n", "total"].map(|field| unsigned(document.get(field)))
}

async fn admin() -> mongodb::Database {
    MongoDb::at(SOURCE_URI).client().await.database("admin")
}

fn admin_command(command: Document) -> Document {
    block_on(async { admin().await.run_command(command).await })
        .expect("run an admin command (failpoints need enableTestCommands=1)")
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
