//! A collection of versioned documents and the writer that changes it while pipelines are killed.
//! Every write makes a new version `(_id, v)` of a document, and ids are never reused.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::{Client, Collection};

const WRITE_INTERVAL: Duration = Duration::from_millis(2);

/// A new collection `docs` with pre- and post-images.
pub async fn new_collection(client: &Client, database: &str) -> Collection<Document> {
    let db = client.database(database);
    crate::mongodb_fixture::collection_with_images(&db, "docs").await;
    db.collection("docs")
}

/// Ids whose insert or delete the server acknowledged, with the version an acknowledged delete
/// removed.
pub type Acknowledged = BTreeMap<i64, Option<i64>>;

/// Insert the documents `0..count` at version 0.
pub async fn seed(docs: &Collection<Document>, count: i64) {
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
pub async fn write(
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

pub fn version(document: &Document) -> i64 {
    document.get_i64("v").expect("v")
}

/// The version `v` of every document in the collection.
pub async fn collection_versions(docs: &Collection<Document>) -> BTreeMap<i64, i64> {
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
