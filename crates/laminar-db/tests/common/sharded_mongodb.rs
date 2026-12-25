//! The sharded MongoDB cluster of `tests/docker/mongodb-cdc-compose.yml`.

use mongodb::bson::doc;

/// Both mongos.
pub const MONGO_SHARDED_URI: &str = "mongodb://127.0.0.1:27401,127.0.0.1:27402/?tls=false";

/// Shard the empty collection `name` of `db` by its hashed `_id`, half of it on each shard.
pub async fn shard_by_hashed_id(client: &mongodb::Client, db: &str, name: &str) {
    client
        .database("admin")
        .run_command(doc! {
            "shardCollection": format!("{db}.{name}"),
            "key": { "_id": "hashed" },
        })
        .await
        .expect("shard the collection");
}
