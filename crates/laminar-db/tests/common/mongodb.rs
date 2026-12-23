//! The MongoDB replica sets of `tests/docker/mongodb-cdc-compose.yml`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use mongodb::bson::doc;

pub const REQUIRE_ENV: &str = "LAMINAR_REQUIRE_MONGODB_CDC";
pub const MONGO_URI: &str = "mongodb://127.0.0.1:27117/?directConnection=true&tls=false";
pub const MONGO_RS3_URI: &str =
    "mongodb://127.0.0.1:27201,127.0.0.1:27202,127.0.0.1:27203/?replicaSet=rs3&tls=false";

static NEXT: AtomicU64 = AtomicU64::new(0);

/// `name` with a suffix no other test run shares.
pub fn unique(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{name}_{:x}_{:x}_{}",
        std::process::id(),
        nanos % 0xffff_ffff,
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// A client of `uri`, or `None` when it is unreachable and `LAMINAR_REQUIRE_MONGODB_CDC=1` is not
/// set.
pub async fn mongo(uri: &str) -> Option<mongodb::Client> {
    let mut options = mongodb::options::ClientOptions::parse(uri).await.unwrap();
    options.server_selection_timeout = Some(Duration::from_secs(5));
    let client = mongodb::Client::with_options(options).unwrap();
    match client.database("admin").run_command(doc! {"ping": 1}).await {
        Ok(_) => Some(client),
        Err(error) if std::env::var(REQUIRE_ENV).is_ok_and(|value| value == "1") => {
            panic!("MongoDB fixture is required by {REQUIRE_ENV}: {error}")
        }
        Err(error) => {
            eprintln!("skipping: MongoDB fixture unreachable: {error}");
            None
        }
    }
}

/// Create collection `name` with pre- and post-images.
pub async fn collection_with_images(db: &mongodb::Database, name: &str) {
    db.run_command(doc! {"create": name, "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
}
