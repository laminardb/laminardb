//! A database that checkpoints only when asked, in a storage directory that outlives it.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use laminar_connectors::connector::DeliveryGuarantee;
use laminar_db::{LaminarDB, LaminarDbBuilder};

const OPEN_DEADLINE: Duration = Duration::from_secs(30);

/// A database in `storage` that checkpoints only when asked.
pub fn builder(storage: &Path, delivery: DeliveryGuarantee) -> LaminarDbBuilder {
    LaminarDB::builder()
        .storage_dir(storage)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .delivery_guarantee(delivery)
}

/// Opens the database in `storage` and runs `ddl`, waiting while an earlier instance on the same
/// storage still holds its lock.
pub async fn open(
    storage: &Path,
    delivery: DeliveryGuarantee,
    ddl: &[impl AsRef<str>],
) -> Arc<LaminarDB> {
    open_built(|| builder(storage, delivery), ddl).await
}

/// Opens the database `build` makes and runs `ddl`, waiting while an earlier instance on the same
/// storage still holds its lock.
pub async fn open_built(
    build: impl Fn() -> LaminarDbBuilder,
    ddl: &[impl AsRef<str>],
) -> Arc<LaminarDB> {
    let deadline = tokio::time::Instant::now() + OPEN_DEADLINE;
    loop {
        let db = build().build().await.expect("open database");
        let mut failure = None;
        for statement in ddl {
            let statement = statement.as_ref();
            if let Err(error) = db.execute(statement).await {
                failure = Some(format!("{statement}: {error}"));
                break;
            }
        }
        match failure {
            None => return db,
            Some(error) if error.contains("LDB-0014") && tokio::time::Instant::now() < deadline => {
                drop(db);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Some(error) => panic!("{error}"),
        }
    }
}

pub async fn checkpoint(db: &LaminarDB) {
    let result = db.checkpoint().await.expect("checkpoint");
    assert!(result.success, "checkpoint failed: {result:?}");
}
