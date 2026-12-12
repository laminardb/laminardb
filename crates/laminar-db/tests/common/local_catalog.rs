//! The local catalog a checkpointed database keeps in its storage directory.

use std::path::{Path, PathBuf};
use std::time::Duration;

/// Directory of the catalog's versions under the storage directory.
pub const CATALOG: &str = "catalog/local-topology-v1";

/// How long a closed database may hold its checkpoint namespace.
const RELEASE_DEADLINE: Duration = Duration::from_secs(30);

pub fn version_count(storage: &Path) -> usize {
    std::fs::read_dir(storage.join(CATALOG)).map_or(0, Iterator::count)
}

pub fn version_path(storage: &Path, sequence: u64) -> PathBuf {
    storage.join(CATALOG).join(format!("v{sequence:020}.json"))
}

pub fn version(storage: &Path, sequence: u64) -> serde_json::Value {
    let bytes = std::fs::read(version_path(storage, sequence)).expect("catalog version");
    serde_json::from_slice(&bytes).unwrap()
}

/// Waits until no database holds the checkpoint namespace in `storage`.
pub async fn await_namespace_released(storage: &Path) {
    let deadline = tokio::time::Instant::now() + RELEASE_DEADLINE;
    let lock = storage.join(".laminardb-checkpoint.lock");
    while std::fs::File::options()
        .write(true)
        .open(&lock)
        .is_ok_and(|file| file.try_lock().is_err())
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the namespace stays locked"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
