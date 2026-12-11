//! Create-only versions of a local database's catalog, kept in its checkpoint namespace.
//!
//! Each version is a complete ordered inventory. Loading probes `v1`, `v2`, … by exact name until
//! one is missing, so the namespace is never listed, and creating the next version is the only
//! commit point. Versions are never replaced or pruned.

use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};

use super::{validate_catalog_entries, CatalogManifestEntry, MAX_CATALOG_BYTES};

const PREFIX: &str = "catalog/local-topology-v1";
const FORMAT_VERSION: u16 = 1;
/// Most versions one local catalog holds.
const MAX_LOCAL_TOPOLOGY_VERSIONS: u64 = 4_096;

/// One immutable version of a local database's catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalTopologyVersion {
    /// Encoding of this object; only version 1 exists.
    pub format_version: u16,
    /// Position in the log, starting at one; the object's name carries the same number.
    pub sequence: u64,
    /// Version holding the definitions the database was first started with since its last
    /// change before any checkpoint committed. A configuration may restate it instead of the
    /// latest inventory.
    pub bootstrap_sequence: u64,
    /// Definitions in creation order.
    pub entries: Vec<CatalogManifestEntry>,
}

/// The versions a start compares its definitions with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTopologyCatalog {
    /// The newest version.
    pub latest: LocalTopologyVersion,
    /// The version `latest` names as its bootstrap; equal to `latest` when it names itself.
    pub bootstrap: LocalTopologyVersion,
}

/// Which bootstrap a new version names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalTopologyBootstrap {
    /// Keep the previous version's bootstrap.
    Inherit,
    /// The new version is its own bootstrap.
    Restart,
}

/// Errors reading or extending a local catalog.
#[derive(Debug, thiserror::Error)]
pub enum LocalTopologyError {
    /// The checkpoint namespace failed.
    #[error("local catalog storage: {0}")]
    Store(#[from] object_store::Error),
    /// A stored or proposed version breaks a rule.
    #[error("local catalog version {sequence} is invalid: {reason}")]
    Invalid {
        /// The version's sequence.
        sequence: u64,
        /// The rule it breaks.
        reason: String,
    },
    /// The next version already exists, so another writer extended the log.
    #[error("local catalog version {0} already exists; another process extended the catalog")]
    Conflict(u64),
    /// The log holds its maximum number of versions.
    #[error("local catalog holds its maximum of {MAX_LOCAL_TOPOLOGY_VERSIONS} versions")]
    Full,
}

/// The local catalog in one checkpoint namespace.
pub struct LocalTopologyLog {
    store: Arc<dyn ObjectStore>,
}

impl LocalTopologyLog {
    /// Open the log in `store`, the checkpoint namespace the caller holds exclusively.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    /// Read the latest version and its bootstrap, or `None` before the first version.
    ///
    /// # Errors
    /// Storage failures and any version that is malformed, too large, or names a bootstrap it
    /// cannot have.
    pub async fn load(&self) -> Result<Option<LocalTopologyCatalog>, LocalTopologyError> {
        let mut latest = 0;
        while latest < MAX_LOCAL_TOPOLOGY_VERSIONS {
            match self.store.head(&version_path(latest + 1)).await {
                Ok(_) => latest += 1,
                Err(object_store::Error::NotFound { .. }) => break,
                Err(error) => return Err(error.into()),
            }
        }
        if latest == 0 {
            return Ok(None);
        }
        let newest = self.read(latest).await?;
        let bootstrap = if newest.bootstrap_sequence == latest {
            newest.clone()
        } else {
            self.read(newest.bootstrap_sequence).await?
        };
        Ok(Some(LocalTopologyCatalog {
            latest: newest,
            bootstrap,
        }))
    }

    /// Create the version after `previous` holding `entries`.
    ///
    /// # Errors
    /// Invalid entries, a full log, a version another writer created first, and storage failures.
    pub async fn append(
        &self,
        previous: Option<&LocalTopologyVersion>,
        entries: Vec<CatalogManifestEntry>,
        bootstrap: LocalTopologyBootstrap,
    ) -> Result<LocalTopologyVersion, LocalTopologyError> {
        let sequence = previous.map_or(0, |version| version.sequence) + 1;
        if sequence > MAX_LOCAL_TOPOLOGY_VERSIONS {
            return Err(LocalTopologyError::Full);
        }
        let bootstrap_sequence = match (bootstrap, previous) {
            (LocalTopologyBootstrap::Inherit, Some(previous)) => previous.bootstrap_sequence,
            (LocalTopologyBootstrap::Inherit | LocalTopologyBootstrap::Restart, _) => sequence,
        };
        let version = LocalTopologyVersion {
            format_version: FORMAT_VERSION,
            sequence,
            bootstrap_sequence,
            entries,
        };
        version.validate(sequence)?;
        let bytes = serde_json::to_vec(&version).map_err(|error| invalid(sequence, &error))?;
        if bytes.len() > MAX_CATALOG_BYTES {
            return Err(invalid(
                sequence,
                format!("the encoded version exceeds {MAX_CATALOG_BYTES} bytes"),
            ));
        }
        let options = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&version_path(sequence), Bytes::from(bytes).into(), options)
            .await
        {
            Ok(_) => Ok(version),
            Err(object_store::Error::AlreadyExists { .. }) => {
                Err(LocalTopologyError::Conflict(sequence))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn read(&self, sequence: u64) -> Result<LocalTopologyVersion, LocalTopologyError> {
        let result = self.store.get(&version_path(sequence)).await?;
        if result.meta.size > MAX_CATALOG_BYTES as u64 {
            return Err(invalid(
                sequence,
                format!("the stored version exceeds {MAX_CATALOG_BYTES} bytes"),
            ));
        }
        let bytes = result.bytes().await?;
        let version: LocalTopologyVersion =
            serde_json::from_slice(&bytes).map_err(|error| invalid(sequence, &error))?;
        version.validate(sequence)?;
        Ok(version)
    }
}

impl LocalTopologyVersion {
    fn validate(&self, sequence: u64) -> Result<(), LocalTopologyError> {
        if self.format_version != FORMAT_VERSION {
            return Err(invalid(
                sequence,
                format!("unsupported format version {}", self.format_version),
            ));
        }
        if self.sequence != sequence {
            return Err(invalid(
                sequence,
                format!("it records sequence {}", self.sequence),
            ));
        }
        if self.bootstrap_sequence == 0 || self.bootstrap_sequence > self.sequence {
            return Err(invalid(
                sequence,
                format!(
                    "bootstrap {} is not an earlier version",
                    self.bootstrap_sequence
                ),
            ));
        }
        validate_catalog_entries(&self.entries).map_err(|error| invalid(sequence, &error))
    }
}

fn version_path(sequence: u64) -> Path {
    Path::from(format!("{PREFIX}/v{sequence:020}.json"))
}

fn invalid(sequence: u64, reason: impl std::fmt::Display) -> LocalTopologyError {
    LocalTopologyError::Invalid {
        sequence,
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::PutPayload;

    use super::*;
    use crate::catalog::CatalogObjectKind;

    fn entry(name: &str) -> CatalogManifestEntry {
        CatalogManifestEntry {
            schema_binding: None,
            canonical_name: name.into(),
            kind: CatalogObjectKind::Source,
            catalog_generation: 1,
            ddl: format!("CREATE SOURCE {name} (k BIGINT)"),
        }
    }

    fn log() -> (LocalTopologyLog, Arc<InMemory>) {
        let store = Arc::new(InMemory::new());
        (LocalTopologyLog::new(store.clone()), store)
    }

    async fn put_raw(store: &InMemory, sequence: u64, json: &str) {
        store
            .put(&version_path(sequence), PutPayload::from(json.to_owned()))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn versions_round_trip_with_their_bootstrap() {
        let (log, _) = log();
        assert_eq!(log.load().await.unwrap(), None);
        let first = log
            .append(None, vec![entry("a")], LocalTopologyBootstrap::Inherit)
            .await
            .unwrap();
        assert_eq!((first.sequence, first.bootstrap_sequence), (1, 1));
        let second = log
            .append(
                Some(&first),
                vec![entry("a"), entry("b")],
                LocalTopologyBootstrap::Inherit,
            )
            .await
            .unwrap();
        let loaded = log.load().await.unwrap().unwrap();
        assert_eq!(loaded.latest, second);
        assert_eq!(loaded.bootstrap, first);

        let third = log
            .append(
                Some(&second),
                vec![entry("c")],
                LocalTopologyBootstrap::Restart,
            )
            .await
            .unwrap();
        let loaded = log.load().await.unwrap().unwrap();
        assert_eq!((loaded.latest.sequence, loaded.bootstrap.sequence), (3, 3));
        assert_eq!(loaded.bootstrap, third);
    }

    #[tokio::test]
    async fn a_racing_writer_of_the_same_version_is_refused() {
        let (log, _) = log();
        let first = log
            .append(None, vec![entry("a")], LocalTopologyBootstrap::Inherit)
            .await
            .unwrap();
        log.append(
            Some(&first),
            vec![entry("b")],
            LocalTopologyBootstrap::Inherit,
        )
        .await
        .unwrap();
        let raced = log
            .append(
                Some(&first),
                vec![entry("c")],
                LocalTopologyBootstrap::Inherit,
            )
            .await;
        assert!(
            matches!(raced, Err(LocalTopologyError::Conflict(2))),
            "{raced:?}"
        );
    }

    #[tokio::test]
    async fn malformed_versions_fail_closed() {
        let cases = [
            (
                r#"{"format_version":1,"sequence":1,"bootstrap_sequence":1,"entries":[],"migration":null}"#,
                "unknown field",
            ),
            (
                r#"{"format_version":1,"sequence":2,"bootstrap_sequence":1,"entries":[]}"#,
                "records sequence 2",
            ),
            (
                r#"{"format_version":2,"sequence":1,"bootstrap_sequence":1,"entries":[]}"#,
                "unsupported format version 2",
            ),
            (
                r#"{"format_version":1,"sequence":1,"bootstrap_sequence":2,"entries":[]}"#,
                "bootstrap 2 is not an earlier version",
            ),
        ];
        for (json, reason) in cases {
            let (log, store) = log();
            put_raw(&store, 1, json).await;
            let error = log.load().await.unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[tokio::test]
    async fn a_gap_ends_the_log_and_the_writer_past_it_conflicts() {
        let (log, store) = log();
        let first = log
            .append(None, vec![entry("a")], LocalTopologyBootstrap::Inherit)
            .await
            .unwrap();
        put_raw(
            &store,
            3,
            r#"{"format_version":1,"sequence":3,"bootstrap_sequence":1,"entries":[]}"#,
        )
        .await;
        assert_eq!(log.load().await.unwrap().unwrap().latest, first);
        let second = log
            .append(Some(&first), vec![], LocalTopologyBootstrap::Inherit)
            .await
            .unwrap();
        let past_gap = log
            .append(Some(&second), vec![], LocalTopologyBootstrap::Inherit)
            .await;
        assert!(
            matches!(past_gap, Err(LocalTopologyError::Conflict(3))),
            "{past_gap:?}"
        );
    }

    #[tokio::test]
    async fn invalid_inventories_and_a_full_log_are_refused_before_writing() {
        let (log, store) = log();
        let duplicate = log
            .append(
                None,
                vec![entry("a"), entry("a")],
                LocalTopologyBootstrap::Inherit,
            )
            .await;
        assert!(
            matches!(duplicate, Err(LocalTopologyError::Invalid { .. })),
            "{duplicate:?}"
        );
        assert!(store.head(&version_path(1)).await.is_err());

        let last = LocalTopologyVersion {
            format_version: FORMAT_VERSION,
            sequence: MAX_LOCAL_TOPOLOGY_VERSIONS,
            bootstrap_sequence: 1,
            entries: Vec::new(),
        };
        let full = log
            .append(Some(&last), vec![], LocalTopologyBootstrap::Inherit)
            .await;
        assert!(matches!(full, Err(LocalTopologyError::Full)), "{full:?}");
    }
}
