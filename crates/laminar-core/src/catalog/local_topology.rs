//! Create-only versions of a local database's catalog, kept in its checkpoint namespace.
//!
//! Each version is a complete ordered inventory. Loading reads `v1`, `v2`, … by exact name until
//! one is missing, so the namespace is never listed, and creating the next version is the only
//! commit point. Versions are never replaced or pruned. A version a topology migration created
//! records it: the committed cut it continues, both pipelines' identities, and what happens to
//! each object.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};

use super::{validate_catalog_entries, CatalogManifestEntry, CatalogObjectKind, MAX_CATALOG_BYTES};
use crate::checkpoint::{PipelineIdentityCrossing, RecordedIdentityCrossings};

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
    /// Version holding the definitions last declared: those the database was first started with
    /// since its last change before any checkpoint committed, or a later declared topology. A
    /// configuration may restate it instead of the latest inventory.
    pub bootstrap_sequence: u64,
    /// Definitions in creation order.
    pub entries: Vec<CatalogManifestEntry>,
    /// The manifest of each process function, by the entry of its main output. `None` where the
    /// entries do not name the functions, which run because the process registers them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_functions: Option<BTreeMap<String, serde_json::Value>>,
    /// The topology migration that created this version, if one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<LocalTopologyMigration>,
}

/// A topology migration: the committed cut the target pipeline continues and each object's fate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalTopologyMigration {
    /// The parent cut and both pipelines' identities.
    pub crossing: PipelineIdentityCrossing,
    /// Every object of the parent or the target, sorted by name.
    pub objects: Vec<LocalTopologyObject>,
}

/// One object of a topology migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalTopologyObject {
    /// Catalog name.
    pub name: String,
    /// Catalog kind.
    pub kind: CatalogObjectKind,
    /// Incarnation of the name.
    pub catalog_generation: u64,
    /// What the migration does with the object.
    pub transition: LocalTopologyTransition,
}

/// What a topology migration does with one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalTopologyTransition {
    /// The object, its state and a source's position continue from the parent cut.
    Keep,
    /// The object starts at the parent cut: a source from its initial position, a materialized
    /// view from the rows there of the kept changelogs it reads, anything else empty.
    Add,
    /// The object and its state end at the parent cut.
    Remove,
}

/// The versions a start compares its definitions with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTopologyCatalog {
    /// The newest version.
    pub latest: LocalTopologyVersion,
    /// The version `latest` names as its bootstrap; equal to `latest` when it names itself.
    pub bootstrap: LocalTopologyVersion,
    /// The entries of the process functions that run with `bootstrap`, from the first version since
    /// then that names them. `None` while none does.
    pub bootstrap_functions: Option<Vec<CatalogManifestEntry>>,
    /// The identity crossings the versions record.
    pub crossings: RecordedIdentityCrossings,
}

impl LocalTopologyCatalog {
    fn first(version: LocalTopologyVersion) -> Self {
        Self {
            bootstrap: version.clone(),
            bootstrap_functions: version.function_entries(),
            latest: version,
            crossings: RecordedIdentityCrossings::default(),
        }
    }

    /// The catalog once `version`, the version after `latest`, is the newest.
    ///
    /// # Errors
    /// A version that does not follow `latest`, or names a bootstrap other than its own or
    /// `latest`'s.
    pub fn followed_by(self, version: LocalTopologyVersion) -> Result<Self, LocalTopologyError> {
        if version.sequence != self.latest.sequence + 1 {
            return Err(invalid(
                version.sequence,
                "it does not follow the latest version",
            ));
        }
        self.followed_by_unchecked(version)
    }

    fn followed_by_unchecked(
        mut self,
        version: LocalTopologyVersion,
    ) -> Result<Self, LocalTopologyError> {
        if version.bootstrap_sequence == version.sequence {
            self.bootstrap = version.clone();
            self.bootstrap_functions = version.function_entries();
        } else if version.bootstrap_sequence != self.bootstrap.sequence {
            return Err(invalid(
                version.sequence,
                format!(
                    "bootstrap {} is not the latest bootstrap",
                    version.bootstrap_sequence
                ),
            ));
        }
        if self.bootstrap_functions.is_none() {
            self.bootstrap_functions = version.function_entries();
        }
        let crossing = version
            .migration
            .as_ref()
            .map(|migration| migration.crossing.clone());
        self.crossings.recorded.extend(crossing.clone());
        self.crossings.current = crossing;
        self.latest = version;
        Ok(self)
    }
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
    /// Creating the version failed after it may have been published: it can be visible without
    /// being durable, so only a new process reads whether it exists.
    #[error("local catalog version {sequence} may exist after a storage failure: {source}")]
    Unresolved {
        /// The version's sequence.
        sequence: u64,
        /// The failure.
        source: object_store::Error,
    },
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

    /// Read the latest version, its bootstrap and every recorded crossing, or `None` before the
    /// first version.
    ///
    /// # Errors
    /// Storage failures and any version that is malformed, too large, or names a bootstrap it
    /// cannot have.
    pub async fn load(&self) -> Result<Option<LocalTopologyCatalog>, LocalTopologyError> {
        let mut catalog: Option<LocalTopologyCatalog> = None;
        for sequence in 1..=MAX_LOCAL_TOPOLOGY_VERSIONS {
            let version = match self.version(sequence).await {
                Ok(version) => version,
                Err(LocalTopologyError::Store(object_store::Error::NotFound { .. })) => break,
                Err(error) => return Err(error),
            };
            catalog = Some(match catalog {
                Some(catalog) => catalog.followed_by(version)?,
                None => LocalTopologyCatalog::first(version),
            });
        }
        Ok(catalog)
    }

    /// Create the version after `previous` holding `entries`, the manifests of the process functions
    /// that they name, and the migration that produced them, if one did.
    ///
    /// # Errors
    /// Invalid entries, manifests or migration, a full log, a version another writer created first,
    /// storage failures that created nothing, and [`LocalTopologyError::Unresolved`] when the
    /// version may exist.
    pub async fn append(
        &self,
        previous: Option<&LocalTopologyVersion>,
        entries: Vec<CatalogManifestEntry>,
        process_functions: Option<BTreeMap<String, serde_json::Value>>,
        bootstrap: LocalTopologyBootstrap,
        migration: Option<LocalTopologyMigration>,
    ) -> Result<LocalTopologyVersion, LocalTopologyError> {
        let sequence = previous.map_or(0, |version| version.sequence) + 1;
        // A migration leaves room for the version that abandons it.
        let last = if migration.is_some() {
            MAX_LOCAL_TOPOLOGY_VERSIONS - 1
        } else {
            MAX_LOCAL_TOPOLOGY_VERSIONS
        };
        if sequence > last {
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
            process_functions,
            migration,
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
        let path = version_path(sequence);
        match self
            .store
            .put_opts(&path, Bytes::from(bytes).into(), options)
            .await
        {
            Ok(_) => Ok(version),
            Err(object_store::Error::AlreadyExists { .. }) => {
                Err(LocalTopologyError::Conflict(sequence))
            }
            Err(source) => match self.store.head(&path).await {
                Err(object_store::Error::NotFound { .. }) => Err(source.into()),
                _ => Err(LocalTopologyError::Unresolved { sequence, source }),
            },
        }
    }

    /// Read version `sequence`.
    ///
    /// # Errors
    /// Storage failures, including `NotFound` past the latest version, and a malformed version.
    pub async fn version(&self, sequence: u64) -> Result<LocalTopologyVersion, LocalTopologyError> {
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
    /// Whether the entry `name` creates a process function.
    #[must_use]
    pub fn names_function(&self, name: &str) -> bool {
        let functions = self.process_functions.as_ref();
        functions.is_some_and(|functions| functions.contains_key(name))
    }

    /// The entries of the process functions, or `None` where the entries do not name them.
    fn function_entries(&self) -> Option<Vec<CatalogManifestEntry>> {
        let functions = self.process_functions.as_ref()?;
        let entries = self.entries.iter();
        let entries = entries.filter(|entry| functions.contains_key(&entry.canonical_name));
        Some(entries.cloned().collect())
    }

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
        validate_catalog_entries(&self.entries).map_err(|error| invalid(sequence, &error))?;
        let is_stream = |name: &String| {
            let mut entries = self.entries.iter();
            entries.any(|entry| {
                entry.canonical_name == *name && entry.kind == CatalogObjectKind::Stream
            })
        };
        let mut functions = self
            .process_functions
            .iter()
            .flatten()
            .map(|(name, _)| name);
        if let Some(function) = functions.find(|name| !is_stream(name)) {
            return Err(invalid(
                sequence,
                format!("process function '{function}' has no stream entry"),
            ));
        }
        match &self.migration {
            Some(_) if sequence == 1 => {
                Err(invalid(sequence, "the first version records a migration"))
            }
            Some(migration) => migration
                .validate(&self.entries)
                .map_err(|reason| invalid(sequence, reason)),
            None => Ok(()),
        }
    }
}

impl LocalTopologyMigration {
    /// The objects the migration treats with `transition`, by name.
    pub fn objects_with(
        &self,
        transition: LocalTopologyTransition,
    ) -> impl Iterator<Item = &LocalTopologyObject> {
        self.objects
            .iter()
            .filter(move |object| object.transition == transition)
    }

    fn validate(&self, entries: &[CatalogManifestEntry]) -> Result<(), String> {
        self.crossing.validate()?;
        if self
            .objects
            .windows(2)
            .any(|pair| pair[0].name >= pair[1].name)
        {
            return Err("its migration objects are not sorted by unique name".into());
        }
        let entries_by_name = entries
            .iter()
            .map(|entry| (entry.canonical_name.as_str(), entry))
            .collect::<BTreeMap<_, _>>();
        let mut continuing = 0;
        for object in &self.objects {
            match (object.transition, entries_by_name.get(object.name.as_str())) {
                (LocalTopologyTransition::Remove, None) => {}
                (LocalTopologyTransition::Keep | LocalTopologyTransition::Add, Some(entry))
                    if entry.kind == object.kind
                        && entry.catalog_generation == object.catalog_generation =>
                {
                    continuing += 1;
                }
                _ => {
                    return Err(format!(
                        "migration object '{}' does not match the version's entries",
                        object.name
                    ));
                }
            }
        }
        if continuing != entries.len() {
            return Err("its migration does not describe every entry".into());
        }
        let source_names = |transitions: [LocalTopologyTransition; 2]| {
            self.objects
                .iter()
                .filter(|object| {
                    object.kind == CatalogObjectKind::Source
                        && transitions.contains(&object.transition)
                })
                .map(|object| object.name.as_str())
                .collect::<Vec<_>>()
        };
        if source_names([
            LocalTopologyTransition::Keep,
            LocalTopologyTransition::Remove,
        ]) != self.crossing.parent_source_names
            || source_names([LocalTopologyTransition::Keep, LocalTopologyTransition::Add])
                != self.crossing.target_source_names
        {
            return Err("its crossing's sources differ from its source objects".into());
        }
        Ok(())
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

    #[derive(Debug, Clone, Copy)]
    enum CreateFault {
        /// The store creates the object, then fails, as a directory sync after a rename does.
        AfterPublication,
        /// The store fails before creating anything.
        BeforePublication,
    }

    /// Fails every create with `fault`.
    #[derive(Debug)]
    struct CreateFaultStore {
        inner: InMemory,
        fault: CreateFault,
    }

    impl std::fmt::Display for CreateFaultStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CreateFaultStore({:?})", self.fault)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CreateFaultStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if matches!(self.fault, CreateFault::AfterPublication) {
                self.inner.put_opts(location, payload, opts).await?;
            }
            Err(object_store::Error::Generic {
                store: "CreateFaultStore",
                source: "sync failed".into(),
            })
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    async fn append_through(fault: CreateFault) -> LocalTopologyError {
        let store = CreateFaultStore {
            inner: InMemory::new(),
            fault,
        };
        LocalTopologyLog::new(Arc::new(store))
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Restart,
                None,
            )
            .await
            .unwrap_err()
    }

    #[tokio::test]
    async fn a_create_that_fails_after_publication_is_unresolved() {
        let failed = append_through(CreateFault::AfterPublication).await;
        assert!(
            matches!(failed, LocalTopologyError::Unresolved { sequence: 1, .. }),
            "{failed}"
        );
    }

    #[tokio::test]
    async fn a_create_that_fails_before_publication_is_a_storage_error() {
        let failed = append_through(CreateFault::BeforePublication).await;
        assert!(matches!(failed, LocalTopologyError::Store(_)), "{failed}");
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
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .unwrap();
        assert_eq!((first.sequence, first.bootstrap_sequence), (1, 1));
        let second = log
            .append(
                Some(&first),
                vec![entry("a"), entry("b")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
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
                None,
                LocalTopologyBootstrap::Restart,
                None,
            )
            .await
            .unwrap();
        let loaded = log.load().await.unwrap().unwrap();
        assert_eq!((loaded.latest.sequence, loaded.bootstrap.sequence), (3, 3));
        assert_eq!(loaded.bootstrap, third);
    }

    #[tokio::test]
    async fn a_version_holds_the_manifests_of_the_functions_that_it_names() {
        let (log, store) = log();
        let activity = CatalogManifestEntry {
            kind: CatalogObjectKind::Stream,
            ddl: "CREATE STREAM activity AS SELECT * FROM laminar_process('a')".into(),
            ..entry("activity")
        };
        let named = |name: &str| {
            let manifest = serde_json::json!({ "function_id": name });
            Some(BTreeMap::from([(name.to_owned(), manifest)]))
        };
        let entries = vec![entry("a"), activity];
        for function in ["a", "other"] {
            let refused = log
                .append(
                    None,
                    entries.clone(),
                    named(function),
                    LocalTopologyBootstrap::Restart,
                    None,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(refused.contains("has no stream entry"), "{refused}");
        }
        for functions in [None, named("activity")] {
            let previous = log.load().await.unwrap().map(|catalog| catalog.latest);
            let version = log
                .append(
                    previous.as_ref(),
                    entries.clone(),
                    functions.clone(),
                    LocalTopologyBootstrap::Restart,
                    None,
                )
                .await
                .unwrap();
            let bytes = store.get(&version_path(version.sequence)).await.unwrap();
            let stored: serde_json::Value =
                serde_json::from_slice(&bytes.bytes().await.unwrap()).unwrap();
            // The release before this one reads a version only without the field.
            assert_eq!(
                stored.get("process_functions").is_some(),
                functions.is_some()
            );
            assert_eq!(log.load().await.unwrap().unwrap().latest, version);
        }
    }

    #[tokio::test]
    async fn a_racing_writer_of_the_same_version_is_refused() {
        let (log, _) = log();
        let first = log
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .unwrap();
        log.append(
            Some(&first),
            vec![entry("b")],
            None,
            LocalTopologyBootstrap::Inherit,
            None,
        )
        .await
        .unwrap();
        let raced = log
            .append(
                Some(&first),
                vec![entry("c")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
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
                r#"{"format_version":1,"sequence":1,"bootstrap_sequence":1,"entries":[],"extra":null}"#,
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
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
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
            .append(
                Some(&first),
                vec![],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .unwrap();
        let past_gap = log
            .append(
                Some(&second),
                vec![],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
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
                None,
                LocalTopologyBootstrap::Inherit,
                None,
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
            process_functions: None,
            migration: None,
        };
        let full = log
            .append(
                Some(&last),
                vec![],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await;
        assert!(matches!(full, Err(LocalTopologyError::Full)), "{full:?}");

        let before_last = LocalTopologyVersion {
            sequence: MAX_LOCAL_TOPOLOGY_VERSIONS - 1,
            entries: vec![entry("a")],
            ..last
        };
        let unabandonable = log
            .append(
                Some(&before_last),
                vec![entry("a"), entry("b")],
                None,
                LocalTopologyBootstrap::Inherit,
                Some(migration(
                    3,
                    vec![
                        object("a", LocalTopologyTransition::Keep),
                        object("b", LocalTopologyTransition::Add),
                    ],
                )),
            )
            .await;
        assert!(
            matches!(unabandonable, Err(LocalTopologyError::Full)),
            "{unabandonable:?}"
        );
    }

    fn crossing(epoch: u64, parent: char, target: char) -> PipelineIdentityCrossing {
        use crate::checkpoint::{CommittedCheckpointRef, PipelineIdentity};
        let identity = |digit: char| PipelineIdentity {
            canonical_version: crate::checkpoint::PIPELINE_IDENTITY_VERSION,
            sha256: digit.to_string().repeat(64),
        };
        PipelineIdentityCrossing {
            parent_cut: CommittedCheckpointRef {
                epoch,
                checkpoint_id: epoch,
                sha256: "ab".repeat(32),
                len: 10,
            },
            parent_pipeline: identity(parent),
            target_pipeline: identity(target),
            deployment_id: "deployment".into(),
            parent_source_names: vec!["a".into()],
            target_source_names: vec!["a".into(), "b".into()],
        }
    }

    fn object(name: &str, transition: LocalTopologyTransition) -> LocalTopologyObject {
        LocalTopologyObject {
            name: name.into(),
            kind: CatalogObjectKind::Source,
            catalog_generation: 1,
            transition,
        }
    }

    fn migration(epoch: u64, objects: Vec<LocalTopologyObject>) -> LocalTopologyMigration {
        LocalTopologyMigration {
            crossing: crossing(epoch, '1', '2'),
            objects,
        }
    }

    #[tokio::test]
    async fn migrations_round_trip_and_only_the_latest_is_current() {
        let (log, _) = log();
        let first = log
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .unwrap();
        let added = migration(
            3,
            vec![
                object("a", LocalTopologyTransition::Keep),
                object("b", LocalTopologyTransition::Add),
            ],
        );
        let second = log
            .append(
                Some(&first),
                vec![entry("a"), entry("b")],
                None,
                LocalTopologyBootstrap::Inherit,
                Some(added.clone()),
            )
            .await
            .unwrap();
        let loaded = log.load().await.unwrap().unwrap();
        assert_eq!(loaded.latest, second);
        assert_eq!(loaded.bootstrap, first);
        assert_eq!(loaded.crossings.current.as_ref(), Some(&added.crossing));
        assert_eq!(loaded.crossings.recorded, vec![added.crossing.clone()]);

        let abandoned = log
            .append(
                Some(&second),
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                None,
            )
            .await
            .unwrap();
        let loaded = log.load().await.unwrap().unwrap();
        assert_eq!(loaded.latest, abandoned);
        assert_eq!(loaded.crossings.current, None);
        assert_eq!(loaded.crossings.recorded, vec![added.crossing]);
    }

    #[tokio::test]
    async fn a_migration_that_does_not_describe_its_entries_is_refused() {
        let mut generation = object("a", LocalTopologyTransition::Keep);
        generation.catalog_generation = 2;
        let mut unchanged = migration(3, vec![object("a", LocalTopologyTransition::Keep)]);
        unchanged.crossing.target_pipeline = unchanged.crossing.parent_pipeline.clone();
        let cases = [
            (migration(3, vec![]), "does not describe every entry"),
            (
                migration(3, vec![object("a", LocalTopologyTransition::Remove)]),
                "does not match",
            ),
            (migration(3, vec![generation]), "does not match"),
            (
                migration(
                    3,
                    vec![
                        object("a", LocalTopologyTransition::Keep),
                        object("b", LocalTopologyTransition::Add),
                    ],
                ),
                "does not match",
            ),
            (unchanged, "must change the pipeline identity"),
            (
                migration(3, vec![object("a", LocalTopologyTransition::Keep)]),
                "crossing's sources differ",
            ),
        ];
        for (migration, reason) in cases {
            let (log, store) = log();
            let first = log
                .append(
                    None,
                    vec![entry("a")],
                    None,
                    LocalTopologyBootstrap::Inherit,
                    None,
                )
                .await
                .unwrap();
            let refused = log
                .append(
                    Some(&first),
                    vec![entry("a")],
                    None,
                    LocalTopologyBootstrap::Inherit,
                    Some(migration),
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(refused.contains(reason), "{refused}");
            assert!(store.head(&version_path(2)).await.is_err());
        }

        let (log, store) = log();
        let mut first = migration(3, vec![object("a", LocalTopologyTransition::Keep)]);
        first.crossing.parent_source_names = vec!["a".into()];
        first.crossing.target_source_names = vec!["a".into()];
        let refused = log
            .append(
                None,
                vec![entry("a")],
                None,
                LocalTopologyBootstrap::Inherit,
                Some(first),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("the first version records a migration"),
            "{refused}"
        );
        assert!(store.head(&version_path(1)).await.is_err());
    }
}
