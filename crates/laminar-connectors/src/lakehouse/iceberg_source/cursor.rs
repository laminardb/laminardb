use iceberg::spec::Snapshot;
use iceberg::table::Table;
use serde::{Deserialize, Serialize};
use std::fmt;

use crate::checkpoint::SourceCheckpoint;
use crate::error::ConnectorError;
use crate::lakehouse::iceberg_config::{stable_catalog_identity, IcebergSourceConfig};

const CURSOR_KEY: &str = "iceberg.cursor";
pub(super) const CURSOR_VERSION: u8 = 1;
const MAX_CURSOR_BYTES: usize = 16 * 1024;

/// Origin represented by an Iceberg source cursor.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IcebergSourceCursorOriginV1 {
    /// A concrete Iceberg snapshot.
    #[default]
    Snapshot,
    /// The durable table state before its first snapshot.
    EmptyTable,
}

impl IcebergSourceCursorOriginV1 {
    fn is_snapshot(&self) -> bool {
        self == &Self::Snapshot
    }
}

/// A read of the cursor snapshot that stopped between two of its data files. A snapshot read
/// takes its files in path order, so the next file names every file already read.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum IcebergSnapshotReadV1 {
    /// Every data file of the snapshot, as a bootstrap reads it.
    Bootstrap {
        /// The next data file to read; none before the first is read.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_data_file: Option<String>,
    },
    /// The data files the snapshot appended; the snapshots before it are read.
    Append {
        /// The next data file to read.
        next_data_file: String,
    },
}

impl IcebergSnapshotReadV1 {
    pub(super) fn next_data_file(&self) -> Option<&str> {
        match self {
            Self::Bootstrap { next_data_file } => next_data_file.as_deref(),
            Self::Append { next_data_file } => Some(next_data_file),
        }
    }
}

impl fmt::Debug for IcebergSnapshotReadV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let next_data_file = self
            .next_data_file()
            .map(|path| crate::security::sanitize_identity_value("next_data_file", path));
        let name = match self {
            Self::Bootstrap { .. } => "Bootstrap",
            Self::Append { .. } => "Append",
        };
        formatter
            .debug_struct(name)
            .field("next_data_file", &next_data_file)
            .finish()
    }
}

/// Replay position for an Iceberg snapshot lineage.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergSourceCursorV1 {
    /// Serialized cursor version.
    pub version: u8,
    /// Hash of non-secret catalog and storage identity.
    pub catalog_identity: String,
    /// Iceberg table UUID.
    pub table_uuid: String,
    /// Fully qualified namespace and table identifier.
    pub table_identifier: String,
    /// Iceberg ref followed by this source.
    pub table_ref: String,
    /// Durable origin of the replay position.
    #[serde(
        default,
        skip_serializing_if = "IcebergSourceCursorOriginV1::is_snapshot"
    )]
    pub origin: IcebergSourceCursorOriginV1,
    /// Last completely emitted snapshot, or the snapshot `reading` is inside.
    pub snapshot_id: i64,
    /// Sequence number of that snapshot.
    pub sequence_number: i64,
    /// Schema that binds the declared output columns to Iceberg field IDs.
    pub read_schema_id: i32,
    /// Metadata file observed when the cursor was created.
    pub metadata_location: String,
    /// The read of `snapshot_id` still in progress; none once every row of it is emitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reading: Option<IcebergSnapshotReadV1>,
}

impl fmt::Debug for IcebergSourceCursorV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table_identifier =
            crate::security::sanitize_identity_value("table_identifier", &self.table_identifier);
        let table_ref = crate::security::sanitize_identity_value("table_ref", &self.table_ref);
        let metadata_location =
            crate::security::sanitize_identity_value("metadata_location", &self.metadata_location);
        formatter
            .debug_struct("IcebergSourceCursorV1")
            .field("version", &self.version)
            .field("catalog_identity", &self.catalog_identity)
            .field("table_uuid", &self.table_uuid)
            .field("table_identifier", &table_identifier)
            .field("table_ref", &table_ref)
            .field("origin", &self.origin)
            .field("snapshot_id", &self.snapshot_id)
            .field("sequence_number", &self.sequence_number)
            .field("read_schema_id", &self.read_schema_id)
            .field("metadata_location", &metadata_location)
            .field("reading", &self.reading)
            .finish()
    }
}

impl IcebergSourceCursorV1 {
    pub(super) fn from_snapshot(
        config: &IcebergSourceConfig,
        table: &Table,
        snapshot: &Snapshot,
        read_schema_id: i32,
    ) -> Result<Self, ConnectorError> {
        let cursor = Self {
            version: CURSOR_VERSION,
            catalog_identity: stable_catalog_identity(&config.catalog, &config.storage),
            table_uuid: table.metadata().uuid().to_string(),
            table_identifier: table_identifier(config),
            table_ref: config.table_ref.clone(),
            origin: IcebergSourceCursorOriginV1::Snapshot,
            snapshot_id: snapshot.snapshot_id(),
            sequence_number: snapshot.sequence_number(),
            read_schema_id,
            metadata_location: durable_metadata_location(table)?.to_string(),
            reading: None,
        };
        cursor.encoded_payload()?;
        Ok(cursor)
    }

    pub(super) fn from_empty_table(
        config: &IcebergSourceConfig,
        table: &Table,
        read_schema_id: i32,
    ) -> Result<Self, ConnectorError> {
        let metadata_location = table
            .metadata_location()
            .filter(|location| !location.is_empty())
            .ok_or_else(|| {
                ConnectorError::FeatureUnsupported(
                    "[LDB-ICEBERG-EMPTY-CURSOR-METADATA] append from an empty table requires a durable metadata location"
                        .into(),
                )
            })?;
        let cursor = Self {
            version: CURSOR_VERSION,
            catalog_identity: stable_catalog_identity(&config.catalog, &config.storage),
            table_uuid: table.metadata().uuid().to_string(),
            table_identifier: table_identifier(config),
            table_ref: config.table_ref.clone(),
            origin: IcebergSourceCursorOriginV1::EmptyTable,
            snapshot_id: 0,
            sequence_number: 0,
            read_schema_id,
            metadata_location: metadata_location.to_string(),
            reading: None,
        };
        cursor.encoded_payload()?;
        Ok(cursor)
    }

    /// This cursor inside `reading`, or past its snapshot when `reading` is none.
    pub(super) fn with_reading(
        mut self,
        reading: Option<IcebergSnapshotReadV1>,
    ) -> Result<Self, ConnectorError> {
        self.reading = reading;
        self.encoded_payload()?;
        Ok(self)
    }

    /// The data file a read of the cursor snapshot's appended files resumes at; none unless the
    /// cursor is inside that read, which keeps the snapshot in the lineage still to read.
    pub(super) fn appended_files_from(&self) -> Option<&str> {
        match &self.reading {
            Some(IcebergSnapshotReadV1::Append { next_data_file }) => Some(next_data_file),
            _ => None,
        }
    }

    pub(super) fn validate_binding(
        &self,
        config: &IcebergSourceConfig,
        table: &Table,
    ) -> Result<(), ConnectorError> {
        if self.catalog_identity != stable_catalog_identity(&config.catalog, &config.storage) {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-CATALOG",
                "checkpoint catalog identity differs from configured catalog",
            ));
        }
        if self.table_uuid != table.metadata().uuid().to_string() {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-TABLE-UUID",
                "checkpoint table UUID differs from loaded table",
            ));
        }
        if self.table_identifier != table_identifier(config) {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-TABLE",
                "checkpoint table identifier differs from configured table",
            ));
        }
        if self.table_ref != config.table_ref {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-REF",
                "checkpoint table ref differs from configured table ref",
            ));
        }
        if self.is_empty_table() {
            self.retained_schema(table)?;
            return Ok(());
        }
        let snapshot = table
            .metadata()
            .snapshot_by_id(self.snapshot_id)
            .ok_or_else(|| {
                cursor_error(
                    "LDB-ICEBERG-CURSOR-EXPIRED",
                    "checkpoint snapshot is absent from retained table history",
                )
            })?;
        if snapshot.sequence_number() != self.sequence_number {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-SEQUENCE",
                "checkpoint snapshot sequence number differs from table metadata",
            ));
        }
        self.retained_schema(table)?;
        Ok(())
    }

    pub(super) fn retained_schema(
        &self,
        table: &Table,
    ) -> Result<iceberg::spec::SchemaRef, ConnectorError> {
        table
            .metadata()
            .schema_by_id(self.read_schema_id)
            .cloned()
            .ok_or_else(|| {
                cursor_error(
                    "LDB-ICEBERG-CURSOR-SCHEMA-EXPIRED",
                    &format!(
                        "checkpoint read schema {} is absent from retained table metadata",
                        self.read_schema_id
                    ),
                )
            })
    }

    /// Encodes this cursor as a connector checkpoint.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if the cursor cannot be encoded.
    pub fn to_checkpoint(&self) -> Result<SourceCheckpoint, ConnectorError> {
        let encoded = self.encoded_payload()?;
        let mut checkpoint = SourceCheckpoint::new();
        checkpoint.set_offset(CURSOR_KEY, encoded);
        checkpoint.set_metadata("connector_type", "iceberg");
        Ok(checkpoint)
    }

    /// Decodes a versioned cursor from a connector checkpoint.
    ///
    /// # Errors
    ///
    /// Returns a stable configuration error for missing or unknown versions.
    pub fn from_checkpoint(checkpoint: &SourceCheckpoint) -> Result<Self, ConnectorError> {
        if checkpoint.get_metadata("connector_type") != Some("iceberg") {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-CONNECTOR",
                "resume checkpoint is not bound to the Iceberg connector",
            ));
        }
        let encoded = checkpoint.get_offset(CURSOR_KEY).ok_or_else(|| {
            cursor_error(
                "LDB-ICEBERG-CURSOR-MISSING",
                "resume checkpoint has no versioned Iceberg cursor",
            )
        })?;
        if encoded.len() > MAX_CURSOR_BYTES {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-SIZE",
                "Iceberg cursor exceeds its fixed durability bound",
            ));
        }
        let cursor: Self = serde_json::from_str(encoded).map_err(|_| {
            cursor_error(
                "LDB-ICEBERG-CURSOR-DECODE",
                "Iceberg cursor is not valid versioned JSON",
            )
        })?;
        cursor.validate_payload()?;
        Ok(cursor)
    }

    fn encoded_payload(&self) -> Result<String, ConnectorError> {
        self.validate_payload()?;
        let encoded =
            serde_json::to_string(self).map_err(|error| ConnectorError::Serde(error.into()))?;
        if encoded.len() > MAX_CURSOR_BYTES {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-SIZE",
                "Iceberg cursor exceeds its fixed durability bound",
            ));
        }
        Ok(encoded)
    }

    pub(super) fn validate_payload(&self) -> Result<(), ConnectorError> {
        if self.version != CURSOR_VERSION {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-VERSION",
                &format!("unsupported cursor version {}", self.version),
            ));
        }
        if self.is_empty_table() && (self.snapshot_id != 0 || self.sequence_number != 0) {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-EMPTY-POSITION",
                "empty-table cursor contains a snapshot or sequence position",
            ));
        }
        if self.is_empty_table() && self.reading.is_some() {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-EMPTY-POSITION",
                "empty-table cursor contains a snapshot read",
            ));
        }
        if self.is_empty_table() && self.table_ref != "main" {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-EMPTY-REF",
                "empty-table cursor must follow the main ref",
            ));
        }
        if self.catalog_identity.len() != 64
            || !self
                .catalog_identity
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-CATALOG-IDENTITY",
                "cursor catalog identity is not a canonical SHA-256 digest",
            ));
        }
        let table_uuid = uuid::Uuid::parse_str(&self.table_uuid).map_err(|_| {
            cursor_error(
                "LDB-ICEBERG-CURSOR-TABLE-UUID-FORMAT",
                "cursor table UUID is not canonical",
            )
        })?;
        if table_uuid.is_nil() || table_uuid.to_string() != self.table_uuid {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-TABLE-UUID-FORMAT",
                "cursor table UUID is not canonical",
            ));
        }
        for (code, label, value) in [
            (
                "LDB-ICEBERG-CURSOR-TABLE-FORMAT",
                "table identifier",
                self.table_identifier.as_str(),
            ),
            (
                "LDB-ICEBERG-CURSOR-REF-FORMAT",
                "table ref",
                self.table_ref.as_str(),
            ),
        ] {
            if value.is_empty() || value.chars().any(char::is_control) {
                return Err(cursor_error(
                    code,
                    &format!("cursor {label} is empty or contains control characters"),
                ));
            }
        }
        if !is_durable_location(&self.metadata_location) {
            return Err(cursor_error(
                "LDB-ICEBERG-CURSOR-METADATA-LOCATION",
                "cursor metadata location is not safe for durable state",
            ));
        }
        if let Some(path) = self
            .reading
            .as_ref()
            .and_then(IcebergSnapshotReadV1::next_data_file)
        {
            validate_data_file_location(path)?;
        }
        Ok(())
    }

    pub(super) fn is_empty_table(&self) -> bool {
        self.origin == IcebergSourceCursorOriginV1::EmptyTable
    }
}

pub(super) fn durable_metadata_location(table: &Table) -> Result<&str, ConnectorError> {
    table
        .metadata_location()
        .filter(|location| !location.is_empty())
        .ok_or_else(|| {
            cursor_error(
                "LDB-ICEBERG-CURSOR-METADATA-LOCATION",
                "loaded table has no durable metadata location",
            )
        })
}

/// A data file path a position may name: durable state never holds credentials or control
/// characters.
pub(super) fn validate_data_file_location(path: &str) -> Result<(), ConnectorError> {
    if is_durable_location(path) {
        return Ok(());
    }
    Err(cursor_error(
        "LDB-ICEBERG-CURSOR-DATA-FILE",
        "data file path is not safe for durable state",
    ))
}

fn is_durable_location(location: &str) -> bool {
    !location.is_empty()
        && !location.chars().any(char::is_control)
        && !crate::security::value_contains_uri_secret(location, false)
}

pub(super) fn cursor_error(code: &str, detail: &str) -> ConnectorError {
    ConnectorError::ConfigurationError(format!("[{code}] {detail}"))
}

fn table_identifier(config: &IcebergSourceConfig) -> String {
    format!("{}.{}", config.catalog.namespace, config.catalog.table_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor() -> IcebergSourceCursorV1 {
        IcebergSourceCursorV1 {
            version: 1,
            catalog_identity: "0".repeat(64),
            table_uuid: "018f0f9d-7b2f-7a61-b72d-f4be1c7f43e1".into(),
            table_identifier: "ns.table".into(),
            table_ref: "main".into(),
            origin: IcebergSourceCursorOriginV1::Snapshot,
            snapshot_id: 42,
            sequence_number: 7,
            read_schema_id: 3,
            metadata_location: "s3://bucket/metadata/v7.json".into(),
            reading: None,
        }
    }

    fn unchecked_checkpoint(cursor: &IcebergSourceCursorV1) -> SourceCheckpoint {
        let mut checkpoint = SourceCheckpoint::new();
        checkpoint.set_offset(CURSOR_KEY, serde_json::to_string(cursor).unwrap());
        checkpoint.set_metadata("connector_type", "iceberg");
        checkpoint
    }

    #[test]
    fn checkpoint_round_trip_is_versioned() {
        let cursor = cursor();
        let checkpoint = cursor.to_checkpoint().unwrap();
        assert_eq!(
            IcebergSourceCursorV1::from_checkpoint(&checkpoint).unwrap(),
            cursor
        );
    }

    #[test]
    fn empty_table_position_is_explicit_and_version_compatible() {
        let regular = cursor();
        let regular_json = serde_json::to_value(&regular).unwrap();
        assert!(regular_json.get("origin").is_none());
        assert_eq!(
            IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&regular)).unwrap(),
            regular
        );

        let mut empty = cursor();
        empty.origin = IcebergSourceCursorOriginV1::EmptyTable;
        empty.snapshot_id = 0;
        empty.sequence_number = 0;
        assert_eq!(
            IcebergSourceCursorV1::from_checkpoint(&empty.to_checkpoint().unwrap()).unwrap(),
            empty
        );

        empty.snapshot_id = 1;
        let error = IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&empty))
            .expect_err("empty position must not conceal a snapshot");
        assert!(error
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-EMPTY-POSITION"));

        empty.snapshot_id = 0;
        empty.table_ref = "audit".into();
        let error = IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&empty))
            .expect_err("an empty cursor cannot invent a branch origin");
        assert!(error.to_string().contains("LDB-ICEBERG-CURSOR-EMPTY-REF"));
    }

    #[test]
    fn a_snapshot_read_round_trips_and_a_boundary_cursor_omits_it() {
        let boundary = serde_json::to_value(cursor()).unwrap();
        assert!(boundary.get("reading").is_none());
        let path = "s3://bucket/data/00001-a:b.parquet".to_string();
        for reading in [
            IcebergSnapshotReadV1::Bootstrap {
                next_data_file: None,
            },
            IcebergSnapshotReadV1::Bootstrap {
                next_data_file: Some(path.clone()),
            },
            IcebergSnapshotReadV1::Append {
                next_data_file: path,
            },
        ] {
            let inside = cursor().with_reading(Some(reading)).unwrap();
            assert_eq!(
                IcebergSourceCursorV1::from_checkpoint(&inside.to_checkpoint().unwrap()).unwrap(),
                inside
            );
        }

        let mut credentialed = cursor();
        credentialed.reading = Some(IcebergSnapshotReadV1::Append {
            next_data_file: "s3://user:do-not-echo@bucket/data/a.parquet".into(),
        });
        assert!(!format!("{credentialed:?}").contains("do-not-echo"));
        let message = credentialed.to_checkpoint().unwrap_err().to_string();
        assert!(
            message.contains("LDB-ICEBERG-CURSOR-DATA-FILE"),
            "{message}"
        );
        assert!(!message.contains("do-not-echo"));

        let mut empty = cursor();
        empty.origin = IcebergSourceCursorOriginV1::EmptyTable;
        empty.snapshot_id = 0;
        empty.sequence_number = 0;
        empty.reading = Some(IcebergSnapshotReadV1::Bootstrap {
            next_data_file: None,
        });
        assert!(empty
            .to_checkpoint()
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-EMPTY-POSITION"));
    }

    #[test]
    fn unknown_cursor_version_is_rejected() {
        let mut cursor = cursor();
        cursor.version = 2;
        let error = IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&cursor))
            .expect_err("future cursor version must fail closed");
        assert!(error.to_string().contains("LDB-ICEBERG-CURSOR-VERSION"));
    }

    #[test]
    fn cursor_shape_and_size_fail_closed_without_echoing_payloads() {
        let mut wrong_connector = cursor().to_checkpoint().unwrap();
        wrong_connector.set_metadata("connector_type", "kafka");
        assert!(IcebergSourceCursorV1::from_checkpoint(&wrong_connector)
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-CONNECTOR"));

        let mut oversized = SourceCheckpoint::new();
        oversized.set_metadata("connector_type", "iceberg");
        oversized.set_offset(CURSOR_KEY, "x".repeat(MAX_CURSOR_BYTES + 1));
        assert!(IcebergSourceCursorV1::from_checkpoint(&oversized)
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-SIZE"));

        let mut encoded = serde_json::to_value(cursor()).unwrap();
        encoded["oauth_client_secret=do-not-echo"] = serde_json::Value::Bool(true);
        let mut unknown = SourceCheckpoint::new();
        unknown.set_metadata("connector_type", "iceberg");
        unknown.set_offset(CURSOR_KEY, serde_json::to_string(&encoded).unwrap());
        let message = IcebergSourceCursorV1::from_checkpoint(&unknown)
            .unwrap_err()
            .to_string();
        assert!(message.contains("LDB-ICEBERG-CURSOR-DECODE"));
        assert!(!message.contains("do-not-echo"));
    }

    #[test]
    fn credential_bearing_metadata_location_is_never_durable_or_echoed() {
        let mut cursor = cursor();
        cursor.metadata_location = "s3://catalog-user:do-not-echo@bucket/metadata/v7.json".into();
        let debug = format!("{cursor:?}");
        assert!(!debug.contains("catalog-user"));
        assert!(!debug.contains("do-not-echo"));
        let message = cursor.to_checkpoint().unwrap_err().to_string();
        assert!(message.contains("LDB-ICEBERG-CURSOR-METADATA-LOCATION"));
        assert!(!message.contains("do-not-echo"));

        cursor.metadata_location.clear();
        assert!(cursor
            .to_checkpoint()
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-METADATA-LOCATION"));

        let message = IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&cursor))
            .unwrap_err()
            .to_string();
        assert!(message.contains("LDB-ICEBERG-CURSOR-METADATA-LOCATION"));
        assert!(!message.contains("do-not-echo"));
    }

    #[test]
    fn noncanonical_cursor_identities_are_rejected() {
        let mut invalid_catalog = cursor();
        invalid_catalog.catalog_identity = "A".repeat(64);
        assert!(
            IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&invalid_catalog))
                .unwrap_err()
                .to_string()
                .contains("LDB-ICEBERG-CURSOR-CATALOG-IDENTITY")
        );

        let mut invalid_uuid = cursor();
        invalid_uuid.table_uuid = uuid::Uuid::nil().to_string();
        assert!(
            IcebergSourceCursorV1::from_checkpoint(&unchecked_checkpoint(&invalid_uuid))
                .unwrap_err()
                .to_string()
                .contains("LDB-ICEBERG-CURSOR-TABLE-UUID-FORMAT")
        );
    }

    #[tokio::test]
    async fn table_uuid_and_ref_mismatches_are_rejected() {
        use crate::config::ConnectorConfig;
        use crate::lakehouse::iceberg::test_support::{append_rows, create_test_table};

        let fixture = create_test_table(false).await;
        let (table, _) = append_rows(&fixture, &fixture.table, 1, &[(1, Some("a"))]).await;
        let mut raw = ConnectorConfig::new("iceberg");
        raw.set("catalog.uri", fixture.config.catalog.catalog_uri.clone());
        raw.set(
            "catalog.warehouse",
            fixture.config.catalog.warehouse.clone(),
        );
        raw.set("namespace", "test");
        raw.set("table.name", "events");
        let config = IcebergSourceConfig::from_config(&raw).unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        let cursor = IcebergSourceCursorV1::from_snapshot(
            &config,
            &table,
            snapshot,
            table.metadata().current_schema_id(),
        )
        .unwrap();

        let mut wrong_uuid = cursor.clone();
        wrong_uuid.table_uuid = uuid::Uuid::now_v7().to_string();
        assert!(wrong_uuid
            .validate_binding(&config, &table)
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-TABLE-UUID"));

        let mut wrong_ref = cursor;
        wrong_ref.table_ref = "audit".into();
        assert!(wrong_ref
            .validate_binding(&config, &table)
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-REF"));

        let mut missing_schema = IcebergSourceCursorV1::from_snapshot(
            &config,
            &table,
            snapshot,
            table.metadata().current_schema_id(),
        )
        .unwrap();
        missing_schema.read_schema_id = i32::MAX;
        assert!(missing_schema
            .validate_binding(&config, &table)
            .unwrap_err()
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-SCHEMA-EXPIRED"));
    }

    #[tokio::test]
    async fn snapshot_cursor_requires_durable_metadata_location() {
        use crate::config::ConnectorConfig;
        use crate::lakehouse::iceberg::test_support::{append_rows, create_test_table};

        let fixture = create_test_table(false).await;
        let (table, _) = append_rows(&fixture, &fixture.table, 1, &[(1, Some("a"))]).await;
        let mut raw = ConnectorConfig::new("iceberg");
        raw.set("catalog.uri", fixture.config.catalog.catalog_uri.clone());
        raw.set(
            "catalog.warehouse",
            fixture.config.catalog.warehouse.clone(),
        );
        raw.set("namespace", "test");
        raw.set("table.name", "events");
        let config = IcebergSourceConfig::from_config(&raw).unwrap();
        let table_without_location = Table::builder()
            .identifier(table.identifier().clone())
            .metadata(table.metadata().clone())
            .file_io(table.file_io().clone())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap();
        let snapshot = table_without_location
            .metadata()
            .current_snapshot()
            .unwrap();
        let error = IcebergSourceCursorV1::from_snapshot(
            &config,
            &table_without_location,
            snapshot,
            table_without_location.metadata().current_schema_id(),
        )
        .unwrap_err();

        assert!(error
            .to_string()
            .contains("LDB-ICEBERG-CURSOR-METADATA-LOCATION"));

        let error = IcebergSourceCursorV1::from_empty_table(
            &config,
            &table_without_location,
            table_without_location.metadata().current_schema_id(),
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("LDB-ICEBERG-EMPTY-CURSOR-METADATA"));
    }
}
