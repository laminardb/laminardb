//! Sealed start: the cursor a source added to a running cluster starts from. It is resolved once
//! when the topology change is sealed and validated again before the source is installed.

use crate::checkpoint::SourceCheckpoint;
use crate::connector::DeliveryGuarantee;

use super::super::config::SnapshotMode;
use super::super::schema_metadata;
use super::admission::{admit_deployment_for_delivery, source_database, stream_servers};
use super::checkpoint::encode_checkpoint;
use super::lifecycle::restored_start;
use super::reader::{fresh_stream_anchor, open_bootstrap_cursor, verify_mongodb_admission};
use super::{
    observe_mongodb_admission, parse_mongodb_checkpoint, ConnectorError, EmittedPosition,
    MongoCheckpointPosition, MongoDbSourceConfig, ParsedMongoCheckpoint, ReaderStart,
    StreamPosition, READER_STARTUP_TIMEOUT,
};

/// A new start is resolved while a topology change is planned or sealed, within that step's
/// deadline. Outlasting the metadata client's server selection lets an unreachable server's reason
/// arrive before either limit.
const RESOLUTION_TIMEOUT: std::time::Duration =
    schema_metadata::SERVER_SELECTION_TIMEOUT.saturating_add(std::time::Duration::from_secs(5));

/// Only the change stream starts sealed: an initial copy has no boundary to seal.
pub(super) fn require(config: &MongoDbSourceConfig) -> Result<(), ConnectorError> {
    if config.snapshot_mode == SnapshotMode::Never {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(
        "a MongoDB CDC source added to a running cluster needs snapshot.mode=never; one that copies its collection has to be there when the cluster first starts".into(),
    ))
}

/// Resolve a new sealed start, or validate `sealed`. Either way the collection and deployment
/// identity are bound and an empty change stream is opened at the position, so a recreated
/// collection, a token the oplog no longer holds or a deployment without `delivery` fails here.
/// Nothing is read, and no cursor stays open.
pub(super) async fn inspect(
    config: &MongoDbSourceConfig,
    delivery: DeliveryGuarantee,
    sealed: Option<&SourceCheckpoint>,
) -> Result<SourceCheckpoint, ConnectorError> {
    require(config)?;
    let sealed = sealed
        .map(|checkpoint| parse_mongodb_checkpoint(checkpoint, config))
        .transpose()?;
    let limit = if sealed.is_none() {
        RESOLUTION_TIMEOUT
    } else {
        READER_STARTUP_TIMEOUT
    };
    tokio::time::timeout(limit, probe(config, delivery, sealed))
        .await
        .map_err(|_| {
            ConnectorError::ConnectionFailed(format!(
                "MongoDB CDC sealed start inspection exceeded {limit:?}"
            ))
        })?
}

async fn probe(
    config: &MongoDbSourceConfig,
    delivery: DeliveryGuarantee,
    sealed: Option<ParsedMongoCheckpoint>,
) -> Result<SourceCheckpoint, ConnectorError> {
    // Validation after the cut keeps the reader's own client and limits.
    let db = match sealed {
        None => schema_metadata::client(&config.connection_uri)
            .await?
            .database(&config.database),
        Some(_) => source_database(config, delivery).await?,
    };
    let observation = observe_mongodb_admission(&db, &config.database, &config.collection).await?;
    let (collection_uuid, deployment) = match &sealed {
        Some(sealed) => (sealed.collection_uuid, sealed.deployment_identity.clone()),
        None => (
            observation.collection.collection_uuid,
            observation.deployment.identity.clone(),
        ),
    };
    verify_mongodb_admission(config, &deployment, collection_uuid, &observation)?;
    admit_deployment_for_delivery(delivery, &observation.deployment)?;
    let servers = stream_servers(delivery, &deployment);
    let Some(sealed) = sealed else {
        let cursor = open_bootstrap_cursor(&db, config, None, servers).await?;
        let (_, token) = fresh_stream_anchor(&cursor)?;
        let emitted = EmittedPosition {
            position: MongoCheckpointPosition::Stream(StreamPosition::ResumeAfter(token)),
            next_sequence: 0,
        };
        return Ok(encode_checkpoint(
            config,
            collection_uuid,
            &deployment,
            &emitted,
        ));
    };
    let ReaderStart::Stream(position) = restored_start(&sealed)? else {
        return Err(ConnectorError::Internal(
            "a sealed MongoDB CDC start holds snapshot progress".into(),
        ));
    };
    open_bootstrap_cursor(&db, config, Some(&position), servers).await?;
    Ok(encode_checkpoint(
        config,
        collection_uuid,
        &deployment,
        &sealed.emitted,
    ))
}
