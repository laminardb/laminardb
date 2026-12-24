//! History or projected document schema bound with pre-consumption collection and deployment identity.

use arrow_schema::SchemaRef;
use std::collections::BTreeMap;

use super::super::config::SourceOutputMode;
use super::{checkpoint, MongoDbSourceConfig, MongoDeploymentIdentity};
use crate::config::ConnectorConfig;
use crate::error::ConnectorError;
use crate::schema::resolution::{
    bind_external, fixed_binding, logical_binding, NativeSchema, SchemaBinding, SchemaDirection,
    SchemaOrigin,
};

pub(super) async fn resolve(
    config: &ConnectorConfig,
    explicit: Option<SchemaRef>,
) -> Result<SchemaBinding, ConnectorError> {
    let parsed = MongoDbSourceConfig::from_config(config)?;
    let mut binding = match parsed.output_mode {
        SourceOutputMode::History => {
            fixed_binding(config, explicit, &super::mongodb_history_schema())?
        }
        SourceOutputMode::Document | SourceOutputMode::Changelog | SourceOutputMode::Insert => {
            let projection = super::lifecycle::document_projection(&parsed, config, explicit)?
                .ok_or_else(|| {
                    ConnectorError::Internal("document projection is required".into())
                })?;
            let mut binding = logical_binding(
                config,
                SchemaDirection::Source,
                SchemaOrigin::Explicit,
                projection.schema(),
            )?;
            bind_external(&mut binding, projection.schema())?;
            binding
        }
    };
    #[cfg(feature = "mongodb-cdc")]
    {
        let database = crate::mongodb::schema_metadata::client(&parsed.connection_uri)
            .await?
            .database(&parsed.database);
        let observation = super::admission::observe_mongodb_admission(
            &database,
            &parsed.database,
            &parsed.collection,
        )
        .await?;
        binding.value = Some(NativeSchema {
            format: "mongodb_change_stream".into(),
            identity: BTreeMap::from([
                (
                    "collection_uuid".into(),
                    observation
                        .collection
                        .collection_uuid
                        .hyphenated()
                        .to_string(),
                ),
                (
                    "deployment".into(),
                    observation.deployment.identity.encode(),
                ),
                ("database".into(), parsed.database),
                ("collection".into(), parsed.collection),
            ]),
            definition: serde_json::json!({
                "output": parsed.output_mode.to_string(),
                "history_version": super::MONGODB_HISTORY_VERSION,
                "post_images_enabled": observation.collection.post_images_enabled,
            }),
            references: Vec::new(),
        });
        Ok(binding)
    }
    #[cfg(not(feature = "mongodb-cdc"))]
    {
        let _ = (parsed, binding);
        Err(ConnectorError::FeatureUnsupported(
            "MongoDB collection schema identity requires the mongodb-cdc feature".into(),
        ))
    }
}

pub(super) fn committed_identity(
    binding: Option<&SchemaBinding>,
) -> Result<Option<(uuid::Uuid, MongoDeploymentIdentity)>, ConnectorError> {
    let Some(binding) = binding else {
        return Ok(None);
    };
    let native = binding.value.as_ref().ok_or_else(|| {
        ConnectorError::SchemaMismatch(
            "committed MongoDB CDC binding lacks collection identity; migrate the legacy catalog before activation".into(),
        )
    })?;
    if native.format != "mongodb_change_stream" {
        return Err(ConnectorError::SchemaMismatch(
            "MongoDB reader has a different native protocol".into(),
        ));
    }
    let collection = native.identity.get("collection_uuid").ok_or_else(|| {
        ConnectorError::SchemaMismatch("MongoDB contract has no collection UUID".into())
    })?;
    let deployment = native.identity.get("deployment").ok_or_else(|| {
        ConnectorError::SchemaMismatch("MongoDB contract has no deployment identity".into())
    })?;
    Ok(Some((
        checkpoint::parse_collection_uuid(collection)?,
        checkpoint::parse_deployment_identity(deployment)?,
    )))
}
