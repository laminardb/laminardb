//! Native schemas for sources that were committed without one.

use std::sync::Arc;

use laminar_connectors::config::ConnectorConfig;
use laminar_core::schema_binding::SchemaBinding;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};

use crate::db::LaminarDB;
use crate::error::DbError;

impl LaminarDB {
    /// Resolve and pin the native schema of a source that has never started and whose committed
    /// definition lacks one. Releases up to 0.45.1 committed sources added to a running cluster that
    /// way. The committed definition keeps its contents, and with them the pipeline identity of its
    /// checkpoints.
    pub(crate) async fn pin_native_schema(
        &self,
        catalog_generation: u64,
        config: &mut ConnectorConfig,
    ) -> Result<(), DbError> {
        self.bind_native_schema(catalog_generation, config).await?;
        let Some((store, path)) = self.native_schema_object(catalog_generation, config) else {
            return Ok(());
        };
        let declared = config
            .schema_binding()
            .map(|committed| Arc::new(committed.logical.clone()));
        let resolved = self
            .connector_registry
            .resolve_source_schema(config, declared)
            .await
            .map_err(|error| DbError::Connector(format!("resolve '{path}': {error}")))?;
        pin_binding(store.as_ref(), &path, &resolved).await?;
        self.bind_native_schema(catalog_generation, config).await
    }

    /// Complete a source's schema with the one pinned at its first start. A source that has consumed
    /// input without a pinned schema is left as it is: decoding it with another schema is unsafe.
    pub(crate) async fn bind_native_schema(
        &self,
        catalog_generation: u64,
        config: &mut ConnectorConfig,
    ) -> Result<(), DbError> {
        let Some((store, path)) = self.native_schema_object(catalog_generation, config) else {
            return Ok(());
        };
        let Some(pinned) = read_binding(store.as_ref(), &path).await? else {
            return Ok(());
        };
        if config.schema_binding().map(|committed| &committed.logical) != Some(&pinned.logical) {
            return Err(storage_error(
                &path,
                &"columns differ from the committed definition",
            ));
        }
        config.set_schema_binding(pinned)?;
        Ok(())
    }

    /// Where the native schema of a source committed without one is pinned.
    fn native_schema_object(
        &self,
        catalog_generation: u64,
        config: &ConnectorConfig,
    ) -> Option<(Arc<dyn ObjectStore>, Path)> {
        let committed = config.schema_binding()?;
        if committed.value.is_some() || !self.connector_registry.source_has_native_schema(config) {
            return None;
        }
        let path = Path::from_iter([
            "control",
            "source-native-schemas",
            "v1",
            &catalog_generation.to_string(),
            &format!("{}.json", config.get("laminar.source.name")?),
        ]);
        Some((self.cluster_checkpoint_object_store()?, path))
    }
}

async fn read_binding(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<Option<SchemaBinding>, DbError> {
    let object = match store.get(path).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(error) => return Err(storage_error(path, &error)),
    };
    let bytes = object
        .bytes()
        .await
        .map_err(|error| storage_error(path, &error))?;
    SchemaBinding::decode(&bytes)
        .map(Some)
        .map_err(|error| storage_error(path, &error))
}

/// Another node may pin its own resolution first, and a failed response may still have been
/// applied, so only the stored schema counts.
async fn pin_binding(
    store: &dyn ObjectStore,
    path: &Path,
    resolved: &SchemaBinding,
) -> Result<(), DbError> {
    let bytes = resolved
        .canonical_bytes()
        .map_err(|error| storage_error(path, &error))?;
    let create = PutOptions {
        mode: PutMode::Create,
        ..PutOptions::default()
    };
    match store.put_opts(path, bytes.into(), create).await {
        Ok(_)
        | Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => Ok(()),
        Err(error) => Err(storage_error(path, &error)),
    }
}

fn storage_error(path: &Path, error: &dyn std::fmt::Display) -> DbError {
    DbError::Checkpoint(format!("source schema '{path}': {error}"))
}

#[cfg(all(test, feature = "kafka"))]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use laminar_connectors::schema::resolution::{logical_binding, SchemaDirection, SchemaOrigin};
    use laminar_core::cluster::control::{ClusterController, InMemoryKv, LeaseDeadline};
    use laminar_core::state::NodeId;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

    use super::*;

    async fn cluster_node(id: u64, store: &Arc<dyn ObjectStore>) -> Arc<LaminarDB> {
        let node = NodeId(id);
        let (_, members) = tokio::sync::watch::channel(Vec::new());
        let controller =
            ClusterController::new(node, Arc::new(InMemoryKv::new(node)), None, members);
        let lease = LeaseDeadline::live_for(std::time::Duration::from_secs(60));
        controller
            .set_process_lease_deadline(Arc::new(lease))
            .unwrap();
        LaminarDB::builder()
            .cluster_controller(Arc::new(controller))
            .cluster_checkpoint_object_store(Arc::clone(store))
            .build()
            .await
            .unwrap()
    }

    async fn register_latest(registry: &MockServer, id: i32, column: &str) {
        registry.reset().await;
        let schema = format!(
            r#"{{"type":"record","name":"Trade","fields":[{{"name":"{column}","type":"long"}}]}}"#
        );
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": id, "version": id, "schema": schema, "schemaType": "AVRO"
            })))
            .mount(registry)
            .await;
    }

    /// The committed definition has the declared columns and no native schema.
    fn committed_source(registry: &MockServer) -> ConnectorConfig {
        let mut config = ConnectorConfig::new("kafka");
        for (key, value) in [
            ("bootstrap.servers", "unused:9092"),
            ("group.id", "trades"),
            ("topic", "trades"),
            ("format", "avro"),
            ("laminar.source.name", "trades"),
            ("schema.registry.url", &registry.uri()),
        ] {
            config.set(key, value);
        }
        let declared = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let binding = logical_binding(
            &config,
            SchemaDirection::Source,
            SchemaOrigin::Explicit,
            &Arc::new(declared),
        );
        config.set_schema_binding(binding.unwrap()).unwrap();
        config
    }

    fn native_id(config: &ConnectorConfig) -> Option<&str> {
        let native = config.schema_binding()?.value.as_ref()?;
        native.identity.get("id").map(String::as_str)
    }

    #[tokio::test]
    async fn every_start_decodes_with_the_schema_of_the_first() {
        let registry = MockServer::start().await;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (first, second) = (cluster_node(1, &store).await, cluster_node(2, &store).await);

        register_latest(&registry, 6, "other").await;
        let mut config = committed_source(&registry);
        let error = first.pin_native_schema(4, &mut config).await.unwrap_err();
        assert!(!error.requires_pipeline_halt(), "{error}");
        first.bind_native_schema(4, &mut config).await.unwrap();
        assert_eq!(native_id(&config), None, "consumed input is not rebound");

        register_latest(&registry, 7, "id").await;
        first.pin_native_schema(4, &mut config).await.unwrap();
        assert_eq!(native_id(&config), Some("7"));

        register_latest(&registry, 8, "id").await;
        let mut raced = committed_source(&registry);
        second.pin_native_schema(4, &mut raced).await.unwrap();
        assert_eq!(native_id(&raced), Some("7"));
        let mut restarted = committed_source(&registry);
        second.bind_native_schema(4, &mut restarted).await.unwrap();
        assert_eq!(native_id(&restarted), Some("7"));
    }
}
