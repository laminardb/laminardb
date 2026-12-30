//! Native schemas for sources and sinks that were committed without one.

use std::collections::HashMap;
use std::sync::Arc;

use laminar_connectors::config::ConnectorConfig;
use laminar_core::schema_binding::{SchemaBinding, SchemaDirection};
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, PutOptions};

use crate::connector_manager::{build_sink_config, SinkRegistration};
use crate::db::{LaminarDB, PreparedTopologyRestore};
use crate::error::DbError;

impl LaminarDB {
    /// Bind the sinks of a start to their pinned schemas. Only a sink that `installed` adds, which
    /// has written nothing yet, may pin one now.
    pub(super) async fn bind_startup_sink_schemas(
        &self,
        sinks: &mut HashMap<String, SinkRegistration>,
        installed: Option<&PreparedTopologyRestore>,
    ) -> Result<(), DbError> {
        let added = installed.map_or(&[][..], |image| &image.input.root().future_only_objects);
        for (name, sink) in sinks {
            if sink.connector_type.is_none() {
                continue;
            }
            let mut config = build_sink_config(sink, self.config.delivery_guarantee)?;
            if added.contains(name) {
                self.pin_native_schema(name, sink.catalog_generation, &mut config)
                    .await?;
            } else {
                self.bind_native_schema(name, sink.catalog_generation, &mut config)
                    .await?;
            }
            sink.schema_binding = config.schema_binding().cloned();
        }
        Ok(())
    }

    /// Resolve and pin the native schema of a source or sink that has never started and whose
    /// committed definition lacks one. The committed definition keeps its contents, and with them
    /// the pipeline identity of its checkpoints.
    pub(crate) async fn pin_native_schema(
        &self,
        name: &str,
        catalog_generation: u64,
        config: &mut ConnectorConfig,
    ) -> Result<(), DbError> {
        self.bind_native_schema(name, catalog_generation, config)
            .await?;
        let Some((store, path, committed)) =
            self.native_schema_object(name, catalog_generation, config)
        else {
            return Ok(());
        };
        let resolved = self
            .resolve_native_schema(name, config, committed)
            .await
            .map_err(|error| DbError::Connector(format!("resolve '{path}': {error}")))?;
        pin_binding(store.as_ref(), &path, &resolved).await?;
        self.bind_native_schema(name, catalog_generation, config)
            .await
    }

    /// Complete a schema with the one pinned at the first start. A source that has consumed input
    /// without a pinned schema is left as it is: decoding it with another schema is unsafe.
    pub(crate) async fn bind_native_schema(
        &self,
        name: &str,
        catalog_generation: u64,
        config: &mut ConnectorConfig,
    ) -> Result<(), DbError> {
        let Some((store, path, committed)) =
            self.native_schema_object(name, catalog_generation, config)
        else {
            return Ok(());
        };
        let Some(pinned) = read_binding(store.as_ref(), &path).await? else {
            return Ok(());
        };
        if committed.logical != pinned.logical {
            return Err(storage_error(
                &path,
                &"columns differ from the committed definition",
            ));
        }
        config.set_schema_binding(pinned)?;
        Ok(())
    }

    async fn resolve_native_schema(
        &self,
        name: &str,
        config: &ConnectorConfig,
        committed: &SchemaBinding,
    ) -> Result<SchemaBinding, DbError> {
        let logical = Arc::new(committed.logical.clone());
        if committed.direction == SchemaDirection::Source {
            return Ok(self
                .connector_registry
                .resolve_source_schema(config, Some(logical))
                .await?);
        }
        let resolved = self
            .connector_registry
            .resolve_sink_schema(config, logical)
            .await?;
        let mut sink = self.connector_registry.create_sink(config, None)?;
        crate::ddl::schema_resolution::prepare_writer(sink.as_mut(), name, config, resolved).await
    }

    /// Where the native schema of a source or sink committed without one is pinned, and the schema
    /// that was committed.
    fn native_schema_object<'c>(
        &self,
        name: &str,
        catalog_generation: u64,
        config: &'c ConnectorConfig,
    ) -> Option<(Arc<dyn ObjectStore>, Path, &'c SchemaBinding)> {
        let committed = config
            .schema_binding()
            .filter(|committed| committed.value.is_none())?;
        let registry = &self.connector_registry;
        let (directory, has_native_schema) = match committed.direction {
            SchemaDirection::Source => (
                "source-native-schemas",
                registry.source_has_native_schema(config),
            ),
            SchemaDirection::Sink => (
                "sink-native-schemas",
                registry.sink_has_native_schema(config),
            ),
        };
        if !has_native_schema {
            return None;
        }
        let path = Path::from_iter([
            "control",
            directory,
            "v1",
            &catalog_generation.to_string(),
            &format!("{name}.json"),
        ]);
        Some((self.cluster_checkpoint_object_store()?, path, committed))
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
    DbError::Checkpoint(format!("native schema '{path}': {error}"))
}

#[cfg(all(test, feature = "kafka"))]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use laminar_connectors::schema::resolution::{logical_binding, SchemaDirection, SchemaOrigin};
    use laminar_core::cluster::control::{ClusterController, InMemoryKv, LeaseDeadline};
    use laminar_core::state::NodeId;
    use wiremock::matchers::{any, method};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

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

    async fn accept_registration(registry: &MockServer, id: i32) {
        registry.reset().await;
        let registered = parking_lot::Mutex::new(serde_json::Value::Null);
        Mock::given(any())
            .respond_with(move |request: &Request| {
                let path = request.url.path();
                let body = if path.starts_with("/compatibility") {
                    serde_json::json!({"is_compatible": true})
                } else if request.method == "POST" {
                    let posted: serde_json::Value = request.body_json().unwrap();
                    *registered.lock() = posted["schema"].clone();
                    serde_json::json!({"id": id})
                } else {
                    serde_json::json!({"schema": *registered.lock(), "schemaType": "AVRO"})
                };
                ResponseTemplate::new(200).set_body_json(body)
            })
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

    /// A sink that a migration committed without the schema it encodes with.
    fn committed_sink(registry: &MockServer, auto_register: bool) -> ConnectorConfig {
        let mut config = ConnectorConfig::new("kafka");
        for (key, value) in [
            ("bootstrap.servers", "unused:9092"),
            ("topic", "trades"),
            ("format", "avro"),
            ("schema.registry.url", &registry.uri()),
            ("schema.registry.auto.register", &auto_register.to_string()),
        ] {
            config.set(key, value);
        }
        let output = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let binding = logical_binding(
            &config,
            SchemaDirection::Sink,
            SchemaOrigin::Query,
            &Arc::new(output),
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
        let error = first
            .pin_native_schema("trades", 4, &mut config)
            .await
            .unwrap_err();
        assert!(!error.requires_pipeline_halt(), "{error}");
        first
            .bind_native_schema("trades", 4, &mut config)
            .await
            .unwrap();
        assert_eq!(native_id(&config), None, "consumed input is not rebound");

        register_latest(&registry, 7, "id").await;
        first
            .pin_native_schema("trades", 4, &mut config)
            .await
            .unwrap();
        assert_eq!(native_id(&config), Some("7"));

        register_latest(&registry, 8, "id").await;
        let mut raced = committed_source(&registry);
        second
            .pin_native_schema("trades", 4, &mut raced)
            .await
            .unwrap();
        assert_eq!(native_id(&raced), Some("7"));
        let mut restarted = committed_source(&registry);
        second
            .bind_native_schema("trades", 4, &mut restarted)
            .await
            .unwrap();
        assert_eq!(native_id(&restarted), Some("7"));
    }

    #[tokio::test]
    async fn a_sink_committed_without_its_schema_starts_with_one_on_every_node() {
        let registry = MockServer::start().await;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let (first, second) = (cluster_node(1, &store).await, cluster_node(2, &store).await);

        for (id, node) in [(7, &first), (8, &second)] {
            register_latest(&registry, id, "id").await;
            let mut config = committed_sink(&registry, false);
            node.pin_native_schema("trades", 4, &mut config)
                .await
                .unwrap();
            assert_eq!(native_id(&config), Some("7"));
        }

        accept_registration(&registry, 9).await;
        let mut config = committed_sink(&registry, true);
        first
            .pin_native_schema("orders", 4, &mut config)
            .await
            .unwrap();
        assert_eq!(native_id(&config), Some("9"));
    }
}
