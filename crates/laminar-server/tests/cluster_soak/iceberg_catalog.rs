//! The Iceberg REST catalog and the S3 warehouse of the soaks that read or write an Iceberg table.
//!
//! Defaults target `tests/docker/iceberg-compose.yml`. `LAMINAR_SOAK_ICEBERG_CATALOG_URI`,
//! `LAMINAR_SOAK_ICEBERG_S3_ENDPOINT`, `LAMINAR_SOAK_ICEBERG_S3_BUCKET` and
//! `LAMINAR_SOAK_ICEBERG_S3_ACCESS_KEY` override them; nodes read the S3 secret from
//! `LAMINAR_SOAK_ICEBERG_S3_SECRET_KEY`, which must be set.

use std::time::Duration;

use object_store::aws::{AmazonS3, AmazonS3Builder};

use super::iceberg_table::{self, TableMetadata};

const SECRET_ENV: &str = "LAMINAR_SOAK_ICEBERG_S3_SECRET_KEY";
const NAMESPACE: &str = "laminardb_soak";
const REGION: &str = "us-east-1";

#[derive(Clone)]
pub(super) struct IcebergCatalog {
    uri: String,
    s3_endpoint: String,
    pub bucket: String,
    access_key: String,
    client: reqwest::Client,
}

impl IcebergCatalog {
    pub fn from_environment() -> Self {
        let setting =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_owned());
        assert!(!secret().is_empty(), "{SECRET_ENV} must not be empty");
        Self {
            uri: setting("LAMINAR_SOAK_ICEBERG_CATALOG_URI", "http://127.0.0.1:8181"),
            s3_endpoint: setting("LAMINAR_SOAK_ICEBERG_S3_ENDPOINT", "http://127.0.0.1:9000"),
            bucket: setting("LAMINAR_SOAK_ICEBERG_S3_BUCKET", "warehouse"),
            access_key: setting("LAMINAR_SOAK_ICEBERG_S3_ACCESS_KEY", "minioadmin"),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
                .build()
                .expect("Iceberg catalog HTTP client"),
        }
    }

    /// The connector properties that name `table`, with the S3 `secret`.
    pub fn properties(&self, table: &str, secret: &str) -> Vec<(&'static str, String)> {
        vec![
            ("catalog.type", "rest".into()),
            ("catalog.uri", self.uri.clone()),
            ("catalog.warehouse", format!("s3://{}/wh", self.bucket)),
            ("storage.type", "s3".into()),
            ("storage.endpoint", self.s3_endpoint.clone()),
            ("storage.region", REGION.into()),
            ("storage.path_style", "true".into()),
            ("storage.property.s3.access-key-id", self.access_key.clone()),
            ("storage.property.s3.secret-access-key", secret.into()),
            ("namespace", NAMESPACE.into()),
            ("table.name", table.into()),
        ]
    }

    /// The [properties](Self::properties) in a node's configuration, where the secret is a
    /// reference that the node resolves.
    pub fn node_properties(&self, table: &str) -> String {
        self.properties(table, &format!("$${{{SECRET_ENV}}}"))
            .into_iter()
            .map(|(key, value)| format!("\"{key}\" = \"{value}\"\n"))
            .collect()
    }

    /// Create `table` with the columns `fields`.
    pub async fn create_table(&self, table: &str, fields: serde_json::Value) {
        iceberg_table::create_table(
            &self.client,
            &self.uri,
            |request| request,
            NAMESPACE,
            table,
            fields,
        )
        .await;
    }

    pub async fn load_table(&self, table: &str) -> Result<TableMetadata, String> {
        iceberg_table::load_table(self.client.get(format!(
            "{}/v1/namespaces/{NAMESPACE}/tables/{table}",
            self.uri
        )))
        .await
    }

    /// The bucket that holds the tables' data files.
    pub fn warehouse(&self) -> AmazonS3 {
        AmazonS3Builder::new()
            .with_access_key_id(&self.access_key)
            .with_secret_access_key(secret())
            .with_endpoint(&self.s3_endpoint)
            .with_allow_http(true)
            .with_bucket_name(&self.bucket)
            .with_region(REGION)
            .build()
            .expect("build the Iceberg data-file reader")
    }
}

pub(super) fn secret() -> String {
    std::env::var(SECRET_ENV)
        .unwrap_or_else(|_| panic!("{SECRET_ENV} must be set for the Iceberg soaks"))
}
