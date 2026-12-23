//! An Iceberg table that a pipeline's sink writes, on the REST catalog and S3 of
//! `tests/docker/iceberg-compose.yml`.

use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use arrow::array::RecordBatch;
use futures_util::TryStreamExt;
use laminar_connectors::config::ConnectorConfig;
use laminar_connectors::lakehouse::{iceberg_config::IcebergSinkConfig, iceberg_io};

/// The S3 secret, which durable DDL may name only as a variable.
pub const S3_SECRET: &str = "minioadmin";

/// Whether the REST catalog answers, which it must when `LAMINAR_REQUIRE_ICEBERG` is set.
pub fn catalog_is_reachable() -> bool {
    let catalog = SocketAddr::from(([127, 0, 0, 1], 8181));
    let reachable = TcpStream::connect_timeout(&catalog, Duration::from_secs(2)).is_ok();
    assert!(
        reachable || std::env::var_os("LAMINAR_REQUIRE_ICEBERG").is_none(),
        "the Iceberg fixture (tests/docker/iceberg-compose.yml) is required"
    );
    if !reachable {
        eprintln!("skipping: Iceberg REST catalog is not reachable on {catalog}");
    }
    reachable
}

fn options(table: &str, secret: &str) -> Vec<(&'static str, String)> {
    [
        ("catalog.uri", "http://localhost:8181"),
        ("warehouse", "s3://warehouse/wh"),
        ("storage.type", "s3"),
        ("namespace", "laminar_sink_tests"),
        ("auto.create", "true"),
        ("storage.endpoint", "http://localhost:9000"),
        ("storage.region", "us-east-1"),
        ("storage.path_style", "true"),
        ("storage.property.s3.access-key-id", "minioadmin"),
        ("table.name", table),
        ("storage.property.s3.secret-access-key", secret),
    ]
    .into_iter()
    .map(|(key, value)| (key, value.to_string()))
    .collect()
}

/// The options of a sink that creates and appends to `table`, naming the S3 secret by
/// `secret_variable`, a config or environment variable.
pub fn sink_options(table: &str, secret_variable: &str) -> String {
    options(table, &format!("${{{secret_variable}}}"))
        .iter()
        .map(|(key, value)| format!("'{key}' = '{value}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Every committed row of `table`; empty until the sink created it.
pub async fn read_table(table: &str) -> Vec<RecordBatch> {
    let mut config = ConnectorConfig::new("iceberg");
    for (key, value) in options(table, S3_SECRET) {
        config.set(key, value);
    }
    let config = IcebergSinkConfig::from_config(&config).expect("sink config");
    let catalog = iceberg_io::build_catalog(&config.catalog, &config.storage)
        .await
        .expect("catalog");
    let Ok(table) = iceberg_io::load_table(
        catalog.as_ref(),
        &config.catalog.namespace,
        &config.catalog.table_name,
    )
    .await
    else {
        return Vec::new();
    };
    table
        .scan()
        .build()
        .expect("plan the table scan")
        .to_arrow()
        .await
        .expect("open the table scan")
        .try_collect()
        .await
        .expect("read the table")
}
