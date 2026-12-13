//! Tables whose loads can be told apart. A `snapshot-rows` table loads one row, `id = 1`, whose
//! `tier` is the number of times the table has loaded, counted in the file its `loads` option
//! names, so the count survives a killed process. A `keyed-rows` lookup table is read on demand
//! and answers every key with `tier` [`ON_DEMAND_TIER`].

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use laminar_connectors::config::{ConnectorConfig, ConnectorInfo};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::reference::MockReferenceTableSource;
use laminar_connectors::registry::{ConnectorRegistry, LookupSourceFactory};
use laminar_connectors::schema::resolution::SchemaCapabilities;
use laminar_core::lookup::predicate::Predicate;
use laminar_core::lookup::source::{ColumnId, LookupError, LookupSourceDyn};

const SNAPSHOT_ROWS: &str = "snapshot-rows";
const KEYED_ROWS: &str = "keyed-rows";
/// The `tier` an on-demand `keyed-rows` table answers every key with.
pub const ON_DEMAND_TIER: i64 = 100;

const COLUMNS: &str = "id BIGINT NOT NULL, tier BIGINT NOT NULL";

/// `CREATE LOOKUP TABLE name`, loaded whole from `snapshot-rows`, counting its loads in `loads`.
pub fn lookup_table(name: &str, loads: &Path) -> String {
    format!(
        "CREATE LOOKUP TABLE {name} ({COLUMNS}, PRIMARY KEY (id)) \
         WITH ('connector' = '{SNAPSHOT_ROWS}', 'loads' = '{}')",
        loads.display()
    )
}

/// `CREATE TABLE name`, a reference table loaded from `snapshot-rows`, counting its loads in
/// `loads`.
pub fn reference_table(name: &str, loads: &Path) -> String {
    format!(
        "CREATE TABLE {name} (id BIGINT PRIMARY KEY, tier BIGINT NOT NULL) \
         WITH (connector = '{SNAPSHOT_ROWS}', loads = '{}')",
        loads.display()
    )
}

/// `CREATE LOOKUP TABLE name`, read on demand from `keyed-rows`.
pub fn on_demand_table(name: &str) -> String {
    format!(
        "CREATE LOOKUP TABLE {name} ({COLUMNS}, PRIMARY KEY (id)) \
         WITH ('connector' = '{KEYED_ROWS}', 'strategy' = 'on-demand')"
    )
}

/// How many times the table counting in `loads` has loaded.
pub fn loads(loads: &Path) -> i64 {
    std::fs::read_to_string(loads).map_or(0, |count| count.parse().expect("a load count"))
}

pub fn register(registry: &ConnectorRegistry) -> Result<(), ConnectorError> {
    registry.register_table_source(
        SNAPSHOT_ROWS,
        info(SNAPSHOT_ROWS),
        // A table builds its source only to load it.
        Arc::new(|config, _| {
            let loads_file = Path::new(config.get("loads").ok_or_else(|| {
                ConnectorError::ConfigurationError("'loads' names the load count file".into())
            })?);
            let load = loads(loads_file) + 1;
            let pending = loads_file.with_extension("pending");
            std::fs::write(&pending, load.to_string())
                .and_then(|()| std::fs::rename(&pending, loads_file))
                .map_err(|error| ConnectorError::ReadError(format!("load count: {error}")))?;
            Ok(Box::new(MockReferenceTableSource::new(vec![row(load)])))
        }),
    )?;
    // A lookup table resolves its fields through a lookup factory; a whole table loads through
    // its table source.
    registry.register_lookup_source(SNAPSHOT_ROWS, info(SNAPSHOT_ROWS), Arc::new(LoadedWhole))?;
    registry.register_lookup_source(KEYED_ROWS, info(KEYED_ROWS), Arc::new(KeyedRows))
}

fn info(name: &str) -> ConnectorInfo {
    ConnectorInfo {
        schema_capabilities: SchemaCapabilities::declared(false),
        name: name.into(),
        display_name: name.into(),
        version: "1".into(),
        is_source: true,
        is_sink: false,
        config_keys: Vec::new(),
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tier", DataType::Int64, false),
    ]))
}

fn row(tier: i64) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![tier])),
        ],
    )
    .expect("a table row")
}

struct LoadedWhole;

#[async_trait::async_trait]
impl LookupSourceFactory for LoadedWhole {
    async fn build(
        &self,
        _config: ConnectorConfig,
        _declared_schema: Option<SchemaRef>,
    ) -> Result<Arc<dyn LookupSourceDyn>, ConnectorError> {
        Err(ConnectorError::ConfigurationError(
            "a snapshot-rows table loads whole".into(),
        ))
    }
}

struct KeyedRows;

#[async_trait::async_trait]
impl LookupSourceFactory for KeyedRows {
    async fn build(
        &self,
        _config: ConnectorConfig,
        _declared_schema: Option<SchemaRef>,
    ) -> Result<Arc<dyn LookupSourceDyn>, ConnectorError> {
        Ok(Arc::new(KeyedRows))
    }
}

#[async_trait::async_trait]
impl LookupSourceDyn for KeyedRows {
    async fn query_batch(
        &self,
        keys: &[&[u8]],
        _predicates: &[Predicate],
        projection: &[ColumnId],
    ) -> Result<Vec<Option<RecordBatch>>, LookupError> {
        let columns = projection
            .iter()
            .map(|&column| column as usize)
            .collect::<Vec<_>>();
        let answer = if columns.is_empty() {
            row(ON_DEMAND_TIER)
        } else {
            row(ON_DEMAND_TIER)
                .project(&columns)
                .map_err(|error| LookupError::Internal(error.to_string()))?
        };
        Ok(vec![Some(answer); keys.len()])
    }

    fn schema(&self) -> SchemaRef {
        schema()
    }
}
