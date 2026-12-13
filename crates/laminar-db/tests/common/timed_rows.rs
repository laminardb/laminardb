//! `timed-rows`: a replayable source of rows timed by their sequence number. It emits
//! `rows.per.second` rows each second, and row `seq` has key `id = 1` and event time
//! `seq / rows.per.second` seconds, so its event time keeps pace with the wall clock. With
//! `'mode' = 'upsert'` it delivers them as keyed upserts.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::{ConfigKeySpec, ConnectorConfig, ConnectorInfo};
use laminar_connectors::connector::{
    SourceBatch, SourceConnector, SourceConsistency, SourceContract, SourceInputMode,
    SourcePosition, SourceRowPositionCapability, SourceRowPositions, SourceStart, SourceTopology,
};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::registry::ConnectorRegistry;
use laminar_connectors::schema::resolution::SchemaCapabilities;

const CONNECTOR: &str = "timed-rows";

/// How a `timed-rows` source delivers its rows.
#[derive(Clone, Copy)]
pub enum InputMode {
    Append,
    Upsert,
}

/// `CREATE SOURCE name` over timed rows, watermarked on `ts`, with an optional `primary_key`.
pub fn source(
    name: &str,
    rows_per_second: u32,
    primary_key: Option<&str>,
    input_mode: InputMode,
) -> String {
    let key = primary_key.map_or(String::new(), |key| format!("PRIMARY KEY ({key}), "));
    let mode = match input_mode {
        InputMode::Append => "append",
        InputMode::Upsert => "upsert",
    };
    format!(
        "CREATE SOURCE {name} (seq BIGINT NOT NULL, id BIGINT NOT NULL, ts TIMESTAMP NOT NULL, \
         {key}WATERMARK FOR ts AS ts) FROM \"{CONNECTOR}\" \
         ('rows.per.second' = '{rows_per_second}', 'mode' = '{mode}')"
    )
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]))
}

pub fn register(registry: &ConnectorRegistry) -> Result<(), ConnectorError> {
    registry.register_source(
        CONNECTOR,
        ConnectorInfo {
            schema_capabilities: SchemaCapabilities::declared(false),
            name: CONNECTOR.into(),
            display_name: "Timed rows".into(),
            version: "1".into(),
            is_source: true,
            is_sink: false,
            config_keys: vec![
                ConfigKeySpec::required("rows.per.second", "Rows emitted each second"),
                ConfigKeySpec::required("mode", "append or upsert"),
            ],
        },
        Arc::new(|_| Ok(Box::new(TimedRows::default()))),
    )
}

fn input_mode(config: &ConnectorConfig) -> Result<SourceInputMode, ConnectorError> {
    match config.require("mode")? {
        "append" => Ok(SourceInputMode::AppendOnly),
        "upsert" => Ok(SourceInputMode::KeyedUpsert),
        mode => Err(ConnectorError::ConfigurationError(format!(
            "timed-rows mode must be 'append' or 'upsert', found '{mode}'"
        ))),
    }
}

#[derive(Default)]
struct TimedRows {
    channel: Vec<u8>,
    rows_per_second: u64,
    next_seq: u64,
    paced_from: Option<(Instant, u64)>,
}

impl TimedRows {
    fn batch(&self, sequences: &[u64]) -> Result<SourceBatch, ConnectorError> {
        let micros_per_row = 1_000_000 / self.rows_per_second as i64;
        let seqs = sequences.iter().map(|&seq| seq as i64);
        let records = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(seqs.clone())),
                Arc::new(Int64Array::from(vec![1; sequences.len()])),
                Arc::new(TimestampMicrosecondArray::from_iter_values(
                    seqs.map(|seq| seq * micros_per_row),
                )),
            ],
        )
        .map_err(|error| ConnectorError::ReadError(error.to_string()))?;
        let positions = SourceRowPositions::of_sequences(&self.channel, sequences)?;
        SourceBatch::positioned(records, positions)
    }
}

#[async_trait::async_trait]
impl SourceConnector for TimedRows {
    fn contract(&self, config: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        Ok(SourceContract::new(
            SourceConsistency::Replayable,
            SourceTopology::Singleton,
            input_mode(config)?,
        )
        .with_row_positions(SourceRowPositionCapability::OrderedDeterministic))
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        let (config, position, _) = request.into_parts();
        input_mode(&config)?;
        if config
            .arrow_schema()
            .is_some_and(|declared| declared != schema())
        {
            return Err(ConnectorError::SchemaMismatch(
                "timed-rows sources declare seq, id and ts".into(),
            ));
        }
        self.channel = config.require("laminar.source.name")?.as_bytes().to_vec();
        self.rows_per_second = config.require_parsed("rows.per.second")?;
        self.next_seq = match position {
            SourcePosition::Resume { checkpoint, .. } => checkpoint
                .get_offset("seq")
                .and_then(|seq| seq.parse().ok())
                .ok_or_else(|| {
                    ConnectorError::ConfigurationError("timed-rows checkpoint has no seq".into())
                })?,
            _ => 0,
        };
        self.paced_from = None;
        Ok(())
    }

    async fn poll_batch(
        &mut self,
        max_records: usize,
    ) -> Result<Option<SourceBatch>, ConnectorError> {
        let (started, first) = *self
            .paced_from
            .get_or_insert_with(|| (Instant::now(), self.next_seq));
        let due = first + (started.elapsed().as_secs_f64() * self.rows_per_second as f64) as u64;
        let count = due.saturating_sub(self.next_seq).min(max_records as u64);
        if count == 0 {
            return Ok(None);
        }
        let sequences: Vec<u64> = (self.next_seq..self.next_seq + count).collect();
        self.next_seq += count;
        self.batch(&sequences).map(Some)
    }

    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        let mut checkpoint = SourceCheckpoint::new();
        checkpoint.set_offset("seq", self.next_seq.to_string());
        checkpoint
            .set_input_channels(vec![self.channel.clone()])
            .expect("a source name is a valid input channel");
        checkpoint
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }
}
