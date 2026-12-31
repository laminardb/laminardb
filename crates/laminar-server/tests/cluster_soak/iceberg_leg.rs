//! Iceberg leg of the three-node exactly-once soak.
//!
//! The bounded join also writes to the certified REST-catalog Iceberg append sink on direct S3, so
//! every kill-9 and paused-leader round exercises Iceberg publication beside Delta. Once the frozen
//! input is durable, the table's current data files must hold every expected join pair exactly
//! once, and every LaminarDB snapshot must belong to exactly one checkpoint. `iceberg_catalog`
//! names the environment that it reads.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use arrow_array::{Array as _, Int64Array};

use super::iceberg_catalog::IcebergCatalog;
use super::iceberg_table::{self, TableMetadata};
use super::{assert_running_nodes, Node};

pub(super) const ICEBERG_SINK: &str = "soak_output_iceberg";

pub(super) struct IcebergJoinOutput {
    catalog: IcebergCatalog,
    table: String,
    runtime: tokio::runtime::Runtime,
}

impl IcebergJoinOutput {
    /// Create this run's table before any node starts; the sink binds an existing table.
    pub(super) fn create(run_id: &str) -> Self {
        let output = Self {
            catalog: IcebergCatalog::from_environment(),
            table: format!("join_{}", run_id.replace('-', "_")),
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Iceberg oracle runtime"),
        };
        output.runtime.block_on(output.catalog.create_table(
            &output.table,
            serde_json::json!([
                {"id": 1, "name": "left_id", "required": false, "type": "long"},
                {"id": 2, "name": "right_id", "required": false, "type": "long"},
                {"id": 3, "name": "join_key", "required": false, "type": "long"}
            ]),
        ));
        eprintln!("soak: EO Iceberg output table {}", output.table);
        output
    }

    pub(super) fn sink_config(&self) -> String {
        format!(
            r#"
[[sink]]
name = "{ICEBERG_SINK}"
pipeline = "soak_join"
connector = "iceberg"
[sink.properties]
{properties}"write.mode" = "append"
"#,
            properties = self.catalog.node_properties(&self.table),
        )
    }

    /// Wait for the frozen input's pairs, then require each exactly once in the data files.
    pub(super) fn assert_exact(
        &self,
        nodes: &mut [Node],
        expected: &BTreeSet<(u64, u64)>,
        window: Duration,
        label: &str,
    ) {
        let expected_rows = u64::try_from(expected.len()).expect("pair count fits u64");
        let deadline = Instant::now() + window;
        let metadata = loop {
            assert_running_nodes(nodes);
            if let Ok(metadata) = self.runtime.block_on(self.catalog.load_table(&self.table)) {
                let records = metadata.total_records();
                assert!(
                    records <= expected_rows,
                    "{label} Iceberg table holds {records} rows for {expected_rows} expected pairs"
                );
                if records == expected_rows {
                    break metadata;
                }
            }
            assert!(
                Instant::now() < deadline,
                "{label} Iceberg table did not reach {expected_rows} rows within {window:?}"
            );
            std::thread::sleep(Duration::from_millis(250));
        };
        metadata.validate_exact_commit_identities();
        let pairs = self.read_pairs(&metadata, label);
        assert!(
            &pairs == expected,
            "{label} Iceberg pairs differ from the frozen input oracle: {} observed, {} expected",
            pairs.len(),
            expected.len()
        );
        eprintln!(
            "soak: {label} Iceberg table holds all {} pairs exactly once across {} checkpoint snapshots",
            pairs.len(),
            metadata.laminar_snapshot_count()
        );
    }

    fn read_pairs(&self, metadata: &TableMetadata, label: &str) -> BTreeSet<(u64, u64)> {
        let batches = self
            .runtime
            .block_on(iceberg_table::read_current_data_files(
                &self.catalog.warehouse(),
                &self.catalog.bucket,
                metadata,
            ));
        let mut pairs = BTreeSet::new();
        for batch in batches {
            let column = |name: &str| {
                let index = batch.schema().index_of(name).expect("Iceberg join column");
                batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Iceberg join IDs must be Int64")
                    .clone()
            };
            let (left, right) = (column("left_id"), column("right_id"));
            for row in 0..batch.num_rows() {
                assert!(
                    !left.is_null(row) && !right.is_null(row),
                    "{label} Iceberg output contains a null join ID"
                );
                let pair = (
                    u64::try_from(left.value(row)).expect("nonnegative left_id"),
                    u64::try_from(right.value(row)).expect("nonnegative right_id"),
                );
                assert!(
                    pairs.insert(pair),
                    "{label} Iceberg output contains duplicate pair {pair:?}"
                );
            }
        }
        pairs
    }
}
