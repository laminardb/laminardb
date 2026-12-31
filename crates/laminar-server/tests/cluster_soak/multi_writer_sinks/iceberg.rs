//! Iceberg append through a REST catalog on S3, exactly-once: every node writes data files and the
//! leader commits them. The oracle counts the rows per id in the table's data files.

use std::collections::BTreeMap;

use arrow_array::{Int64Array, RecordBatch};

use super::{Destination, Oracle};
use crate::iceberg_catalog::IcebergCatalog;
use crate::iceberg_table::read_settled_data_files;
use crate::kill_rejoin::EVENTS_INGESTED;

pub(super) struct Iceberg {
    catalog: IcebergCatalog,
}

impl Iceberg {
    pub(super) fn from_environment() -> Self {
        Self {
            catalog: IcebergCatalog::from_environment(),
        }
    }
}

impl Destination for Iceberg {
    fn connector(&self) -> &'static str {
        "iceberg"
    }

    fn written_metric(&self) -> &'static str {
        EVENTS_INGESTED
    }

    fn format(&self) -> Option<&'static str> {
        None
    }

    fn name(&self, run_id: &str) -> String {
        format!("sink_{}", run_id.replace('-', "_"))
    }

    fn sink_properties(&self, table: &str) -> String {
        format!(
            "{}\"write.mode\" = \"append\"\n",
            self.catalog.node_properties(table)
        )
    }

    /// The sink creates its table.
    fn create(&self, _table: &str) {}

    /// Tables are named per run and stay in the soak's catalog.
    fn delete(&self, _table: &str) {}

    fn spawn_oracle(&self, table: &str) -> Oracle {
        let (catalog, table) = (self.catalog.clone(), table.to_owned());
        let warehouse = catalog.warehouse();
        Oracle::spawn_snapshots(async move || {
            let metadata = catalog.load_table(&table).await.ok()?;
            let rows = read_settled_data_files(&warehouse, &catalog.bucket, &metadata).await?;
            Some(count_ids(&rows))
        })
    }
}

fn count_ids(batches: &[RecordBatch]) -> BTreeMap<u64, u32> {
    let mut counts = BTreeMap::new();
    for batch in batches {
        let ids = batch.column_by_name("id").expect("the output has ids");
        let ids = ids.as_any().downcast_ref::<Int64Array>();
        for id in ids.expect("output ids are BIGINT").values() {
            let id = u64::try_from(*id).expect("output ids are non-negative");
            *counts.entry(id).or_default() += 1;
        }
    }
    counts
}
