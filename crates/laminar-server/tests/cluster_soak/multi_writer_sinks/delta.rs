//! Delta Lake append on S3, exactly-once: every node writes data files and the leader commits them.
//! The oracle counts the rows per id in snapshots of the table.

use super::{Destination, Oracle};
use crate::delta_output::query_table;
use crate::kill_rejoin::EVENTS_INGESTED;
use crate::{delta_soak_table_uri, DeltaSoakStorage};

pub(super) struct DeltaLake {
    storage: DeltaSoakStorage,
}

impl DeltaLake {
    pub(super) fn from_environment() -> Self {
        Self {
            storage: DeltaSoakStorage::from_environment(),
        }
    }
}

impl Destination for DeltaLake {
    fn connector(&self) -> &'static str {
        "delta-lake"
    }

    fn written_metric(&self) -> &'static str {
        EVENTS_INGESTED
    }

    fn format(&self) -> Option<&'static str> {
        None
    }

    fn name(&self, run_id: &str) -> String {
        delta_soak_table_uri(run_id, "sink")
    }

    fn sink_properties(&self, table_uri: &str) -> String {
        format!(
            "\"table.path\" = \"{table_uri}\"\n\"write.mode\" = \"append\"\n{}",
            self.storage.connector_properties()
        )
    }

    /// The sink creates its table.
    fn create(&self, _table_uri: &str) {}

    /// Tables are named per run and stay in the soak's bucket.
    fn delete(&self, _table_uri: &str) {}

    fn spawn_oracle(&self, table_uri: &str) -> Oracle {
        let (table_uri, options) = (table_uri.to_owned(), self.storage.options());
        Oracle::spawn_snapshots(async move || {
            let counts = "SELECT id, COUNT(*) FROM t GROUP BY id";
            let rows = query_table::<2>(&table_uri, options.clone(), counts).await;
            let counted = rows.ok()?.into_iter().map(|[id, count]| {
                (
                    u64::try_from(id).expect("output ids are non-negative"),
                    u32::try_from(count).expect("an id's row count fits u32"),
                )
            });
            Some(counted.collect())
        })
    }
}
