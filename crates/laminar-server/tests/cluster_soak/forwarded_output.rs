//! Where a source soak forwards the ids it reads: at least once, a destination an independent
//! oracle reads; exactly once, a Delta table on S3 that may never hold an id twice.

use std::time::Duration;

use super::multi_writer_sinks::{assert_produced_ids_only, wait_for_delivery, Destination, Oracle};
use super::JoinDelivery;
#[cfg(feature = "delta-lake-s3")]
use super::{
    delta_append_sink_config, delta_output::DeltaOutput, delta_soak_table_uri, DeltaSoakStorage,
};

pub(super) enum ForwardedOutput<D: Destination> {
    /// A destination an oracle reads, at least once.
    Oracle {
        destination: D,
        name: String,
        oracle: Oracle,
    },
    /// A Delta table on S3, exactly once.
    #[cfg(feature = "delta-lake-s3")]
    Delta(DeltaOutput),
}

impl<D: Destination> ForwardedOutput<D> {
    /// The output of leg `leg` for `delivery`, and the `[[sink]]` named `sink` that writes
    /// `pipeline` to it. `destination` is opened only at least once.
    #[cfg_attr(not(feature = "delta-lake-s3"), allow(unused_variables))]
    pub fn create(
        delivery: JoinDelivery,
        destination: impl FnOnce() -> D,
        run_id: &str,
        leg: &str,
        sink: &str,
        pipeline: &str,
    ) -> (Self, String) {
        match delivery {
            JoinDelivery::AtLeastOnce => {
                let destination = destination();
                let name = destination.name(run_id);
                destination.create(&name);
                let format = destination
                    .format()
                    .map(|format| format!("format = \"{format}\"\n"))
                    .unwrap_or_default();
                let config = format!(
                    r#"
[[sink]]
name = "{sink}"
pipeline = "{pipeline}"
connector = "{connector}"
{format}[sink.properties]
{properties}"#,
                    connector = destination.connector(),
                    properties = destination.sink_properties(&name),
                );
                let oracle = destination.spawn_oracle(&name);
                (
                    Self::Oracle {
                        destination,
                        name,
                        oracle,
                    },
                    config,
                )
            }
            #[cfg(feature = "delta-lake-s3")]
            JoinDelivery::ExactlyOnce => {
                let storage = DeltaSoakStorage::from_environment();
                let table_uri = delta_soak_table_uri(run_id, leg);
                let config = delta_append_sink_config(sink, pipeline, &table_uri, &storage);
                (
                    Self::Delta(DeltaOutput::new(table_uri, "id", &storage)),
                    config,
                )
            }
            #[cfg(not(feature = "delta-lake-s3"))]
            JoinDelivery::ExactlyOnce => unreachable!("exactly-once legs need delta-lake-s3"),
        }
    }

    pub fn assert_running(&mut self) {
        match self {
            Self::Oracle { oracle, .. } => oracle.assert_running(),
            #[cfg(feature = "delta-lake-s3")]
            Self::Delta(_) => {}
        }
    }

    /// Exactly once, require no id twice and none at or above `ids_bound` after kill round
    /// `round`; `ids_bound` is read after the table, so it covers every id the read saw.
    #[cfg(feature = "delta-lake-s3")]
    pub fn assert_round(&self, round: u64, ids_bound: impl FnOnce() -> u64) {
        if let Self::Delta(table) = self {
            let seen = table.assert_round_once(format_args!("round {round}"), ids_bound);
            eprintln!("soak round {round}: Delta holds {} ids once", seen.distinct);
        }
    }

    /// Wait for every id of `0..ids` and return how many ids arrived more than once.
    pub fn finish(self, ids: u64, recovery_ceiling: Duration) -> u64 {
        match self {
            Self::Oracle {
                destination,
                name,
                oracle,
            } => {
                let observed = wait_for_delivery(oracle, 0..ids, recovery_ceiling);
                destination.delete(&name);
                assert_produced_ids_only(&observed, ids, false)
            }
            #[cfg(feature = "delta-lake-s3")]
            Self::Delta(table) => {
                table.wait_for_each_once(ids, recovery_ceiling + Duration::from_secs(60), || {});
                0
            }
        }
    }
}
