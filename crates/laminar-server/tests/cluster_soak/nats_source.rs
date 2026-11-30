//! Three-node soaks for a NATS JetStream source in `consumer.mode=replay`. A publisher sends ids
//! `0..` to a file-backed stream with three replicas, each publish acknowledged by the stream. The
//! observed leader and each follower are killed inside a checkpoint and rejoin (`kill_rejoin`).
//! At least once, a stream forwards the rows to a NATS sink and an independent oracle drains the
//! output stream; exactly once, it forwards them to a Delta table on S3.
//!
//! - `three_node_nats_source_kill9_soak`: the node that owns the source's home vnode reads the
//!   stream from the committed sequence through an ephemeral consumer. When the reading node dies
//!   a survivor reads on from the committed sequence, and when the source moves at a rejoin the
//!   acquirer starts from the handoff cut.
//! - `three_node_nats_split_source_kill9_soak`: each id is published under its own key into a
//!   stream whose subject transform writes `SPLITS` partition tokens; `splits = SPLITS` channels,
//!   one per partition, are each read by the owner of the vnode the channel routes to.
//!
//! The `_delta_eo_` variants run each layout with `delivery = exactly_once`: after every round the
//! table may hold no id twice.
//!
//! Every acknowledged id must reach the output and no other id may; at least once, duplicates are
//! reported, and exactly once, the table must hold each id once. More than one node must have read
//! the stream (with splits, at the same time), and every node must keep committing checkpoints.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,nats --test cluster_soak \
//!   nats_source::three_node_nats_source_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,nats,delta-lake-s3 --test cluster_soak \
//!   nats_source::three_node_nats_source_delta_eo_kill9_soak -- --ignored --exact --nocapture
//! ```
//!
//! It reads the shared `LAMINAR_SOAK_CHECKPOINT_URL`, `LAMINAR_SOAK_S3_*`,
//! `LAMINAR_SOAK_KEY_GROUPS`, `LAMINAR_SOAK_INTERVAL_MS`, `LAMINAR_SOAK_MAX_RECOVERY_MS` and
//! `LAMINAR_SOAK_DISCOVERY` knobs, plus `LAMINAR_SOAK_KILLS` (default 4), `LAMINAR_SOAK_SECONDS`
//! (steady phase after the kills, default 30), `LAMINAR_SOAK_RPS` (default 400) and the NATS URL
//! of the NATS sink soak. The exactly-once legs also read `LAMINAR_SOAK_DELTA_BUCKET`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_nats::jetstream::{self, message::PublishMessage};

use super::kill_rejoin::{
    boot, cluster_nodes, growing_nodes, kill_round, record_consumers, steady_phase, SoakSettings,
    CHECKPOINTS_COMPLETED, EVENTS_INGESTED,
};
use super::multi_writer_sinks::nats::{subject, Nats};
use super::multi_writer_sinks::{block_on, wait_for_delivery, Destination as _, Oracle};
#[cfg(feature = "delta-lake-s3")]
use super::{
    delta_append_sink_config, delta_output::DeltaOutput, delta_soak_table_uri, DeltaSoakStorage,
};
use super::{
    scoped_soak_storage_url, soak_run_id, wait_for_converged_durable_checkpoint, JoinDelivery,
    ResolvedExecutable, NODES,
};

const PUBLISH_TIMEOUT: Duration = Duration::from_secs(5);
/// Attempts of at most 5.25 s each, inside the stream's duplicate window
/// (`Nats::create_file_stream`), so a retried id is stored once.
const PUBLISH_ATTEMPTS: u32 = 40;
/// Partitions of the split soak's stream, and its source's channels.
const SPLITS: u32 = 12;
/// How long every reading node's ingest counter must grow to count as reading at the same time.
const CONCURRENT_READ_WINDOW: Duration = Duration::from_secs(2);

/// How the input stream stores ids and how the source reads them.
#[derive(Clone, Copy, Debug)]
enum InputLayout {
    /// One subject, read by one node at a time.
    Single,
    /// One subject per id, partitioned into `SPLITS` channels read by their vnode owners.
    Partitioned,
}

impl InputLayout {
    fn publish_subject(self, base: &str, id: u64) -> String {
        match self {
            Self::Single => base.to_owned(),
            Self::Partitioned => format!("{base}.{id}"),
        }
    }
}

#[test]
#[ignore = "spawns 3 real laminardb processes with S3 and NATS"]
fn three_node_nats_source_kill9_soak() {
    soak(InputLayout::Single, JoinDelivery::AtLeastOnce);
}

#[test]
#[ignore = "spawns 3 real laminardb processes with S3 and NATS"]
fn three_node_nats_split_source_kill9_soak() {
    soak(InputLayout::Partitioned, JoinDelivery::AtLeastOnce);
}

#[cfg(feature = "delta-lake-s3")]
#[test]
#[ignore = "spawns 3 real laminardb processes with S3, NATS and a Delta sink"]
fn three_node_nats_source_delta_eo_kill9_soak() {
    soak(InputLayout::Single, JoinDelivery::ExactlyOnce);
}

#[cfg(feature = "delta-lake-s3")]
#[test]
#[ignore = "spawns 3 real laminardb processes with S3, NATS and a Delta sink"]
fn three_node_nats_split_source_delta_eo_kill9_soak() {
    soak(InputLayout::Partitioned, JoinDelivery::ExactlyOnce);
}

/// Where the forwarded rows go, and how the soak checks them.
enum Output {
    /// A NATS stream an oracle drains, at least once.
    Nats { stream: String, oracle: Oracle },
    /// A Delta table on S3, exactly once.
    #[cfg(feature = "delta-lake-s3")]
    Delta(DeltaOutput),
}

impl Output {
    /// The output for `delivery` and the sink that writes `stream_forwarded` to it.
    fn create(delivery: JoinDelivery, nats: &Nats, run_id: &str) -> (Self, String) {
        match delivery {
            JoinDelivery::AtLeastOnce => {
                let stream = nats.name(run_id);
                nats.create(&stream);
                let sink = format!(
                    r#"
[[sink]]
name = "stream_output"
pipeline = "stream_forwarded"
connector = "nats"
format = "json"
[sink.properties]
{}"#,
                    nats.sink_properties(&stream)
                );
                let oracle = nats.spawn_oracle(&stream);
                (Self::Nats { stream, oracle }, sink)
            }
            #[cfg(feature = "delta-lake-s3")]
            JoinDelivery::ExactlyOnce => {
                let storage = DeltaSoakStorage::from_environment();
                let table_uri = delta_soak_table_uri(run_id, "nats-source");
                let sink = delta_append_sink_config(
                    "stream_output",
                    "stream_forwarded",
                    &table_uri,
                    &storage,
                );
                (
                    Self::Delta(DeltaOutput::new(table_uri, "id", &storage)),
                    sink,
                )
            }
            #[cfg(not(feature = "delta-lake-s3"))]
            JoinDelivery::ExactlyOnce => unreachable!("exactly-once legs need delta-lake-s3"),
        }
    }

    fn assert_running(&mut self) {
        match self {
            Self::Nats { oracle, .. } => oracle.assert_running(),
            #[cfg(feature = "delta-lake-s3")]
            Self::Delta(_) => {}
        }
    }

    /// Wait for every id of `0..published` and return how many ids arrived more than once.
    fn finish(self, nats: &Nats, published: u64, recovery_ceiling: Duration) -> u64 {
        match self {
            Self::Nats { stream, oracle } => {
                let observed = wait_for_delivery(oracle, 0..published, recovery_ceiling);
                nats.delete(&stream);
                let unexpected: Vec<u64> = observed
                    .keys()
                    .copied()
                    .filter(|id| *id >= published)
                    .collect();
                assert!(
                    unexpected.is_empty(),
                    "the output holds {} ids that were never published, first {:?}",
                    unexpected.len(),
                    &unexpected[..unexpected.len().min(8)]
                );
                observed.values().map(|count| u64::from(count - 1)).sum()
            }
            #[cfg(feature = "delta-lake-s3")]
            Self::Delta(table) => {
                table.wait_for_each_once(
                    published,
                    recovery_ceiling + Duration::from_secs(60),
                    || {},
                );
                0
            }
        }
    }
}

fn soak(layout: InputLayout, delivery: JoinDelivery) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(delivery);
    let nats = Nats::from_environment();
    let run_id = soak_run_id();
    let checkpoint_url =
        scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints");
    let input = format!("SOAK_SOURCE_{}", run_id.replace('-', "_"));
    match layout {
        InputLayout::Single => nats.create(&input),
        InputLayout::Partitioned => nats.create_partitioned(&input, SPLITS),
    }
    let (output, sink) = Output::create(delivery, &nats, &run_id);
    // The rounds check the output while the liveness check holds it.
    let output = RefCell::new(output);
    let acknowledged = Arc::new(AtomicU64::new(0));
    let mut publisher = Publisher::spawn(
        nats.clone(),
        subject(&input),
        layout,
        settings.rps,
        Arc::clone(&acknowledged),
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir: PathBuf = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!("soak: NATS source node logs in {}", log_dir.display());
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &checkpoint_url,
        "",
        &workload(&nats, &input, layout, &sink),
    );
    let mut live = || {
        publisher.assert_running();
        output.borrow_mut().assert_running();
    };

    let mut readers = BTreeSet::new();
    let mut latest = boot(&mut nodes, &mut live, &settings, CHECKPOINTS_COMPLETED);
    record_consumers(&nodes, &mut readers);
    let concurrent = match layout {
        InputLayout::Single => BTreeSet::new(),
        // The channels spread over the nodes instead of moving between them.
        InputLayout::Partitioned => growing_nodes(
            &nodes,
            &mut live,
            &settings,
            EVENTS_INGESTED,
            CONCURRENT_READ_WINDOW,
            "split channels read on two nodes at once",
            |reading| reading.len() > 1,
        ),
    };
    let mut killed_followers = BTreeSet::new();
    for round in 0..settings.kills {
        (_, latest) = kill_round(
            &mut nodes,
            &mut live,
            round,
            &mut killed_followers,
            &settings,
            CHECKPOINTS_COMPLETED,
            latest,
        );
        record_consumers(&nodes, &mut readers);
        #[cfg(feature = "delta-lake-s3")]
        if let Output::Delta(table) = &*output.borrow() {
            // The publisher sends an id only after the stream acknowledged every lower one, so a
            // committed id is at most the count read afterwards.
            let seen = table.assert_round_once(round, || acknowledged.load(Ordering::Acquire) + 1);
            eprintln!("soak round {round}: Delta holds {} ids once", seen.distinct);
        }
    }
    steady_phase(
        &mut nodes,
        &mut live,
        settings.steady,
        CHECKPOINTS_COMPLETED,
    );
    wait_for_converged_durable_checkpoint(
        &mut nodes,
        Instant::now() + settings.recovery_ceiling,
        "steady durable progress",
        Some(latest),
    );
    record_consumers(&nodes, &mut readers);

    let published = publisher.stop();
    let duplicates = output
        .into_inner()
        .finish(&nats, published, settings.recovery_ceiling);
    assert!(
        settings.kills == 0 || readers.len() > 1,
        "only node {readers:?} ever read the stream: the source never moved"
    );
    eprintln!(
        "soak: NATS source ({layout:?}, {delivery:?}) across {NODES} nodes: \
         published={published} lost=0 duplicates={duplicates} readers={readers:?} \
         concurrent={concurrent:?} kills={} (followers {killed_followers:?})",
        settings.kills
    );
    drop(nodes);
    nats.delete(&input);
}

fn workload(nats: &Nats, input: &str, layout: InputLayout, sink: &str) -> String {
    let source = match layout {
        InputLayout::Single => format!(
            "{}\"consumer.mode\" = \"replay\"\n",
            nats.sink_properties(input)
        ),
        InputLayout::Partitioned => format!(
            "{}\"consumer.mode\" = \"replay\"\nsplits = \"{SPLITS}\"\n",
            nats.stream_properties(input, &format!("{}.>", subject(input)))
        ),
    };
    format!(
        r#"
[[source]]
name = "stream_input"
connector = "nats"
format = "json"
[source.properties]
{source}[[source.schema]]
name = "id"
type = "BIGINT"
nullable = false
[[source.schema]]
name = "payload"
type = "VARCHAR"
nullable = false

# A cluster sink may not read a source directly.
[[pipeline]]
name = "stream_forwarded"
sql = "SELECT id, payload FROM stream_input"
{sink}"#
    )
}

/// Paced publisher of ids `0..`. An id is retried until the stream acknowledges it, under the id
/// as its message id, so the acknowledged ids are the prefix `0..published`, each stored once.
struct Publisher {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<u64>>,
}

impl Publisher {
    /// Publish at `rps`, counting the acknowledged ids `0..acknowledged` as they grow.
    fn spawn(
        nats: Nats,
        subject: String,
        layout: InputLayout,
        rps: u64,
        acknowledged: Arc<AtomicU64>,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                block_on(publish(&nats, &subject, layout, rps, &stop, &acknowledged))
            })
        };
        Self {
            stop,
            handle: Some(handle),
        }
    }

    fn assert_running(&mut self) {
        if !self.handle.as_ref().is_some_and(JoinHandle::is_finished) {
            return;
        }
        match self.handle.take().expect("publisher handle").join() {
            Ok(_) => panic!("NATS publisher stopped before the soak completed"),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    fn stop(mut self) -> u64 {
        self.stop.store(true, Ordering::Release);
        self.handle
            .take()
            .expect("NATS publisher was already stopped")
            .join()
            .expect("NATS publisher thread failed")
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Publish one message and wait for the stream to acknowledge it.
async fn acknowledged(context: &jetstream::Context, subject: &str, id: u64) -> Result<(), String> {
    let publish = async {
        context
            .send_publish(
                subject.to_owned(),
                PublishMessage::build()
                    .payload(format!(r#"{{"id":{id},"payload":"p{id}"}}"#).into())
                    .message_id(id.to_string()),
            )
            .await
            .map_err(|error| error.to_string())?
            .await
            .map_err(|error| error.to_string())
    };
    tokio::time::timeout(PUBLISH_TIMEOUT, publish)
        .await
        .map_err(|_| "publish acknowledgement timed out".to_owned())?
        .map(|_| ())
}

async fn publish(
    nats: &Nats,
    subject: &str,
    layout: InputLayout,
    rps: u64,
    stop: &AtomicBool,
    acknowledged_count: &AtomicU64,
) -> u64 {
    // The client reconnects by itself, so one connection serves the whole run.
    let context = nats.context().await.expect("connect the NATS publisher");
    let start = tokio::time::Instant::now();
    let mut published = 0_u64;
    let mut failures = 0_u32;
    // A failed id is retried even after the stop, so the acknowledged ids stay a prefix.
    while failures > 0 || !stop.load(Ordering::Acquire) {
        tokio::time::sleep_until(start + Duration::from_secs_f64(published as f64 / rps as f64))
            .await;
        let subject = layout.publish_subject(subject, published);
        match acknowledged(&context, &subject, published).await {
            Ok(()) => {
                published += 1;
                acknowledged_count.store(published, Ordering::Release);
                failures = 0;
            }
            Err(error) => {
                failures += 1;
                assert!(
                    failures < PUBLISH_ATTEMPTS,
                    "NATS never acknowledged id {published}: {error}"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }
    published
}
