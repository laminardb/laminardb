//! Three-node at-least-once soak for a NATS JetStream source in `consumer.mode=replay`, which one
//! node at a time reads. A publisher sends ids `0..` to a file-backed stream with three replicas,
//! each publish acknowledged by the stream. The node that owns the source's home vnode reads the
//! stream from the committed sequence through an ephemeral consumer; a stream forwards the rows to
//! a NATS sink, and an independent oracle drains the output stream. The observed leader and each
//! follower are killed inside a checkpoint and rejoin (`kill_rejoin`): when the reading node dies
//! a survivor reads on from the committed sequence, and when the source moves at a rejoin the
//! acquirer starts from the handoff cut.
//!
//! Every acknowledged id must reach the output and no other id may; duplicates are reported. More
//! than one node must have read the stream, and every node must keep committing checkpoints.
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,nats --test cluster_soak \
//!   nats_source::three_node_nats_source_kill9_soak -- --ignored --exact --nocapture
//! ```
//!
//! It reads the shared `LAMINAR_SOAK_CHECKPOINT_URL`, `LAMINAR_SOAK_S3_*`,
//! `LAMINAR_SOAK_KEY_GROUPS`, `LAMINAR_SOAK_INTERVAL_MS`, `LAMINAR_SOAK_MAX_RECOVERY_MS` and
//! `LAMINAR_SOAK_DISCOVERY` knobs, plus `LAMINAR_SOAK_KILLS` (default 4), `LAMINAR_SOAK_SECONDS`
//! (steady phase after the kills, default 30), `LAMINAR_SOAK_RPS` (default 400) and the NATS URL
//! of the NATS sink soak.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_nats::jetstream::{self, message::PublishMessage};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, record_consumers, steady_phase, SoakSettings,
    CHECKPOINTS_COMPLETED,
};
use super::multi_writer_sinks::nats::{subject, Nats};
use super::multi_writer_sinks::{block_on, wait_for_delivery, Destination as _};
use super::{
    scoped_soak_storage_url, soak_run_id, wait_for_converged_durable_checkpoint, JoinDelivery,
    ResolvedExecutable, NODES,
};

const PUBLISH_TIMEOUT: Duration = Duration::from_secs(5);
const PUBLISH_ATTEMPTS: u32 = 40;

#[test]
#[ignore = "spawns 3 real laminardb processes with S3 and NATS"]
fn three_node_nats_source_kill9_soak() {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let settings = SoakSettings::from_environment(JoinDelivery::AtLeastOnce);
    let nats = Nats::from_environment();
    let run_id = soak_run_id();
    let checkpoint_url =
        scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints");
    let input = format!("SOAK_SOURCE_{}", run_id.replace('-', "_"));
    let output = nats.name(&run_id);
    nats.create(&input);
    nats.create(&output);
    let mut oracle = nats.spawn_oracle(&output);
    let mut publisher = Publisher::spawn(nats.clone(), subject(&input), settings.rps);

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
        &workload(&nats, &input, &output),
    );
    let mut live = || {
        publisher.assert_running();
        oracle.assert_running();
    };

    let mut readers = BTreeSet::new();
    let mut latest = boot(&mut nodes, &mut live, &settings, CHECKPOINTS_COMPLETED);
    record_consumers(&nodes, &mut readers);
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
    let observed = wait_for_delivery(oracle, 0..published, settings.recovery_ceiling);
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
    assert!(
        settings.kills == 0 || readers.len() > 1,
        "only node {readers:?} ever read the stream: the source never moved"
    );
    let duplicates: u64 = observed.values().map(|count| u64::from(count - 1)).sum();
    eprintln!(
        "soak: NATS source across {NODES} nodes: published={published} lost=0 \
         duplicates={duplicates} readers={readers:?} kills={} (followers {killed_followers:?})",
        settings.kills
    );
    drop(nodes);
    nats.delete(&input);
    nats.delete(&output);
}

fn workload(nats: &Nats, input: &str, output: &str) -> String {
    format!(
        r#"
[[source]]
name = "stream_input"
connector = "nats"
format = "json"
[source.properties]
{source}"consumer.mode" = "replay"
[[source.schema]]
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

[[sink]]
name = "stream_output"
pipeline = "stream_forwarded"
connector = "nats"
format = "json"
[sink.properties]
{sink}"#,
        source = nats.sink_properties(input),
        sink = nats.sink_properties(output),
    )
}

/// Paced publisher of ids `0..`. An id is retried until the stream acknowledges it, under the id
/// as its message id, so the acknowledged ids are the prefix `0..published`, each stored once.
struct Publisher {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<u64>>,
}

impl Publisher {
    fn spawn(nats: Nats, subject: String, rps: u64) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || block_on(publish(&nats, &subject, rps, &stop)))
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

async fn publish(nats: &Nats, subject: &str, rps: u64, stop: &AtomicBool) -> u64 {
    // The client reconnects by itself, so one connection serves the whole run.
    let context = nats.context().await.expect("connect the NATS publisher");
    let start = tokio::time::Instant::now();
    let mut published = 0_u64;
    let mut failures = 0_u32;
    // A failed id is retried even after the stop, so the acknowledged ids stay a prefix.
    while failures > 0 || !stop.load(Ordering::Acquire) {
        tokio::time::sleep_until(start + Duration::from_secs_f64(published as f64 / rps as f64))
            .await;
        match acknowledged(&context, subject, published).await {
            Ok(()) => {
                published += 1;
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
