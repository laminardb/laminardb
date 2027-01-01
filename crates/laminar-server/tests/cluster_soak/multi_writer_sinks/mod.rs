//! Three-node at-least-once soaks for sinks that every node writes to: RabbitMQ, IBM MQ, PostgreSQL
//! append, MongoDB insert, and NATS JetStream, and exactly-once soaks for Kafka and MongoDB. A
//! Kafka source feeds a projection, every node writes its share of the rows to one destination, and
//! the observed leader and each follower are hard-killed while paused inside a checkpoint, after
//! the sinks flushed. An independent oracle reads the destination: every Kafka-acknowledged id must
//! arrive, no other id may, and duplicates are reported. Every node must write before the first
//! kill and again after it rejoins, so a run in which a single node does all the writing fails.
//! Exactly-once then freezes the leader with `SIGSTOP`, before the committed index, before the
//! sink's external commit, and for MongoDB inside an open transaction, resumes it after a successor
//! commits, and allows no duplicate. Two more soaks add sinks that write to tables to the running
//! cluster, see [`added_tables`].
//!
//! ```text
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,rabbitmq --test cluster_soak \
//!   multi_writer_sinks::three_node_rabbitmq_sink_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,ibmmq --test cluster_soak \
//!   multi_writer_sinks::three_node_ibmmq_sink_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,postgres-sink --test cluster_soak \
//!   multi_writer_sinks::three_node_postgres_sink_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc --test cluster_soak \
//!   multi_writer_sinks::three_node_mongodb_sink_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,nats --test cluster_soak \
//!   multi_writer_sinks::three_node_nats_sink_kill9_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka --test cluster_soak \
//!   multi_writer_sinks::three_node_kafka_exactly_once_sink_kill9_soak -- --ignored --exact \
//!   --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc --test cluster_soak \
//!   multi_writer_sinks::three_node_mongodb_exactly_once_sink_kill9_soak -- --ignored --exact \
//!   --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc,postgres-sink --test cluster_soak \
//!   multi_writer_sinks::three_node_table_sinks_added_soak -- --ignored --exact --nocapture
//! cargo test --profile soak -p laminar-server --no-default-features \
//!   --features cluster,aws,kafka,mongodb-cdc,delta-lake-s3,iceberg --test cluster_soak \
//!   multi_writer_sinks::three_node_exactly_once_table_sinks_added_soak -- --ignored --exact \
//!   --nocapture
//! ```
//!
//! All read the shared `LAMINAR_SOAK_CHECKPOINT_URL`, `LAMINAR_SOAK_S3_*`,
//! `LAMINAR_SOAK_KAFKA_SOURCE_BROKERS`, `LAMINAR_SOAK_KAFKA_PARTITIONS`,
//! `LAMINAR_SOAK_KEY_GROUPS`, `LAMINAR_SOAK_INTERVAL_MS`, `LAMINAR_SOAK_MAX_RECOVERY_MS`, and
//! `LAMINAR_SOAK_DISCOVERY` knobs, plus `LAMINAR_SOAK_KILLS` (default 4),
//! `LAMINAR_SOAK_SECONDS` (steady phase after the kills, default 30), and `LAMINAR_SOAK_RPS`
//! (default 400). Destination settings, with defaults matching `tests/docker/compose.yml`:
//! - RabbitMQ: `LAMINAR_SOAK_RABBITMQ_URL` (default `amqp://127.0.0.1:5672/%2f`),
//!   `LAMINAR_SOAK_RABBITMQ_USERNAME` (default `guest`), and `LAMINAR_SOAK_RABBITMQ_PASSWORD`.
//! - IBM MQ, against the queue manager `QM1` (channel `DEV.APP.SVRCONN`, user `app`):
//!   `LAMINAR_SOAK_IBMMQ_LIBRARY` (the MQ client library), `LAMINAR_SOAK_IBMMQ_CONTAINER` (where
//!   `runmqsc` defines the queue), `LAMINAR_SOAK_IBMMQ_CONNECTION` (default `127.0.0.1(1414)`),
//!   and `LAMINAR_SOAK_IBMMQ_PASSWORD`.
//! - PostgreSQL: `LAMINAR_SOAK_POSTGRES_HOST` (default `127.0.0.1`), `LAMINAR_SOAK_POSTGRES_PORT`
//!   (default `15434`), `LAMINAR_SOAK_POSTGRES_DATABASE` and `LAMINAR_SOAK_POSTGRES_USERNAME`
//!   (default `laminar`), and `LAMINAR_SOAK_POSTGRES_PASSWORD`.
//! - MongoDB: `LAMINAR_SOAK_MONGODB_URI` (the compose service is
//!   `mongodb://127.0.0.1:27217/?directConnection=true&tls=false`; the sink enables TLS unless the
//!   URI disables it). Exactly-once writes to the replica set in `LAMINAR_SOAK_MONGODB_SOURCE_URI`
//!   (the compose service is `mongodb://127.0.0.1:27317/?directConnection=true&tls=false`), which
//!   must run with `enableTestCommands=1`.
//! - NATS JetStream: `LAMINAR_SOAK_NATS_URL` (default `nats://127.0.0.1:14222`).
//! - Delta Lake: the bucket `LAMINAR_SOAK_DELTA_BUCKET` of the checkpoints' store.
//! - Iceberg: `LAMINAR_SOAK_ICEBERG_CATALOG_URI`, `LAMINAR_SOAK_ICEBERG_S3_ENDPOINT` and
//!   `LAMINAR_SOAK_ICEBERG_S3_SECRET_KEY`.
//!
//! The sink DDL carries each password, and the MongoDB URI, as a `${VAR}` reference that each node
//! resolves from the environment it inherits, so no secret reaches the shared catalog.

mod added_tables;
#[cfg(feature = "delta-lake-s3")]
mod delta;
#[cfg(feature = "ibmmq")]
pub(crate) mod ibmmq;
#[cfg(all(feature = "delta-lake-s3", feature = "iceberg"))]
mod iceberg;
pub(crate) mod kafka;
#[cfg(feature = "mongodb-cdc")]
pub(crate) mod mongo;
#[cfg(feature = "mongodb-cdc")]
pub(crate) mod mongo_exactly_once;
#[cfg(feature = "nats")]
pub(crate) mod nats;
#[cfg(feature = "postgres-sink")]
pub(crate) mod postgres;
#[cfg(feature = "rabbitmq")]
pub(crate) mod rabbitmq;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::kill_rejoin::{
    boot, cluster_nodes, kill_round, pause_round, steady_phase, SoakSettings,
};
use super::paused_leader::PauseGate;
use laminar_core::cluster::control::{
    TopologyAdmissionPhase, TopologyAdmissionStatus, TopologyOperationId, TopologyVersion,
};

use super::{
    assert_running_nodes, cluster_kafka_partition_count, kafka_create_topic,
    scoped_soak_storage_url, soak_run_id, wait_for, wait_for_converged_durable_checkpoint,
    wait_until, BoundedHttpAuthorization, DurableCheckpointStatus, JoinDelivery, Node,
    ResolvedExecutable, NODES, SOAK_HTTP_OPERATION_TIMEOUT, SOAK_PRODUCER_MAX_IN_FLIGHT,
};

const SINK: &str = "sink_out";
/// The checkpoint-committable Kafka sink the migration exercise adds.
const ADDED_SINK: &str = "sink_added";
const OPERATIONS_PATH: &str = "/api/v1/cluster/topology/operations";

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and RabbitMQ"]
#[cfg(feature = "rabbitmq")]
fn three_node_rabbitmq_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&rabbitmq::RabbitMq::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and IBM MQ"]
#[cfg(feature = "ibmmq")]
fn three_node_ibmmq_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&ibmmq::IbmMq::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and PostgreSQL"]
#[cfg(feature = "postgres-sink")]
fn three_node_postgres_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&postgres::Postgres::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and MongoDB"]
#[cfg(feature = "mongodb-cdc")]
fn three_node_mongodb_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&mongo::MongoDb::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and NATS JetStream"]
#[cfg(feature = "nats")]
fn three_node_nats_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&nats::Nats::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and a MongoDB replica set, exactly-once"]
#[cfg(feature = "mongodb-cdc")]
fn three_node_mongodb_exactly_once_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&mongo_exactly_once::MongoDbExactlyOnce::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, and a MongoDB replica set, exactly-once, and migrates the topology"]
#[cfg(feature = "mongodb-cdc")]
fn three_node_mongodb_exactly_once_sink_topology_migration_soak() {
    run_three_node_sink_soak(
        &mongo_exactly_once::MongoDbExactlyOnce::from_environment(),
        Exercise::TopologyMigration,
    );
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka and S3, exactly-once"]
fn three_node_kafka_exactly_once_sink_kill9_soak() {
    run_three_node_sink_kill9_soak(&kafka::KafkaExactlyOnce::from_environment());
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka and S3, exactly-once, and migrates the topology"]
fn three_node_kafka_exactly_once_sink_topology_migration_soak() {
    run_three_node_sink_soak(
        &kafka::KafkaExactlyOnce::from_environment(),
        Exercise::TopologyMigration,
    );
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, an Iceberg catalog, and a MongoDB replica set, exactly-once, and adds table sinks"]
#[cfg(all(
    feature = "delta-lake-s3",
    feature = "iceberg",
    feature = "mongodb-cdc"
))]
fn three_node_exactly_once_table_sinks_added_soak() {
    run_three_node_sink_soak(
        &kafka::KafkaExactlyOnce::from_environment(),
        Exercise::AddTableSinks(&[
            &mongo::MongoDb::at(crate::mongodb_source::SOURCE_URI),
            &delta::DeltaLake::from_environment(),
            &iceberg::Iceberg::from_environment(),
        ]),
    );
}

#[test]
#[ignore = "spawns 3 real laminardb processes with Kafka, S3, PostgreSQL, and MongoDB, and adds table sinks"]
#[cfg(all(feature = "postgres-sink", feature = "mongodb-cdc"))]
fn three_node_table_sinks_added_soak() {
    run_three_node_sink_soak(
        &postgres::Postgres::from_environment(),
        Exercise::AddTableSinks(&[
            &postgres::Postgres::from_environment(),
            &mongo::MongoDb::from_environment(),
        ]),
    );
}

/// What the soak does to the running cluster before its steady phase.
#[derive(Clone, Copy)]
enum Exercise<'a> {
    /// Kill rounds, and paused-leader rounds for exactly-once.
    Faults,
    /// One additive topology migration through the public API.
    TopologyMigration,
    /// One migration per destination, each adding a sink whose target does not exist yet.
    #[allow(dead_code)]
    AddTableSinks(&'a [&'a dyn Destination]),
}

/// The environment value of `name`, or `default`; without a default the setting is required.
fn setting(name: &str, default: Option<&str>) -> String {
    match (std::env::var(name), default) {
        (Ok(value), _) if !value.trim().is_empty() => value,
        (_, Some(default)) => default.to_owned(),
        _ => panic!("the multi-writer sink soak requires {name}"),
    }
}

/// The external system the sink writes to, and how the test provisions and reads it.
pub(crate) trait Destination {
    /// The `connector` of the sink.
    fn connector(&self) -> &'static str;

    /// The pipeline's guarantee. Exactly-once runs paused-leader rounds after the kill rounds
    /// and allows no duplicate.
    fn delivery(&self) -> JoinDelivery {
        JoinDelivery::AtLeastOnce
    }

    /// A per-node counter that grows only when that node's sink writes.
    fn written_metric(&self) -> &'static str;

    /// The sink's `format`, for connectors that take one.
    fn format(&self) -> Option<&'static str>;

    /// The sink option that creates a missing table or collection.
    fn create_option(&self) -> &'static str {
        "auto.create"
    }

    /// The run's queue, table, collection, or stream.
    fn name(&self, run_id: &str) -> String;

    /// The `[sink.properties]` entries that target `name`.
    fn sink_properties(&self, name: &str) -> String;

    /// Pipelines and sinks that run beside the sink that writes `name`.
    fn extra_workload(&self, _name: &str) -> String {
        String::new()
    }

    /// Where exactly-once freezes the leader besides the gates that every sink has.
    fn extra_pause_gate(&self) -> Option<PauseGate> {
        None
    }

    /// Create `name` before any node starts: a missing destination fails every write.
    fn create(&self, name: &str);

    fn delete(&self, name: &str);

    fn spawn_oracle(&self, name: &str) -> Oracle;

    /// Check what the [extra workload](Self::extra_workload) made of the ids `0..produced`.
    fn verify(&self, _name: &str, _produced: u64) {}
}

pub(crate) fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("soak client runtime")
        .block_on(future)
}

/// How many times the oracle has seen each id.
#[derive(Clone, Default)]
struct Observed(Arc<Mutex<BTreeMap<u64, u32>>>);

impl Observed {
    /// Count one delivery from a queue or stream.
    fn add(&self, payload: &[u8]) {
        let value: serde_json::Value =
            serde_json::from_slice(payload).expect("sink output is a JSON object");
        self.count(value["id"].as_u64().expect("sink output carries a u64 id"));
    }

    fn count(&self, id: u64) {
        *self.lock().entry(id).or_default() += 1;
    }

    /// Replace every count with a snapshot of a table or collection.
    #[cfg(any(
        feature = "postgres-sink",
        feature = "mongodb-cdc",
        feature = "delta-lake-s3"
    ))]
    fn replace(&self, counts: BTreeMap<u64, u32>) {
        *self.lock() = counts;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, u32>> {
        self.0.lock().expect("oracle map lock")
    }
}

/// Independent reader of the destination. Queue readers acknowledge or commit only after
/// recording, so a reconnect can add duplicates but never hide a loss; table readers count rows
/// in full snapshots.
pub(crate) struct Oracle {
    observed: Observed,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Oracle {
    fn spawn(consume: impl FnOnce(Observed, Arc<AtomicBool>) + Send + 'static) -> Self {
        let observed = Observed::default();
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (observed, stop) = (observed.clone(), Arc::clone(&stop));
            std::thread::spawn(move || consume(observed, stop))
        };
        Self {
            observed,
            stop,
            handle: Some(handle),
        }
    }

    /// Read the count of each id over and over; `read` returns nothing while it cannot.
    #[cfg(feature = "delta-lake-s3")]
    fn spawn_snapshots(
        read: impl AsyncFn() -> Option<BTreeMap<u64, u32>> + Send + 'static,
    ) -> Self {
        Self::spawn(move |observed, stop| {
            block_on(async {
                while !stop.load(Ordering::Acquire) {
                    if let Some(counts) = read().await {
                        observed.replace(counts);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            });
        })
    }

    pub(crate) fn assert_running(&mut self) {
        if !self.handle.as_ref().is_some_and(JoinHandle::is_finished) {
            return;
        }
        match self.handle.take().expect("oracle handle").join() {
            Ok(()) => panic!("output oracle stopped before the soak completed"),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// Ids in `ids` not yet observed: their count and the first few.
    fn missing(&self, ids: Range<u64>) -> (u64, Vec<u64>) {
        let observed = self.observed.lock();
        let mut count = 0;
        let mut sample = Vec::new();
        for id in ids.filter(|id| !observed.contains_key(id)) {
            count += 1;
            if sample.len() < 8 {
                sample.push(id);
            }
        }
        (count, sample)
    }

    fn finish(mut self) -> BTreeMap<u64, u32> {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
        std::mem::take(&mut *self.observed.lock())
    }
}

impl Drop for Oracle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

pub(super) struct InputRow {
    pub(super) partition: i32,
    pub(super) payload: String,
}

/// Kafka input with ids `0..`. A failed delivery fails the soak, so the acknowledged ids are
/// always the contiguous prefix `0..produced`.
pub(super) struct InputProducer {
    stop: Arc<AtomicBool>,
    enqueued: Arc<AtomicU64>,
    handle: Option<JoinHandle<()>>,
}

impl InputProducer {
    /// `row` makes the row of each id when it is due. The first `burst` ids are due at once, and
    /// the later ones at `rps`.
    pub(super) fn spawn(
        brokers: String,
        topic: String,
        burst: u64,
        rps: u64,
        row: impl Fn(u64) -> InputRow + Send + 'static,
    ) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let enqueued = Arc::new(AtomicU64::new(0));
        let handle = {
            let (stop, enqueued) = (Arc::clone(&stop), Arc::clone(&enqueued));
            std::thread::spawn(move || {
                produce(&brokers, &topic, burst, rps, &row, &stop, &enqueued)
            })
        };
        Self {
            stop,
            enqueued,
            handle: Some(handle),
        }
    }

    /// Ids below this were handed to the producer; every later id is sent after this call.
    fn enqueued(&self) -> u64 {
        self.enqueued.load(Ordering::Acquire)
    }

    pub(super) fn assert_running(&mut self) {
        if !self.handle.as_ref().is_some_and(JoinHandle::is_finished) {
            return;
        }
        match self.handle.take().expect("producer handle").join() {
            Ok(_) => panic!("Kafka producer stopped before the soak completed"),
            Err(payload) => std::panic::resume_unwind(payload),
        }
    }

    /// Stop producing and wait for every delivery; returns the number of ids produced.
    pub(super) fn stop(mut self) -> u64 {
        self.stop.store(true, Ordering::Release);
        self.handle
            .take()
            .expect("Kafka producer was already stopped")
            .join()
            .expect("Kafka producer thread failed");
        self.enqueued()
    }
}

impl Drop for InputProducer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn produce(
    brokers: &str,
    topic: &str,
    burst: u64,
    rps: u64,
    row: &dyn Fn(u64) -> InputRow,
    stop: &AtomicBool,
    enqueued: &AtomicU64,
) {
    use futures::stream::{FuturesUnordered, StreamExt as _};
    use rdkafka::producer::{FutureProducer, FutureRecord};

    fn acknowledge(
        result: Result<
            rdkafka::producer::future_producer::OwnedDeliveryResult,
            futures::channel::oneshot::Canceled,
        >,
    ) {
        result
            .expect("Kafka delivery future was cancelled before the producer stopped")
            .unwrap_or_else(|(error, _)| panic!("Kafka delivery failed: {error}"));
    }

    let producer: FutureProducer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "10000")
        .set("enable.idempotence", "true")
        .create()
        .expect("producer");
    block_on(async {
        let start = tokio::time::Instant::now();
        let mut deliveries = FuturesUnordered::new();
        let mut produced = 0_u64;
        while !stop.load(Ordering::Acquire) {
            if deliveries.len() >= SOAK_PRODUCER_MAX_IN_FLIGHT {
                acknowledge(deliveries.next().await.expect("an in-flight delivery"));
                continue;
            }
            let due =
                start + Duration::from_secs_f64(produced.saturating_sub(burst) as f64 / rps as f64);
            tokio::select! {
                Some(delivery) = deliveries.next(), if !deliveries.is_empty() => {
                    acknowledge(delivery);
                    continue;
                }
                () = tokio::time::sleep_until(due) => {}
            }
            let row = row(produced);
            let delivery = producer
                .send_result(
                    FutureRecord::<(), _>::to(topic)
                        .payload(&row.payload)
                        .partition(row.partition),
                )
                .unwrap_or_else(|(error, _)| panic!("Kafka enqueue failed: {error}"));
            deliveries.push(delivery);
            produced += 1;
            enqueued.store(produced, Ordering::Release);
        }
        while let Some(delivery) = deliveries.next().await {
            acknowledge(delivery);
        }
    });
}

fn workload(
    brokers: &str,
    topic: &str,
    group: &str,
    destination: &dyn Destination,
    name: &str,
) -> String {
    let format = destination
        .format()
        .map(|format| format!("format = \"{format}\"\n"))
        .unwrap_or_default();
    format!(
        r#"
[[source]]
name = "sink_input"
connector = "kafka"
format = "json"
[source.properties]
"bootstrap.servers" = "{brokers}"
topic = "{topic}"
"group.id" = "{group}"
"startup.mode" = "earliest"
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
name = "sink_forwarded"
sql = "SELECT id, payload FROM sink_input"

[[sink]]
name = "{SINK}"
pipeline = "sink_forwarded"
connector = "{connector}"
{format}[sink.properties]
{properties}{extra}"#,
        connector = destination.connector(),
        properties = destination.sink_properties(name),
        extra = destination.extra_workload(name),
    )
}

fn run_three_node_sink_kill9_soak(destination: &dyn Destination) {
    run_three_node_sink_soak(destination, Exercise::Faults);
}

fn run_three_node_sink_soak(destination: &dyn Destination, exercise: Exercise<'_>) {
    let executable = Arc::new(
        ResolvedExecutable::from_environment()
            .unwrap_or_else(|error| panic!("invalid soak server executable: {error}")),
    );
    executable.describe();
    let delivery = destination.delivery();
    let settings = SoakSettings::from_environment(delivery);
    let partitions = cluster_kafka_partition_count();
    let brokers = setting("LAMINAR_SOAK_KAFKA_SOURCE_BROKERS", None);
    let run_id = soak_run_id();
    let checkpoint_url =
        scoped_soak_storage_url("LAMINAR_SOAK_CHECKPOINT_URL", &run_id, "checkpoints");
    let topic = format!("soak-sink-in-{run_id}");
    kafka_create_topic(&brokers, &topic, partitions);
    let name = destination.name(&run_id);
    destination.create(&name);
    let mut oracle = destination.spawn_oracle(&name);

    let dir = tempfile::tempdir().expect("tempdir");
    let log_dir: PathBuf = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("soak-{run_id}"));
    std::fs::create_dir(&log_dir).expect("create exclusive soak log directory");
    eprintln!(
        "soak: {} sink node logs in {}",
        destination.connector(),
        log_dir.display()
    );
    let workload = workload(
        &brokers,
        &topic,
        &format!("soak-sink-{run_id}"),
        destination,
        &name,
    );
    let mut nodes = cluster_nodes(
        &executable,
        dir.path(),
        &log_dir,
        &settings,
        &checkpoint_url,
        "",
        &workload,
    );
    let exactly_once = delivery == JoinDelivery::ExactlyOnce;
    let input_partitions = u64::try_from(partitions).expect("positive partition count");
    let mut producer = InputProducer::spawn(brokers, topic, 0, settings.rps, move |id| InputRow {
        partition: i32::try_from(id % input_partitions).expect("partition fits i32"),
        payload: format!(r#"{{"id":{id},"payload":"p{id}"}}"#),
    });
    let metric = destination.written_metric();

    let mut latest = boot(
        &mut nodes,
        &mut || producer.assert_running(),
        &settings,
        metric,
    );
    let mut killed_followers = BTreeSet::new();
    let mut added_sinks = Vec::new();
    let added_run_id = format!("{run_id}-added");
    let kills = match exercise {
        Exercise::AddTableSinks(destinations) => {
            (added_sinks, latest) = added_tables::add_table_sinks(
                &mut nodes,
                &mut producer,
                &settings,
                destinations,
                &added_run_id,
            );
            0
        }
        Exercise::TopologyMigration => {
            let topic = format!("{name}-added");
            let added = kafka::KafkaExactlyOnce::from_environment();
            added.create(&topic);
            let registry = kafka::SchemaRegistry::serve();
            let into = added.avro_sink_into_sql(&topic, &registry);
            assert_recreation_refused(&nodes, &settings, &into);
            let cut = migrate_topology(
                &mut nodes,
                &mut || producer.assert_running(),
                &settings,
                TopologyVersion::BASELINE,
                vec![
                    "CREATE STREAM sink_migrated AS SELECT id FROM sink_input".into(),
                    format!("CREATE SINK {ADDED_SINK} FROM sink_migrated {into}"),
                ],
            );
            let first_id = producer.enqueued();
            latest = two_checkpoints_after(&mut nodes, &settings, cut);
            added_sinks.push(AddedSink {
                name: ADDED_SINK.into(),
                start_oracle: Box::new(move || added.spawn_avro_oracle(&topic)),
                first_id,
            });
            0
        }
        Exercise::Faults => {
            for round in 0..settings.kills {
                (_, latest) = kill_round(
                    &mut nodes,
                    &mut || producer.assert_running(),
                    round,
                    &mut killed_followers,
                    &settings,
                    metric,
                    latest,
                );
            }
            // Pausing signals the process, which only Unix does, at gates only debug builds
            // compile.
            if exactly_once && cfg!(unix) && cfg!(debug_assertions) {
                let gates = [PauseGate::CommittedIndex, PauseGate::SinkCommit(SINK)];
                for gate in gates.into_iter().chain(destination.extra_pause_gate()) {
                    latest = pause_round(
                        &mut nodes,
                        &mut || producer.assert_running(),
                        gate,
                        &settings,
                        metric,
                        latest,
                    );
                }
            }
            settings.kills
        }
    };
    steady_phase(
        &mut nodes,
        &mut || {
            producer.assert_running();
            oracle.assert_running();
        },
        settings.steady,
        metric,
    );
    wait_for_converged_durable_checkpoint(
        &mut nodes,
        Instant::now() + settings.recovery_ceiling,
        "steady durable progress",
        Some(latest),
    );

    let produced = producer.stop();
    let observed = wait_for_delivery(oracle, 0..produced, settings.recovery_ceiling);
    let duplicates = assert_produced_ids_only(&observed, produced, exactly_once);
    destination.verify(&name, produced);
    eprintln!(
        "soak: {} sink across {NODES} nodes: produced={produced} lost=0 duplicates={duplicates} \
         kills={kills} (followers {killed_followers:?})",
        destination.connector(),
    );
    if !added_sinks.is_empty() {
        // A row that an added sink would write twice is there two checkpoints later.
        let deadline = Instant::now() + settings.recovery_ceiling;
        let last =
            wait_for_converged_durable_checkpoint(&mut nodes, deadline, "the last rows", None);
        two_checkpoints_after(&mut nodes, &settings, last);
        assert_added_sinks_delivered(added_sinks, produced, exactly_once, &settings);
    }
    drop(nodes);
    destination.delete(&name);
    if let Exercise::AddTableSinks(destinations) = exercise {
        for destination in destinations {
            destination.delete(&destination.name(&added_run_id));
        }
    }
}

/// A sink that a migration added, and the ids it must hold.
struct AddedSink<'a> {
    name: String,
    /// Called once the sink has written everything, so that no count is from before that.
    start_oracle: Box<dyn FnOnce() -> Oracle + 'a>,
    /// The first id enqueued once the migration was active; it and every later id must arrive.
    first_id: u64,
}

fn assert_added_sinks_delivered(
    added_sinks: Vec<AddedSink<'_>>,
    produced: u64,
    exactly_once: bool,
    settings: &SoakSettings,
) {
    for AddedSink {
        name,
        start_oracle,
        first_id,
    } in added_sinks
    {
        // An added sink reads the source from the migration cut, which precedes activation, so
        // every id enqueued after activation must reach it.
        let expected = first_id..produced;
        let observed = wait_for_delivery(start_oracle(), expected, settings.recovery_ceiling);
        let duplicates = assert_produced_ids_only(&observed, produced, exactly_once);
        eprintln!(
            "soak: {name} added by a migration holds ids {first_id}..{produced} \
             duplicates={duplicates}"
        );
    }
}

/// Require `observed` to hold only produced ids and, under exactly-once, none twice; returns the
/// duplicate count.
pub(crate) fn assert_produced_ids_only(
    observed: &BTreeMap<u64, u32>,
    produced: u64,
    exactly_once: bool,
) -> u64 {
    let unexpected: Vec<u64> = observed
        .keys()
        .copied()
        .filter(|id| *id >= produced)
        .collect();
    assert!(
        unexpected.is_empty(),
        "the destination holds {} ids that were never produced, first {:?}",
        unexpected.len(),
        &unexpected[..unexpected.len().min(8)]
    );
    let duplicates: u64 = observed.values().map(|count| u64::from(count - 1)).sum();
    assert!(
        !exactly_once || duplicates == 0,
        "exactly-once output holds {duplicates} duplicate rows, first {:?}",
        observed
            .iter()
            .filter(|(_, count)| **count > 1)
            .map(|(id, _)| *id)
            .take(8)
            .collect::<Vec<_>>()
    );
    duplicates
}

/// Each node's `(committed, locally active)` topology versions.
fn topology_versions(node: &Node) -> Option<(u64, u64)> {
    let status: serde_json::Value =
        serde_json::from_str(&node.http_get("/api/v1/cluster/topology")?).ok()?;
    Some((
        status["committed_version"].as_u64()?,
        status["locally_active_version"].as_u64()?,
    ))
}

/// A change of the topology `parent` under a new operation id, and its encoded request.
fn topology_request(
    parent: TopologyVersion,
    statements: Vec<String>,
) -> (TopologyOperationId, String) {
    let request = laminar_db::ClusterTopologyRequest {
        operation_id: uuid::Uuid::new_v4()
            .try_into()
            .expect("a nonzero operation id"),
        expected_parent_version: parent,
        statements,
    };
    let body = serde_json::to_string(&request).expect("encode the topology request");
    (request.operation_id, body)
}

fn operation_path(operation: TopologyOperationId) -> String {
    format!("{OPERATIONS_PATH}/{}", operation.get())
}

/// One topology operation's durable status, read through `node`'s public API.
pub(super) fn operation_status(
    node: &Node,
    operation: TopologyOperationId,
) -> Option<TopologyAdmissionStatus> {
    let answer = node.http_get(&operation_path(operation))?;
    let mut status: serde_json::Value = serde_json::from_str(&answer).ok()?;
    status.as_object_mut()?.remove("withdrawal");
    serde_json::from_value(status).ok()
}

/// Recreating the running exactly-once sink on the target of the `into` clause must be refused
/// before the cluster stops for it, and leave no record.
fn assert_recreation_refused(nodes: &[Node], settings: &SoakSettings, into: &str) {
    let recreation = vec![
        format!("DROP SINK {SINK}"),
        format!("CREATE SINK {SINK} FROM sink_forwarded {into}"),
    ];
    let (operation, body) = topology_request(TopologyVersion::BASELINE, recreation);
    wait_for(
        "the recreation of a sink to be refused",
        settings.recovery_ceiling,
        || {
            let Ok((status, response)) = crate::view_reads::http_post(0, OPERATIONS_PATH, &body)
            else {
                return false;
            };
            assert_ne!(status, 202, "soak: the recreation was admitted: {response}");
            status == 422 && response.contains("under a new name")
        },
    );
    let record = operation_path(operation);
    wait_for(
        "the refused recreation to have no record",
        settings.recovery_ceiling,
        || {
            let Ok(response) = nodes[0].bounded_http_get(
                &record,
                64 * 1_024,
                Instant::now() + SOAK_HTTP_OPERATION_TIMEOUT,
                BoundedHttpAuthorization::ConsoleBearer,
            ) else {
                return false;
            };
            assert_ne!(
                response.status,
                200,
                "soak: the refused recreation left a record: {}",
                String::from_utf8_lossy(&response.body)
            );
            response.status == 404
        },
    );
}

/// Apply `statements` to the topology `parent` through the public API, and wait until every node
/// runs the result. Returns the migration's cut, the last checkpoint of `parent`.
pub(super) fn migrate_topology(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    parent: TopologyVersion,
    statements: Vec<String>,
) -> DurableCheckpointStatus {
    let operation = admit_migration(nodes, live, parent, statements);
    migration_cut(&finish_migration(nodes, live, settings, parent, operation))
}

/// Have the cluster admit `statements` as a change of the topology `parent`.
pub(super) fn admit_migration(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    parent: TopologyVersion,
    statements: Vec<String>,
) -> TopologyOperationId {
    let (operation, body) = topology_request(parent, statements);
    let admission_ceiling = Duration::from_secs(120);
    let admitted_by = Instant::now() + admission_ceiling;
    // A request whose response is lost may still have been admitted: read its exact operation id
    // before retrying the same payload while checkpoints contend for admission.
    wait_for(
        "the topology migration to be admitted",
        admission_ceiling,
        || {
            live();
            assert_running_nodes(nodes);
            let remaining = admitted_by.saturating_duration_since(Instant::now());
            nodes[0]
                .http_request(
                    "POST",
                    OPERATIONS_PATH,
                    Some(&body),
                    remaining.min(Duration::from_secs(45)),
                )
                .is_some()
                || operation_status(&nodes[0], operation).is_some()
        },
    );
    operation
}

/// Wait until every node runs what the admitted `operation` makes of the topology `parent`, or it
/// aborted, and return its last status.
fn finish_migration(
    nodes: &mut [Node],
    live: &mut dyn FnMut(),
    settings: &SoakSettings,
    parent: TopologyVersion,
    operation: TopologyOperationId,
) -> TopologyAdmissionStatus {
    let target = parent.successor().expect("a successor topology version");
    let mut last = None;
    wait_for(
        "every node to run the migrated topology",
        settings.recovery_ceiling,
        || {
            live();
            assert_running_nodes(nodes);
            let Some(status) = operation_status(&nodes[0], operation) else {
                return false;
            };
            let phase = status.phase;
            last = Some(status);
            match phase {
                TopologyAdmissionPhase::Aborted { .. } => true,
                TopologyAdmissionPhase::Active => every_node_runs(nodes, target),
                _ => false,
            }
        },
    );
    last.expect("the operation has a status")
}

/// The checkpoint after which an active migration changed the topology.
fn migration_cut(status: &TopologyAdmissionStatus) -> DurableCheckpointStatus {
    assert_eq!(
        status.phase,
        TopologyAdmissionPhase::Active,
        "soak: the topology migration did not complete: {status:?}"
    );
    let cut = status.cut.as_ref();
    let attempt = &cut
        .expect("an active migration is bound to its cut")
        .inventory
        .attempt;
    eprintln!(
        "soak: migration active on every node after cut {}",
        attempt.checkpoint_id
    );
    DurableCheckpointStatus {
        checkpoint_id: attempt.checkpoint_id,
        epoch: attempt.epoch,
    }
}

fn every_node_runs(nodes: &[Node], topology: TopologyVersion) -> bool {
    let version = topology.get();
    nodes
        .iter()
        .all(|node| topology_versions(node) == Some((version, version)) && node.is_ready())
}

/// Require two durable checkpoints after `checkpoint`, and return the second.
pub(super) fn two_checkpoints_after(
    nodes: &mut [Node],
    settings: &SoakSettings,
    checkpoint: DurableCheckpointStatus,
) -> DurableCheckpointStatus {
    let deadline = Instant::now() + settings.recovery_ceiling;
    let label = format!("two checkpoints after {}", checkpoint.checkpoint_id);
    let first = wait_for_converged_durable_checkpoint(nodes, deadline, &label, Some(checkpoint));
    wait_for_converged_durable_checkpoint(nodes, deadline, &label, Some(first))
}

/// Wait until every produced id has reached the destination, then stop the oracle.
pub(crate) fn wait_for_delivery(
    mut oracle: Oracle,
    ids: Range<u64>,
    recovery_ceiling: Duration,
) -> BTreeMap<u64, u32> {
    // A recovery round can be in flight when the producer stops.
    let caught_up = wait_until(recovery_ceiling + Duration::from_secs(60), || {
        oracle.assert_running();
        oracle.missing(ids.clone()).0 == 0
    });
    if !caught_up {
        let (missing, sample) = oracle.missing(ids.clone());
        panic!(
            "{missing} of the produced ids {ids:?} never reached the destination, first {sample:?}"
        );
    }
    oracle.finish()
}
