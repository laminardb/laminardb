//! Kafka exactly-once: every node stages its rows in the checkpoint, and the leader publishes the
//! rows of every node for one checkpoint, with a marker in a compacted commit topic, in one
//! transaction. The oracle reads the output topic from the beginning with `read_committed`, so any
//! row a transaction ever committed twice is counted twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use tokio::runtime::Runtime;

use super::{setting, Destination, Observed, Oracle};
use crate::kill_rejoin::EVENTS_INGESTED;
use crate::{kafka_create_compacted_topic, kafka_create_topic, JoinDelivery};

/// Of each output topic. Pinned in this sink, so every node routes a row over the same partitions.
pub(crate) const OUTPUT_PARTITIONS: i32 = 4;
/// How long a reader may take to reach the end of the output topic once it is stopped.
const DRAIN_DEADLINE: Duration = Duration::from_secs(60);

pub(super) struct KafkaExactlyOnce {
    brokers: String,
}

impl KafkaExactlyOnce {
    pub(super) fn from_environment() -> Self {
        Self {
            brokers: setting("LAMINAR_SOAK_KAFKA_SOURCE_BROKERS", None),
        }
    }

    /// The `INTO` clause of a `CREATE SINK` that writes Avro to `topic`.
    pub(super) fn avro_sink_into_sql(&self, topic: &str, registry: &SchemaRegistry) -> String {
        format!(
            "INTO KAFKA ({options}, 'schema.registry.url' = '{registry}') FORMAT AVRO",
            options = exactly_once_options(&self.brokers, topic),
            registry = registry.url,
        )
    }

    pub(super) fn spawn_avro_oracle(&self, topic: &str) -> Oracle {
        self.spawn_reader(topic, |observed, payload| observed.count(avro_id(payload)))
    }

    fn spawn_reader(&self, topic: &str, observe: fn(&Observed, &[u8])) -> Oracle {
        let (brokers, topic) = (self.brokers.clone(), topic.to_owned());
        Oracle::spawn(move |observed, stop| {
            read_output(&brokers, &topic, &stop, |payload| {
                observe(&observed, payload);
            });
        })
    }
}

const SCHEMA_ID: u8 = 1;

/// A schema registry in which every subject holds a record of one `long`, the `id`.
pub(super) struct SchemaRegistry {
    url: String,
    _runtime: Runtime,
}

impl SchemaRegistry {
    pub(super) fn serve() -> Self {
        let runtime = Runtime::new().expect("schema registry runtime");
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("bind the schema registry");
        let address = listener.local_addr().expect("schema registry address");
        let row = r#"{"type":"record","name":"row","fields":[{"name":"id","type":"long"}]}"#;
        let latest =
            serde_json::json!({"id": SCHEMA_ID, "version": 1, "schemaType": "AVRO", "schema": row});
        let subjects = axum::Router::new().fallback(move || async move { axum::Json(latest) });
        runtime.spawn(async move { axum::serve(listener, subjects).await });
        Self {
            url: format!("http://{address}"),
            _runtime: runtime,
        }
    }
}

/// Avro writes a `long` as a zigzag varint, which doubles an id and is odd for a negative number.
fn avro_id(payload: &[u8]) -> u64 {
    let varint = payload
        .strip_prefix(&[0, 0, 0, 0, SCHEMA_ID])
        .expect("an Avro row begins with its schema id");
    let (last, rest) = varint.split_last().expect("an Avro row holds an id");
    assert!(
        rest.len() < 9 && *last < 0x80 && rest.iter().all(|byte| *byte >= 0x80),
        "an Avro row holds one id and nothing else: {payload:?}"
    );
    let bytes = varint.iter().rev();
    let zigzag = bytes.fold(0, |value, byte| value << 7 | u64::from(byte & 0x7f));
    assert_eq!(zigzag % 2, 0, "sink output carries a negative id");
    zigzag / 2
}

pub(crate) fn exactly_once_into_sql(brokers: &str, topic: &str) -> String {
    format!("INTO KAFKA ({})", exactly_once_options(brokers, topic))
}

fn exactly_once_options(brokers: &str, topic: &str) -> String {
    format!(
        "'bootstrap.servers' = '{brokers}', 'topic' = '{topic}', \
         'commit.topic' = '{commits}', 'partition.count' = '{OUTPUT_PARTITIONS}'",
        commits = commit_topic(topic),
    )
}

pub(crate) fn commit_topic(topic: &str) -> String {
    format!("{topic}-commits")
}

/// The sink properties that make the rows of `topic` exactly-once.
pub(crate) fn exactly_once_properties(topic: &str) -> String {
    format!(
        r#""commit.topic" = "{commits}"
"partition.count" = "{OUTPUT_PARTITIONS}"
"#,
        commits = commit_topic(topic),
    )
}

impl Destination for KafkaExactlyOnce {
    fn connector(&self) -> &'static str {
        "kafka"
    }

    fn delivery(&self) -> JoinDelivery {
        JoinDelivery::ExactlyOnce
    }

    /// Exactly-once rows are staged on each node and produced by the leader, so no sink counter
    /// grows per node; each node reads its share of the source and stages what it reads.
    fn written_metric(&self) -> &'static str {
        EVENTS_INGESTED
    }

    fn format(&self) -> Option<&'static str> {
        Some("json")
    }

    fn name(&self, run_id: &str) -> String {
        format!("soak-sink-out-{run_id}")
    }

    fn sink_properties(&self, topic: &str) -> String {
        format!(
            r#""bootstrap.servers" = "{brokers}"
topic = "{topic}"
{exactly_once}"#,
            brokers = self.brokers,
            exactly_once = exactly_once_properties(topic),
        )
    }

    fn create(&self, topic: &str) {
        kafka_create_topic(&self.brokers, topic, OUTPUT_PARTITIONS);
        kafka_create_compacted_topic(&self.brokers, &commit_topic(topic), 1);
    }

    /// Topics are named per run and stay on the broker, which other runs share.
    fn delete(&self, _topic: &str) {}

    fn spawn_oracle(&self, topic: &str) -> Oracle {
        self.spawn_reader(topic, Observed::add)
    }
}

/// Read the topic from its beginning until `stop`, and then on to the end of every partition.
pub(crate) fn read_output(
    brokers: &str,
    topic: &str,
    stop: &AtomicBool,
    mut record: impl FnMut(&[u8]),
) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", format!("soak-reader-{topic}"))
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()
        .expect("output reader");
    let mut assignment = TopicPartitionList::new();
    for partition in 0..OUTPUT_PARTITIONS {
        assignment
            .add_partition_offset(topic, partition, Offset::Beginning)
            .expect("assign an output partition");
    }
    consumer
        .assign(&assignment)
        .expect("assign the output partitions");
    while !stop.load(Ordering::Acquire) {
        poll_once(&consumer, &mut record);
    }
    // Every expected row may already be seen while another one sits later in a partition, so the
    // counts are final only at the end of each partition.
    let ends = (0..OUTPUT_PARTITIONS)
        .map(|partition| {
            consumer
                .fetch_watermarks(topic, partition, Duration::from_secs(10))
                .expect("output partition watermarks")
        })
        .collect::<Vec<_>>();
    let deadline = Instant::now() + DRAIN_DEADLINE;
    while !read_to(&consumer, topic, &ends) {
        assert!(
            Instant::now() < deadline,
            "the output reader did not reach the end of {topic} within {DRAIN_DEADLINE:?}"
        );
        poll_once(&consumer, &mut record);
    }
}

fn poll_once(consumer: &BaseConsumer, record: &mut impl FnMut(&[u8])) {
    match consumer.poll(Duration::from_millis(250)) {
        Some(Ok(message)) => {
            record(message.payload().expect("an output row has a value"));
        }
        Some(Err(error)) => eprintln!("soak: Kafka output poll: {error}"),
        None => {}
    }
}

/// Whether the consumer's position has reached `ends`, each partition's `(low, high)` watermarks.
/// The position, unlike the last record's offset, also steps over transaction markers.
fn read_to(consumer: &BaseConsumer, topic: &str, ends: &[(i64, i64)]) -> bool {
    let Ok(position) = consumer.position() else {
        return false;
    };
    (0..OUTPUT_PARTITIONS)
        .zip(ends)
        .all(|(partition, &(low, high))| {
            high <= low
                || matches!(
                    position.find_partition(topic, partition).map(|entry| entry.offset()),
                    Some(Offset::Offset(offset)) if offset >= high
                )
        })
}
