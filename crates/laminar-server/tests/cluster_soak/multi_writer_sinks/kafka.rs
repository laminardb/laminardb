//! Kafka exactly-once: every node stages its rows in the checkpoint, and the leader publishes the
//! rows of every node for one checkpoint, with a marker in a compacted commit topic, in one
//! transaction. The oracle reads the output topic from the beginning with `read_committed`, so any
//! row a transaction ever committed twice is counted twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};

use super::{setting, Destination, Oracle};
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

    /// The `INTO` clause of a `CREATE SINK` that targets `topic`.
    pub(super) fn sink_into_sql(&self, topic: &str) -> String {
        exactly_once_into_sql(&self.brokers, topic)
    }
}

pub(crate) fn exactly_once_into_sql(brokers: &str, topic: &str) -> String {
    format!(
        "INTO KAFKA ('bootstrap.servers' = '{brokers}', 'topic' = '{topic}', \
         'commit.topic' = '{commits}', 'partition.count' = '{OUTPUT_PARTITIONS}')",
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
        let (brokers, topic) = (self.brokers.clone(), topic.to_owned());
        Oracle::spawn(move |observed, stop| {
            read_output(&brokers, &topic, &stop, |payload| observed.add(payload));
        })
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
