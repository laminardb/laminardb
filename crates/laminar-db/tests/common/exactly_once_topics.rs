//! The topics an exactly-once Kafka sink writes and commits to, on the broker of
//! `tests/docker/compose.yml`, and a reader of what they hold.

use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};

const DEFAULT_BROKERS: &str = "127.0.0.1:19092";
/// Partitions of every topic but the commit topic.
pub const PARTITIONS: i32 = 3;

/// `LAMINAR_KAFKA_BROKERS`, which must be reachable when set, or the default local address when a
/// broker answers there.
pub fn broker() -> Option<String> {
    let configured = std::env::var("LAMINAR_KAFKA_BROKERS").ok();
    let brokers = configured.clone().unwrap_or_else(|| DEFAULT_BROKERS.into());
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("probe consumer");
    match consumer.fetch_metadata(None, Duration::from_secs(10)) {
        Ok(metadata) if !metadata.brokers().is_empty() => Some(brokers),
        _ if configured.is_some() => panic!("configured Kafka broker '{brokers}' is unreachable"),
        _ => {
            eprintln!("skipping: no Kafka broker at {DEFAULT_BROKERS}");
            None
        }
    }
}

/// Create `topics` with [`PARTITIONS`] partitions each, and the compacted `commits` topic.
pub async fn create_topics(brokers: &str, topics: &[&str], commits: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .expect("admin");
    let mut all: Vec<_> = topics
        .iter()
        .map(|name| NewTopic::new(name, PARTITIONS, TopicReplication::Fixed(1)))
        .collect();
    all.push(
        NewTopic::new(commits, 1, TopicReplication::Fixed(1)).set("cleanup.policy", "compact"),
    );
    for result in admin
        .create_topics(&all, &AdminOptions::new())
        .await
        .expect("create")
    {
        result.expect("create topic");
    }
}

/// Every record of `topic` read with `isolation`, as `(key, value)` in partition order.
pub fn read_topic(brokers: &str, topic: &str, isolation: &str) -> Vec<(String, Option<String>)> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set(
            "group.id",
            format!("exactly-once-verify-{}", uuid::Uuid::new_v4()),
        )
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("isolation.level", isolation)
        .create()
        .expect("verifier");
    let mut assignment = TopicPartitionList::new();
    for partition in 0..PARTITIONS {
        assignment
            .add_partition_offset(topic, partition, Offset::Beginning)
            .unwrap();
    }
    consumer.assign(&assignment).unwrap();
    let mut records = Vec::new();
    let mut ended = 0;
    let deadline = Instant::now() + Duration::from_secs(30);
    while ended < PARTITIONS {
        assert!(Instant::now() < deadline, "verifier timed out");
        match consumer.poll(Duration::from_millis(200)) {
            Some(Ok(message)) => records.push((
                String::from_utf8_lossy(message.key().unwrap_or_default()).into_owned(),
                message
                    .payload()
                    .map(|value| String::from_utf8_lossy(value).into_owned()),
            )),
            Some(Err(rdkafka::error::KafkaError::PartitionEOF(_))) => ended += 1,
            Some(Err(error)) => panic!("verifier: {error}"),
            None => {}
        }
    }
    records
}
