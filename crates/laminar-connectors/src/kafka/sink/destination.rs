//! What the sink needs from its topics, checked where it uses them and before a running cluster adds
//! it.

use std::time::Duration;

use rdkafka::producer::{FutureProducer, Producer};
use rdkafka::ClientConfig;
use tracing::info;

use crate::connector::ConnectorTaskOwner;
use crate::error::ConnectorError;
use crate::kafka::metadata_error::{fetch_error, invalid_response, topic_error};
use crate::kafka::sink_config::KafkaSinkConfig;
use crate::kafka::topic_config;

use super::failure::producer_creation_error;

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Check the topics as strictly as a start does, without letting the broker create a missing one.
pub(super) async fn check(
    config: &KafkaSinkConfig,
    task_owner: &ConnectorTaskOwner,
) -> Result<(), ConnectorError> {
    let mut client = config.to_rdkafka_config();
    client.set("allow.auto.create.topics", "false");
    let producer = client
        .create()
        .map_err(|error| producer_creation_error("topic check", &error))?;
    routed_partitions(config, task_owner, producer).await?;
    if let Some(commit_topic) = &config.commit_topic {
        let connection = config.connection_rdkafka_config();
        require_compacted(&connection, commit_topic, LOOKUP_TIMEOUT).await?;
    }
    Ok(())
}

/// The partitions that records are routed over: `partition.count`, or every one of the topic.
pub(super) async fn routed_partitions(
    config: &KafkaSinkConfig,
    task_owner: &ConnectorTaskOwner,
    producer: FutureProducer,
) -> Result<i32, ConnectorError> {
    let guard = task_owner
        .track()
        .expect("live Kafka sink must admit its metadata lookup");
    let topic = config.topic.clone();
    let lookup = tokio::task::spawn_blocking(move || {
        // The producer is dropped before the guard, and never on an async worker.
        let (_guard, producer) = (guard, producer);
        partition_count(&producer, &topic)
    });
    let partitions = lookup.await.map_err(|error| {
        ConnectorError::Internal(format!(
            "Kafka metadata worker for topic '{}' failed: {error}",
            config.topic
        ))
    })??;
    if let Some(pinned) = config.partition_count.filter(|pinned| partitions < *pinned) {
        return Err(ConnectorError::ConfigurationError(format!(
            "Kafka topic '{}' has {partitions} partitions but partition.count is {pinned}; keyed \
             records would route to partitions that do not exist",
            config.topic
        )));
    }
    let routed_partitions = config.partition_count.unwrap_or(partitions);
    info!(
        topic = %config.topic,
        partitions,
        routed_partitions,
        "queried topic partition count from broker"
    );
    Ok(routed_partitions)
}

fn partition_count(producer: &FutureProducer, topic: &str) -> Result<i32, ConnectorError> {
    let metadata = producer
        .client()
        .fetch_metadata(Some(topic), LOOKUP_TIMEOUT)
        .map_err(|error| fetch_error(topic, &error))?;
    let topic_metadata = metadata
        .topics()
        .iter()
        .find(|candidate| candidate.name() == topic)
        .ok_or_else(|| invalid_response(topic, "metadata response omitted the topic"))?;
    if let Some(error) = topic_metadata.error() {
        return Err(topic_error(topic, error.into()));
    }
    i32::try_from(topic_metadata.partitions().len())
        .ok()
        .filter(|count| *count > 0)
        .ok_or_else(|| invalid_response(topic, "broker returned no partitions"))
}

/// Without compaction, retention could delete a sink's newest commit marker.
pub(super) async fn require_compacted(
    connection: &ClientConfig,
    commit_topic: &str,
    timeout: Duration,
) -> Result<(), ConnectorError> {
    let settings = topic_config::describe_topic(connection, commit_topic, timeout).await?;
    if topic_config::is_compact_only(&settings) {
        return Ok(());
    }
    Err(ConnectorError::ConfigurationError(format!(
        "Kafka commit topic '{commit_topic}' must have cleanup.policy=compact so each sink's \
         newest marker is never removed"
    )))
}
