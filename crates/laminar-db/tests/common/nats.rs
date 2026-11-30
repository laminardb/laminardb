//! The NATS server of `crates/laminar-connectors/tests/docker-compose.nats.yml`.

use std::time::Duration;

use async_nats::jetstream::{
    self,
    stream::{Config as StreamConfig, SubjectTransform},
};

pub const NATS_URL: &str = "nats://127.0.0.1:4222";

/// A JetStream context, or `None` when the server is unreachable and `LAMINAR_REQUIRE_NATS=1`
/// is not set.
pub async fn broker() -> Option<jetstream::Context> {
    match tokio::time::timeout(Duration::from_secs(3), async_nats::connect(NATS_URL)).await {
        Ok(Ok(client)) => Some(jetstream::new(client)),
        _ if std::env::var("LAMINAR_REQUIRE_NATS").is_ok_and(|value| value == "1") => {
            panic!("NATS is required but {NATS_URL} is unreachable")
        }
        _ => {
            eprintln!("skipping: NATS not reachable");
            None
        }
    }
}

/// A stream whose subject transform stores `<subject>.<key>` as `<subject>.<partition>.<key>` over
/// `partitions` partitions.
pub fn partitioned_stream(name: String, subject: &str, partitions: u32) -> StreamConfig {
    StreamConfig {
        name,
        subjects: vec![format!("{subject}.*")],
        subject_transform: Some(SubjectTransform {
            source: format!("{subject}.*"),
            destination: format!("{subject}.{{{{partition({partitions},1)}}}}.{{{{wildcard(1)}}}}"),
        }),
        ..Default::default()
    }
}
