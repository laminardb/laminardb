//! NATS JetStream: every node publishes to one subject captured by a file-backed stream with three
//! replicas, the sink's durability minimum, and waits for each publish acknowledgement. The oracle
//! drains the stream through a durable consumer and acknowledges each message after counting it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, consumer, stream};
use futures_util::StreamExt as _;

use super::{block_on, setting, Destination, Observed, Oracle};

const ORACLE_CONSUMER: &str = "soak-oracle";
const DUPLICATE_WINDOW: Duration = Duration::from_secs(300);
/// Longer than a soak, so nothing expires unread, and short enough that a replay source runs its
/// checks for a stream with replicas and `max_age`.
const MAX_AGE: Duration = Duration::from_secs(15 * 60);

#[derive(Clone)]
pub(crate) struct Nats {
    url: String,
}

impl Nats {
    pub(crate) fn from_environment() -> Self {
        Self {
            url: setting("LAMINAR_SOAK_NATS_URL", Some("nats://127.0.0.1:14222")),
        }
    }

    pub(crate) async fn context(&self) -> Result<jetstream::Context, async_nats::ConnectError> {
        Ok(jetstream::new(async_nats::connect(&self.url).await?))
    }

    /// Connector properties naming `stream` and the subject a connector publishes to or reads.
    pub(crate) fn stream_properties(&self, stream: &str, subject: &str) -> String {
        format!(
            r#"servers = "{url}"
mode = "jetstream"
stream = "{stream}"
subject = "{subject}"
"#,
            url = self.url,
        )
    }

    /// A stream as `create` makes, whose subject transform stores `<subject>.<key>` as
    /// `<subject>.<partition>.<key>` over `partitions` partitions.
    pub(crate) fn create_partitioned(&self, stream: &str, partitions: u32) {
        let keyed = format!("{}.*", subject(stream));
        self.create_file_stream(stream::Config {
            name: stream.to_owned(),
            subjects: vec![keyed.clone()],
            subject_transform: Some(stream::SubjectTransform {
                destination: format!(
                    "{}.{{{{partition({partitions},1)}}}}.{{{{wildcard(1)}}}}",
                    subject(stream)
                ),
                source: keyed,
            }),
            ..stream::Config::default()
        });
    }

    /// Create `config` as a file-backed stream with three replicas, the sink's durability minimum.
    /// Its duplicate window outlasts a publisher's retries of one message id, and its messages
    /// expire after `MAX_AGE`.
    fn create_file_stream(&self, config: stream::Config) {
        block_on(async {
            self.context()
                .await
                .expect("connect to NATS")
                .create_stream(stream::Config {
                    storage: stream::StorageType::File,
                    num_replicas: 3,
                    duplicate_window: DUPLICATE_WINDOW,
                    max_age: MAX_AGE,
                    ..config
                })
                .await
                .expect("create the stream");
        });
    }
}

pub(crate) fn subject(stream: &str) -> String {
    format!("soak.sink.{stream}")
}

impl Destination for Nats {
    fn connector(&self) -> &'static str {
        "nats"
    }

    fn written_metric(&self) -> &'static str {
        "laminardb_nats_sink_records_total"
    }

    fn format(&self) -> Option<&'static str> {
        Some("json")
    }

    fn name(&self, run_id: &str) -> String {
        format!("SOAK_SINK_{}", run_id.replace('-', "_"))
    }

    fn sink_properties(&self, stream: &str) -> String {
        self.stream_properties(stream, &subject(stream))
    }

    fn create(&self, stream: &str) {
        self.create_file_stream(stream::Config {
            name: stream.to_owned(),
            subjects: vec![subject(stream)],
            ..stream::Config::default()
        });
    }

    fn delete(&self, stream: &str) {
        block_on(async {
            if let Ok(context) = self.context().await {
                let _ = context.delete_stream(stream).await;
            }
        });
    }

    fn spawn_oracle(&self, stream: &str) -> Oracle {
        let (nats, stream) = (self.clone(), stream.to_owned());
        Oracle::spawn(move |observed, stop| block_on(consume(nats, stream, observed, stop)))
    }
}

/// A reconnect redelivers the messages read but not yet acknowledged, which can add duplicates
/// but never hide a loss.
async fn consume(nats: Nats, stream: String, observed: Observed, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Acquire) {
        let Ok(mut messages) = open_consumer(&nats, &stream).await else {
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        };
        while !stop.load(Ordering::Acquire) {
            let Ok(next) = tokio::time::timeout(Duration::from_millis(250), messages.next()).await
            else {
                continue;
            };
            let Some(Ok(message)) = next else {
                break;
            };
            observed.add(&message.payload);
            if message.ack().await.is_err() {
                break;
            }
        }
    }
}

async fn open_consumer(
    nats: &Nats,
    stream: &str,
) -> Result<consumer::pull::Stream, Box<dyn std::error::Error + Send + Sync>> {
    let consumer = nats
        .context()
        .await?
        .get_stream(stream)
        .await?
        .get_or_create_consumer(
            ORACLE_CONSUMER,
            consumer::pull::Config {
                durable_name: Some(ORACLE_CONSUMER.to_owned()),
                ack_policy: consumer::AckPolicy::Explicit,
                ..consumer::pull::Config::default()
            },
        )
        .await?;
    Ok(consumer.messages().await?)
}
