//! Readers of an acknowledging session: a durable `JetStream` pull consumer and a core
//! subscription. Each forwards messages, with their ack handles on the `JetStream` path, to
//! `poll_batch`.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_nats::jetstream::{self, consumer::pull};
use crossfire::{mpsc, MAsyncTx};
use futures_util::StreamExt;
use tokio::sync::{watch, Notify};
use tracing::{debug, warn};

use super::{entropy_now, fetch_backoff, poll_consumer_lag, shutdown_requested, Incoming};
use crate::nats::metrics::NatsSourceMetrics;

pub(super) struct JsReader {
    pub(super) consumer: jetstream::consumer::Consumer<pull::Config>,
    pub(super) tx: MAsyncTx<mpsc::Array<Incoming>>,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) consecutive_errors: Arc<AtomicU32>,
    pub(super) data_ready: Arc<Notify>,
    pub(super) metrics: NatsSourceMetrics,
    pub(super) batch_size: usize,
    pub(super) max_wait: Duration,
    /// `Duration::ZERO` disables the poll.
    pub(super) lag_poll_interval: Duration,
    pub(super) requires_ack: bool,
}

impl JsReader {
    pub(super) async fn run(self) {
        let Self {
            consumer,
            tx,
            mut shutdown,
            consecutive_errors,
            data_ready,
            metrics,
            batch_size,
            max_wait,
            lag_poll_interval,
            requires_ack,
        } = self;

        let mut last_lag_poll = Instant::now();

        loop {
            if shutdown_requested(&shutdown) {
                break;
            }
            let fetch_result = tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                r = consumer.fetch().max_messages(batch_size).expires(max_wait).messages() => r,
            };

            let mut stream = match fetch_result {
                Ok(s) => s,
                Err(e) => {
                    let errs = consecutive_errors.fetch_add(1, Ordering::AcqRel) + 1;
                    metrics.record_fetch_error();
                    warn!(
                        error = %e,
                        consecutive_errors = errs,
                        "nats fetch() errored; backing off",
                    );
                    let backoff = fetch_backoff(errs, entropy_now());
                    tokio::select! {
                        biased;
                        _ = shutdown.changed() => break,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    continue;
                }
            };

            let mut forwarded = 0usize;
            let mut stream_errors = 0usize;
            loop {
                let msg_result = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return,
                    r = stream.next() => match r {
                        Some(r) => r,
                        None => break,
                    },
                };
                let msg = match msg_result {
                    Ok(m) => m,
                    Err(e) => {
                        metrics.record_fetch_error();
                        stream_errors += 1;
                        warn!(error = %e, "nats message error");
                        continue;
                    }
                };
                let payload = msg.payload.clone();
                let incoming = Incoming {
                    payload,
                    ack: requires_ack.then_some(msg),
                };
                let send_result = tokio::select! {
                    biased;
                    _ = shutdown.changed() => return,
                    result = tx.send(incoming) => result,
                };
                if send_result.is_err() {
                    debug!("nats reader: downstream channel closed");
                    return;
                }
                forwarded += 1;
            }

            // Reset on progress; an iteration with only errors counts
            // as one failure; idle iterations don't bump.
            if forwarded > 0 {
                consecutive_errors.store(0, Ordering::Release);
                data_ready.notify_one();
            } else if stream_errors > 0 {
                let errs = consecutive_errors.fetch_add(1, Ordering::AcqRel) + 1;
                let backoff = fetch_backoff(errs, entropy_now());
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    () = tokio::time::sleep(backoff) => {}
                }
            }

            if let Some(lag) =
                poll_consumer_lag(&consumer, lag_poll_interval, &mut last_lag_poll).await
            {
                metrics.set_consumer_lag(lag);
            }
        }
    }
}

pub(super) struct CoreReader {
    pub(super) subscriber: async_nats::Subscriber,
    pub(super) tx: MAsyncTx<mpsc::Array<Incoming>>,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) data_ready: Arc<Notify>,
}

impl CoreReader {
    pub(super) async fn run(self) {
        let Self {
            mut subscriber,
            tx,
            mut shutdown,
            data_ready,
        } = self;

        loop {
            if shutdown_requested(&shutdown) {
                break;
            }
            let msg = tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                m = subscriber.next() => match m {
                    Some(m) => m,
                    None => break,
                },
            };
            let incoming = Incoming {
                payload: msg.payload,
                ack: None,
            };
            let send_result = tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                result = tx.send(incoming) => result,
            };
            if send_result.is_err() {
                break;
            }
            data_ready.notify_one();
        }
        // Wake the coordinator so it observes the now-disconnected channel immediately instead
        // of treating a terminated Core subscription as an indefinitely idle source.
        data_ready.notify_one();
    }
}
