//! Rows of several input channels, across a restart that reads the channels in another order.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::{ConnectorConfig, ConnectorInfo};
use laminar_connectors::connector::{
    DeliveryGuarantee, SourceBatch, SourceConnector, SourceConsistency, SourceContract,
    SourceInputMode, SourcePosition, SourceRowPositionCapability, SourceRowPositions, SourceStart,
    SourceTopology,
};
use laminar_connectors::error::ConnectorError;

use super::tests::{descriptor, input_batch};
use super::{
    NativeProcessFunction, ProcessActivation, ProcessActivationResult, ProcessCallback,
    TimerOperation, ValueMutation, ValueState,
};
use crate::engine_metrics::EngineMetrics;
use crate::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal};
use crate::{DbError, LaminarDB};

const CONNECTOR: &str = "two-channel-log";
const CHANNELS: [&str; 2] = ["left", "right"];
const SECOND_US: i64 = 1_000_000;
/// The source's `WATERMARK` delay.
const DELAY_US: i64 = 5 * SECOND_US;

/// Account, amount and event time. The amounts of one test are distinct powers of two, so a total
/// tells which rows it holds, and that it holds each of them once.
type LogRow = (&'static str, i64, i64);

struct TwoChannelLog {
    rows: [Vec<LogRow>; 2],
    produced: [AtomicUsize; 2],
    starts: AtomicUsize,
    fails_last_row: AtomicBool,
}

impl TwoChannelLog {
    fn new(left: &[LogRow], right: &[LogRow]) -> Arc<Self> {
        Arc::new(Self {
            rows: [left.to_vec(), right.to_vec()],
            produced: [AtomicUsize::new(0), AtomicUsize::new(0)],
            starts: AtomicUsize::new(0),
            fails_last_row: AtomicBool::new(false),
        })
    }

    fn produce_until(&self, left: usize, right: usize) {
        self.produced[0].store(left, Ordering::Release);
        self.produced[1].store(right, Ordering::Release);
    }
}

struct LogReader {
    log: Arc<TwoChannelLog>,
    offsets: [usize; 2],
    /// The channel that is read to its end first. It changes with every start.
    first_channel: usize,
}

#[async_trait]
impl SourceConnector for LogReader {
    fn contract(&self, _: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        Ok(SourceContract::new(
            SourceConsistency::Replayable,
            SourceTopology::Singleton,
            SourceInputMode::AppendOnly,
        )
        .with_row_positions(SourceRowPositionCapability::OrderedDeterministic))
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        if let SourcePosition::Resume { checkpoint, .. } = request.into_parts().1 {
            for (offset, channel) in self.offsets.iter_mut().zip(CHANNELS) {
                *offset = checkpoint.get_offset(channel).unwrap().parse().unwrap();
            }
        }
        self.first_channel = self.log.starts.fetch_add(1, Ordering::AcqRel) % 2;
        Ok(())
    }

    async fn poll_batch(&mut self, _: usize) -> Result<Option<SourceBatch>, ConnectorError> {
        for channel in [self.first_channel, 1 - self.first_channel] {
            let offset = self.offsets[channel];
            if offset == self.log.produced[channel].load(Ordering::Acquire) {
                continue;
            }
            self.offsets[channel] += 1;
            let position =
                SourceRowPositions::of_sequences(CHANNELS[channel].as_bytes(), &[offset as u64])?;
            let row = input_batch(&[self.log.rows[channel][offset]]);
            let batch = SourceBatch::positioned(row, position)?;
            return Ok(Some(batch.with_checkpoint(self.checkpoint())));
        }
        Ok(None)
    }

    fn schema(&self) -> SchemaRef {
        descriptor().input_schema
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        let mut checkpoint = SourceCheckpoint::new();
        for (offset, channel) in self.offsets.iter().zip(CHANNELS) {
            checkpoint.set_offset(channel, offset.to_string());
        }
        checkpoint
            .set_input_channels(CHANNELS.map(|channel| channel.as_bytes().to_vec()).to_vec())
            .unwrap();
        checkpoint
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }
}

/// Sums the amounts of an account. A timer publishes the total when the watermark reaches the
/// account's last row, less the delay.
struct Totals(Arc<TwoChannelLog>);

impl NativeProcessFunction for Totals {
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        let last_amount = self.0.rows.iter().flatten().map(|row| row.1).max();
        Ok(activations
            .iter()
            .map(|activation| {
                let before = match activation.state {
                    ValueState::Value(total) => total,
                    ValueState::Absent | ValueState::Null => 0,
                };
                let ProcessCallback::Input(row) = &activation.callback else {
                    let account = activation.key_text.as_ref();
                    return ProcessActivationResult {
                        activation_id: activation.id,
                        output: vec![input_batch(&[(account, before, activation.event_time_us)])],
                        value: ValueMutation::Unchanged,
                        timers: Vec::new(),
                        error: None,
                    };
                };
                let amount = row.column(1).as_primitive::<Int64Type>().value(0);
                if Some(amount) == last_amount && self.0.fails_last_row.load(Ordering::Acquire) {
                    return ProcessActivationResult::failed(activation.id, "not yet");
                }
                ProcessActivationResult {
                    activation_id: activation.id,
                    output: Vec::new(),
                    value: ValueMutation::Set(before + amount),
                    timers: vec![TimerOperation::Set {
                        name: "publish".into(),
                        at_us: activation.event_time_us - DELAY_US,
                    }],
                    error: None,
                }
            })
            .collect())
    }
}

struct Pipeline {
    db: Arc<LaminarDB>,
    metrics: Arc<EngineMetrics>,
    output: SubscriptionPortal,
}

impl Pipeline {
    async fn start(
        path: &std::path::Path,
        log: &Arc<TwoChannelLog>,
        idle_timeout: Option<Duration>,
    ) -> Self {
        let connector = Arc::clone(log);
        let mut builder = LaminarDB::builder()
            .storage_dir(path)
            .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
                interval_ms: None,
                ..Default::default()
            })
            .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
            .register_connector(move |registry| {
                registry.register_source(
                    CONNECTOR,
                    ConnectorInfo {
                        schema_capabilities:
                            laminar_connectors::schema::resolution::SchemaCapabilities::declared(
                                false,
                            ),
                        name: CONNECTOR.into(),
                        display_name: "Two-channel log".into(),
                        version: "1".into(),
                        is_source: true,
                        is_sink: false,
                        config_keys: Vec::new(),
                    },
                    Arc::new(move |_| {
                        Ok(Box::new(LogReader {
                            log: Arc::clone(&connector),
                            offsets: [0, 0],
                            first_channel: 0,
                        }))
                    }),
                )
            });
        if let Some(timeout) = idle_timeout {
            builder = builder.source_idle_timeout(timeout);
        }
        let db = builder.build().await.unwrap();
        let metrics = Arc::new(EngineMetrics::new(&prometheus::Registry::new()));
        db.set_engine_metrics(Arc::clone(&metrics));
        db.execute(&format!(
            "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) \
             FROM \"{CONNECTOR}\""
        ))
        .await
        .unwrap();
        let mut binding = descriptor();
        binding.timer_names = vec!["publish".into()];
        binding.output_schema = Arc::clone(&binding.input_schema);
        db.register_native_process_function(
            "activity",
            "events",
            binding,
            Arc::new(Totals(Arc::clone(log))),
        )
        .await
        .unwrap();
        let output = db
            .open_subscription("activity", None, SubscribeStart::Tail)
            .await
            .unwrap();
        db.start().await.unwrap();
        Self {
            db,
            metrics,
            output,
        }
    }

    /// Wait until the output holds every expected account, total and event time.
    async fn expect_output(&mut self, expected: &[LogRow]) {
        let mut missing = expected.to_vec();
        let published = tokio::time::timeout(Duration::from_secs(10), async {
            while !missing.is_empty() {
                let frame = self.output.next_frame().await.unwrap();
                if let PortalFrame::Batch { batch, .. } = frame {
                    missing.retain(|row| !holds(&batch, *row));
                }
            }
        })
        .await;
        assert!(published.is_ok(), "never published {missing:?}");
    }

    async fn wait_for_fault(&self) -> String {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(fault) = self.db.last_fault() {
                    return fault;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap()
    }

    /// Rows dropped as late at the source, and at the function.
    fn late_rows(&self) -> (u64, u64) {
        let at_function = &self.metrics.flow.process_late_rows_total;
        (
            self.metrics.events_dropped.get(),
            at_function.with_label_values(&["activity"]).get(),
        )
    }
}

fn holds(batch: &RecordBatch, (account, total, ts_us): LogRow) -> bool {
    let accounts = batch.column(0).as_string::<i32>();
    let totals = batch.column(1).as_primitive::<Int64Type>();
    let times = batch.column(2).as_primitive::<TimestampMicrosecondType>();
    (0..batch.num_rows()).any(|row| {
        accounts.value(row) == account && totals.value(row) == total && times.value(row) == ts_us
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_out_of_order_within_the_delay_are_applied_once_after_a_failure() {
    let at = |second: i64| second * SECOND_US;
    let log = TwoChannelLog::new(
        &[
            ("a", 1, at(12)),
            ("b", 2, at(10)),
            ("a", 4, at(14)),
            ("b", 8, at(11)),
            ("a", 16, at(30)),
            ("b", 512, at(30)),
        ],
        &[
            ("b", 32, at(13)),
            ("a", 64, at(12)),
            ("b", 128, at(15)),
            ("b", 256, at(30)),
        ],
    );
    let directory = tempfile::tempdir().unwrap();
    let mut first = Pipeline::start(directory.path(), &log, None).await;
    log.produce_until(2, 1);
    first.expect_output(&[("a", 1, at(7))]).await;
    assert!(first.db.checkpoint().await.unwrap().success);
    // The rows after the checkpoint are applied and then lost with the pipeline.
    log.fails_last_row.store(true, Ordering::Release);
    log.produce_until(6, 4);
    let fault = first.wait_for_fault().await;
    assert!(fault.contains("could not process a row"), "{fault}");
    let _ = first.db.shutdown().await;
    drop(first);

    log.fails_last_row.store(false, Ordering::Release);
    let mut second = Pipeline::start(directory.path(), &log, None).await;
    second
        .expect_output(&[
            ("a", 1 + 4 + 16 + 64, at(25)),
            ("b", 2 + 8 + 32 + 128 + 256 + 512, at(25)),
        ])
        .await;
    assert_eq!(second.late_rows(), (0, 0));
    second.db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_channel_idle_at_the_checkpoint_resumes_at_the_restored_watermark() {
    let at = |second: i64| second * SECOND_US;
    let log = TwoChannelLog::new(
        &[("a", 1, at(100))],
        &[
            ("b", 2, at(10)),
            ("late", 4, at(20)),
            ("on time", 8, at(99)),
        ],
    );
    let idle_timeout = Duration::from_millis(100);
    let directory = tempfile::tempdir().unwrap();
    let mut first = Pipeline::start(directory.path(), &log, Some(idle_timeout)).await;
    log.produce_until(0, 1);
    tokio::time::sleep(5 * idle_timeout).await;
    // Only an idle right channel lets the watermark follow the left one past its row.
    log.produce_until(1, 1);
    first.expect_output(&[("a", 1, at(95))]).await;
    assert!(first.db.checkpoint().await.unwrap().success);
    first.db.shutdown().await.unwrap();
    drop(first);

    let mut second = Pipeline::start(directory.path(), &log, Some(idle_timeout)).await;
    log.produce_until(1, 3);
    second.expect_output(&[("on time", 8, at(95))]).await;
    // A source watermark behind the function's would have let the late row through to it.
    assert_eq!(second.late_rows(), (1, 0));
    second.db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_far_future_row_makes_no_other_row_late_and_stops_nothing() {
    let at = |second: i64| second * SECOND_US;
    // Year 2100. The clock-skew guard keeps it out of the watermark.
    let far_future = at(4_102_444_800);
    let log = TwoChannelLog::new(
        &[
            ("future", 1, far_future),
            ("a", 2, at(100)),
            ("a", 4, at(110)),
        ],
        &[("b", 8, at(100)), ("b", 16, at(110))],
    );
    let directory = tempfile::tempdir().unwrap();
    let mut first = Pipeline::start(directory.path(), &log, None).await;
    log.produce_until(2, 1);
    first
        .expect_output(&[("a", 2, at(95)), ("b", 8, at(95))])
        .await;
    assert!(first.db.checkpoint().await.unwrap().success);
    assert_eq!(first.late_rows(), (0, 0));
    first.db.shutdown().await.unwrap();
    drop(first);

    let mut second = Pipeline::start(directory.path(), &log, None).await;
    log.produce_until(3, 2);
    second
        .expect_output(&[("a", 6, at(105)), ("b", 24, at(105))])
        .await;
    assert!(second.db.checkpoint().await.unwrap().success);
    assert_eq!(second.late_rows(), (0, 0));
    second.db.shutdown().await.unwrap();
}
