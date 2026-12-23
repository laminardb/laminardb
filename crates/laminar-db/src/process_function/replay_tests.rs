//! At-least-once process functions over replayable sources on one node.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::Int64Array;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use laminar_connectors::checkpoint::SourceCheckpoint;
use laminar_connectors::config::{ConnectorConfig, ConnectorInfo};
use laminar_connectors::connector::{
    DeliveryGuarantee, SourceBatch, SourceConnector, SourceConsistency, SourceContract,
    SourceInputMode, SourcePosition, SourceStart, SourceTopology,
};
use laminar_connectors::error::ConnectorError;
use laminar_connectors::registry::ConnectorRegistry;

use super::tests::{descriptor, input_batch};
use super::{
    NativeProcessFunction, ProcessActivation, ProcessActivationResult, ProcessCallback,
    ProcessFunctionDescriptor, TimerOperation, ValueMutation, ValueState,
};
use crate::subscription::{PortalFrame, SubscribeStart, SubscriptionPortal};
use crate::{DbError, LaminarDB};

const SOURCE: &str = "process-replay-probe";

fn contract(consistency: SourceConsistency) -> SourceContract {
    SourceContract::new(
        consistency,
        SourceTopology::Singleton,
        SourceInputMode::AppendOnly,
    )
}

struct Probe {
    contract: parking_lot::Mutex<SourceContract>,
    available: AtomicU64,
    starts: parking_lot::Mutex<Vec<u64>>,
    activations: parking_lot::Mutex<Vec<u64>>,
    fail_second: AtomicBool,
    /// The poll for the second batch waits here twice: to say that it is open, and to go on.
    second_poll: Option<tokio::sync::Barrier>,
    batches: Vec<arrow::array::RecordBatch>,
}

impl Probe {
    fn new(consistency: SourceConsistency) -> Arc<Self> {
        Arc::new(Self {
            contract: parking_lot::Mutex::new(contract(consistency)),
            available: AtomicU64::new(0),
            starts: parking_lot::Mutex::new(Vec::new()),
            activations: parking_lot::Mutex::new(Vec::new()),
            fail_second: AtomicBool::new(false),
            second_poll: None,
            batches: vec![
                input_batch(&[("a", 60, 100_000)]),
                input_batch(&[("a", 50, 100_050)]),
            ],
        })
    }

    fn register(self: &Arc<Self>, registry: &ConnectorRegistry) -> Result<(), ConnectorError> {
        let probe = Arc::clone(self);
        registry.register_source(
            SOURCE,
            ConnectorInfo {
                schema_capabilities:
                    laminar_connectors::schema::resolution::SchemaCapabilities::declared(false),
                name: SOURCE.into(),
                display_name: "Replay probe".into(),
                version: "1".into(),
                is_source: true,
                is_sink: false,
                config_keys: Vec::new(),
            },
            Arc::new(move |_| {
                Ok(Box::new(ReplaySource {
                    contract: *probe.contract.lock(),
                    probe: Arc::clone(&probe),
                    cursor: 0,
                }))
            }),
        )
    }
}

struct ReplaySource {
    contract: SourceContract,
    probe: Arc<Probe>,
    cursor: u64,
}

#[async_trait]
impl SourceConnector for ReplaySource {
    fn contract(&self, _: &ConnectorConfig) -> Result<SourceContract, ConnectorError> {
        Ok(self.contract)
    }

    async fn start(&mut self, request: SourceStart) -> Result<(), ConnectorError> {
        self.cursor = match request.into_parts().1 {
            SourcePosition::Initial => 0,
            SourcePosition::Resume { checkpoint, .. } => checkpoint
                .get_offset("cursor")
                .and_then(|cursor| cursor.parse::<u64>().ok())
                .filter(|cursor| {
                    usize::try_from(*cursor).is_ok_and(|cursor| cursor <= self.probe.batches.len())
                })
                .ok_or_else(|| {
                    ConnectorError::ConfigurationError("invalid replay probe cursor".into())
                })?,
            SourcePosition::Initialized { .. } => {
                return Err(ConnectorError::ConfigurationError(
                    "replay probe does not support topology startup".into(),
                ));
            }
        };
        let mut starts = self.probe.starts.lock();
        assert!(starts.len() < 8);
        starts.push(self.cursor);
        Ok(())
    }

    async fn poll_batch(&mut self, _: usize) -> Result<Option<SourceBatch>, ConnectorError> {
        if self.cursor >= self.probe.available.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some(records) = self
            .probe
            .batches
            .get(usize::try_from(self.cursor).map_err(|_| {
                ConnectorError::ConfigurationError("replay probe cursor overflow".into())
            })?)
        else {
            return Ok(None);
        };
        if let Some(gate) = self.probe.second_poll.as_ref().filter(|_| self.cursor == 1) {
            gate.wait().await;
            gate.wait().await;
        }
        let batch = SourceBatch::new(records.clone());
        self.cursor += 1;
        Ok(Some(batch.with_checkpoint(self.checkpoint())))
    }

    fn schema(&self) -> SchemaRef {
        descriptor().input_schema
    }

    fn checkpoint(&self) -> SourceCheckpoint {
        let mut checkpoint = SourceCheckpoint::new();
        checkpoint.set_offset("cursor", self.cursor.to_string());
        checkpoint
            .set_input_channels(vec![b"events".to_vec()])
            .unwrap();
        checkpoint
    }

    async fn close(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }
}

struct Sum {
    probe: Arc<Probe>,
    factor: i64,
}

impl NativeProcessFunction for Sum {
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        activations
            .iter()
            .map(|activation| {
                let ProcessCallback::Input(records) = &activation.callback else {
                    panic!("timer-free fixture received a timer callback");
                };
                let mut ids = self.probe.activations.lock();
                assert!(ids.len() < 8);
                ids.push(activation.id);
                drop(ids);
                let amount = records
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0);
                if amount == 50 && self.probe.fail_second.swap(false, Ordering::AcqRel) {
                    return Err(DbError::Pipeline("replay probe failure".into()));
                }
                let prior = match activation.state {
                    ValueState::Absent => 0,
                    ValueState::Value(value) => value,
                    ValueState::Null => panic!("replay probe stored null state"),
                };
                let total = prior + self.factor * amount;
                Ok(ProcessActivationResult {
                    activation_id: activation.id,
                    value: ValueMutation::Set(total),
                    timers: Vec::new(),
                    output: vec![input_batch(&[(
                        &activation.key_text,
                        total,
                        activation.event_time_us,
                    )])],
                    error: None,
                })
            })
            .collect()
    }
}

fn binding() -> ProcessFunctionDescriptor {
    let mut binding = descriptor();
    binding.timer_names.clear();
    binding.output_schema = Arc::clone(&binding.input_schema);
    binding
}

async fn database(
    path: &std::path::Path,
    probe: &Arc<Probe>,
    delivery: DeliveryGuarantee,
) -> Arc<LaminarDB> {
    let probe = Arc::clone(probe);
    let db = LaminarDB::builder()
        .source_idle_timeout(Duration::from_millis(1))
        .pipeline_batch_window(Duration::from_millis(50))
        .pipeline_drain_budget_ns(10_000_000)
        .storage_dir(path)
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .delivery_guarantee(delivery)
        .register_connector(move |registry| probe.register(registry))
        .build()
        .await
        .unwrap();
    db.execute(&format!(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM \"{SOURCE}\""
    ))
    .await
    .unwrap();
    db
}

async fn next_total(portal: &mut SubscriptionPortal) -> i64 {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(frame) = portal.next_frame().await {
            if let PortalFrame::Batch { batch, .. } = frame {
                return batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0);
            }
        }
        panic!("replay probe subscription ended");
    })
    .await
    .unwrap()
}

async fn register(db: &LaminarDB, probe: &Arc<Probe>) -> Result<(), DbError> {
    db.register_native_process_function(
        "activity",
        "events",
        binding(),
        Arc::new(Sum {
            probe: Arc::clone(probe),
            factor: 1,
        }),
    )
    .await
}

#[tokio::test]
async fn a_refused_source_leaves_the_name_free_and_is_never_started() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Ephemeral);
    let db = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    let error = register(&db, &probe).await.unwrap_err();
    assert!(error.to_string().contains("cannot be replayed"), "{error}");
    assert!(db.process_functions().is_empty());
    assert!(probe.starts.lock().is_empty());

    *probe.contract.lock() = contract(SourceConsistency::Replayable);
    register(&db, &probe).await.unwrap();
    db.start().await.unwrap();
    db.shutdown().await.unwrap();
    assert_eq!(probe.starts.lock().as_slice(), &[0]);
}

#[tokio::test]
async fn startup_checks_the_source_again_before_starting_it() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Replayable);
    let db = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    register(&db, &probe).await.unwrap();
    *probe.contract.lock() = contract(SourceConsistency::Ephemeral);
    let error = db.start().await.unwrap_err();
    assert!(error.to_string().contains("cannot be replayed"), "{error}");
    assert!(probe.starts.lock().is_empty());
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn best_effort_accepts_a_source_that_cannot_be_replayed() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Ephemeral);
    let db = database(directory.path(), &probe, DeliveryGuarantee::BestEffort).await;
    register(&db, &probe).await.unwrap();
    db.start().await.unwrap();
    db.shutdown().await.unwrap();
    assert_eq!(probe.starts.lock().as_slice(), &[0]);
}

#[tokio::test]
async fn another_source_does_not_affect_admission() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Replayable);
    let db = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    db.execute("CREATE SOURCE other FROM GENERATOR ('max.rows' = '1')")
        .await
        .unwrap();
    register(&db, &probe).await.unwrap();
    db.start().await.unwrap();
    db.shutdown().await.unwrap();
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn a_kafka_source_is_admitted_before_its_broker_is_reached() {
    let directory = tempfile::tempdir().unwrap();
    let db = LaminarDB::builder()
        .storage_dir(directory.path())
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
        .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .build()
        .await
        .unwrap();
    db.execute(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM KAFKA ('bootstrap.servers' = '127.0.0.1:1', 'group.id' = 'process-admission', \
         'topic' = 'events', 'startup.mode' = 'earliest') FORMAT JSON",
    )
    .await
    .unwrap();
    register(&db, &Probe::new(SourceConsistency::Replayable))
        .await
        .unwrap();
    db.shutdown().await.unwrap();
}

#[cfg(feature = "files")]
#[tokio::test]
async fn a_file_source_is_admitted_before_its_directory_exists() {
    let directory = tempfile::tempdir().unwrap();
    let db = LaminarDB::builder()
        .storage_dir(directory.path().join("checkpoint"))
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig::default())
        .delivery_guarantee(DeliveryGuarantee::AtLeastOnce)
        .build()
        .await
        .unwrap();
    let input = directory.path().join("absent-input");
    let path = input.to_string_lossy().replace('\\', "/");
    db.execute(&format!(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM FILES ('path' = '{path}') FORMAT JSON"
    ))
    .await
    .unwrap();
    register(&db, &Probe::new(SourceConsistency::Replayable))
        .await
        .unwrap();
    assert!(!input.exists());
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_activation_is_replayed_over_the_committed_state() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Replayable);
    let first = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    register(&first, &probe).await.unwrap();
    let mut portal = first
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    first.start().await.unwrap();
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 60);
    assert!(first.checkpoint().await.unwrap().success);
    probe.fail_second.store(true, Ordering::Release);
    probe.available.store(2, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(5), async {
        while first.last_fault().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(first
        .shutdown()
        .await
        .unwrap_err()
        .to_string()
        .contains("replay probe failure"));
    drop(portal);
    drop(first);

    let restored = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    register(&restored, &probe).await.unwrap();
    let mut portal = restored
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    restored.start().await.unwrap();
    assert_eq!(next_total(&mut portal).await, 110);
    restored.shutdown().await.unwrap();
    assert_eq!(probe.starts.lock().as_slice(), &[0, 1]);
    assert_eq!(probe.activations.lock().as_slice(), &[0, 1, 1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_handler_continues_the_committed_state() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(SourceConsistency::Replayable);
    let first = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    register(&first, &probe).await.unwrap();
    let mut portal = first
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    first.start().await.unwrap();
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 60);
    assert!(first.checkpoint().await.unwrap().success);
    first.shutdown().await.unwrap();
    drop(portal);
    drop(first);

    let mut upgraded = binding();
    upgraded.implementation_digest = "b".repeat(64);
    upgraded.timer_names.push("tick".into());
    upgraded.limits.max_batch_rows /= 2;
    let handler = Arc::new(Sum {
        probe: Arc::clone(&probe),
        factor: 2,
    });

    let refused = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    let mut other_state = upgraded.clone();
    other_state.value_state_name.push('x');
    refused
        .register_native_process_function(
            "activity",
            "events",
            other_state,
            Arc::clone(&handler) as _,
        )
        .await
        .unwrap();
    let error = refused.start().await.unwrap_err();
    assert!(error.to_string().contains("identity"), "{error}");
    let _ = refused.shutdown().await;
    drop(refused);

    let second = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    second
        .register_native_process_function("activity", "events", upgraded, handler)
        .await
        .unwrap();
    let mut portal = second
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    second.start().await.unwrap();
    probe.available.store(2, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 160);
    second.shutdown().await.unwrap();
}

const TICK_US: i64 = 1_000;

/// One slow timer callback for every period the watermark passes.
#[derive(Default)]
struct SlowTicks(AtomicU64);

impl NativeProcessFunction for SlowTicks {
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        Ok(activations
            .iter()
            .map(|activation| {
                if matches!(activation.callback, ProcessCallback::Timer { .. }) {
                    std::thread::sleep(Duration::from_millis(1));
                    self.0.fetch_add(1, Ordering::AcqRel);
                }
                ProcessActivationResult {
                    activation_id: activation.id,
                    value: ValueMutation::Set(0),
                    timers: vec![TimerOperation::Set {
                        name: "tick".into(),
                        at_us: activation.event_time_us + TICK_US,
                    }],
                    output: Vec::new(),
                    error: None,
                }
            })
            .collect())
    }
}

/// A pipeline whose second row makes `ticks` timers due, one after the other.
async fn ticking_database(
    path: &std::path::Path,
    ticks: u64,
    second_poll: Option<tokio::sync::Barrier>,
) -> (Arc<LaminarDB>, Arc<Probe>, Arc<SlowTicks>) {
    let mut probe = Probe::new(SourceConsistency::Replayable);
    let fixture = Arc::get_mut(&mut probe).unwrap();
    fixture.batches = vec![
        input_batch(&[("a", 1, 0)]),
        input_batch(&[("b", 1, i64::try_from(ticks).unwrap() * TICK_US)]),
    ];
    fixture.second_poll = second_poll;
    probe.available.store(2, Ordering::Release);
    let db = database(path, &probe, DeliveryGuarantee::AtLeastOnce).await;
    let mut binding = binding();
    binding.timer_names = vec!["tick".into()];
    binding.limits.max_timer_callbacks_per_step = 16;
    let handler = Arc::new(SlowTicks::default());
    db.register_native_process_function("activity", "events", binding, Arc::clone(&handler) as _)
        .await
        .unwrap();
    db.start().await.unwrap();
    (db, probe, handler)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_waits_for_a_timer_catch_up_longer_than_its_timeout() {
    const TICKS: u64 = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let (db, _, ticks) = ticking_database(directory.path(), TICKS, None).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while ticks.0.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    assert!(db
        .checkpoint_with_timeout(Duration::from_millis(200))
        .await
        .is_err());
    assert!(ticks.0.load(Ordering::Acquire) < TICKS);
    assert_eq!(db.last_fault(), None);

    assert!(db.checkpoint().await.unwrap().success);
    assert_eq!(ticks.0.load(Ordering::Acquire), TICKS);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_overtaken_by_a_timer_catch_up_is_skipped() {
    const TICKS: u64 = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let gate = tokio::sync::Barrier::new(2);
    let (db, probe, ticks) = ticking_database(directory.path(), TICKS, Some(gate)).await;
    let gate = probe.second_poll.as_ref().unwrap();
    gate.wait().await;
    // The barrier follows the row that the open poll returns, and that row makes the timers due.
    let (overtaken, ()) = tokio::join!(
        db.checkpoint_with_timeout(Duration::from_millis(1_500)),
        async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            gate.wait().await;
        }
    );
    let error = overtaken.unwrap_err();
    assert!(error.to_string().contains("timer_catch_up"), "{error}");
    assert!(ticks.0.load(Ordering::Acquire) < TICKS);

    assert!(db.checkpoint().await.unwrap().success);
    assert_eq!(ticks.0.load(Ordering::Acquire), TICKS);
    assert_eq!(db.last_fault(), None);
    db.shutdown().await.unwrap();
}
