//! Process functions over replayable sources on one node.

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

use super::each_activation::{Activation, EachActivation, Proposal};
use super::named_output_tests::{letters, subscribe, Letter};
use super::state_column_tests::run_version;
use super::tests::{
    descriptor, input_batch, received_rows, rename_state, wait_for_fault, wait_until, SlowTicks,
    TICK_US,
};
use super::{LateRowPolicy, ProcessFunctionDescriptor};
use crate::subscription::{SubscribeStart, SubscriptionPortal};
use crate::{DbError, LaminarDB};

const SOURCE: &str = "process-replay-probe";
pub(super) const EVENTS: &str = "CREATE SOURCE events (account VARCHAR NOT NULL, \
     amount BIGINT NOT NULL, ts TIMESTAMP NOT NULL, \
     WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) FROM \"process-replay-probe\"";

fn contract(consistency: SourceConsistency) -> SourceContract {
    SourceContract::new(
        consistency,
        SourceTopology::Singleton,
        SourceInputMode::AppendOnly,
    )
}

pub(super) struct Probe {
    contract: parking_lot::Mutex<SourceContract>,
    pub(super) available: AtomicU64,
    starts: parking_lot::Mutex<Vec<u64>>,
    amounts: parking_lot::Mutex<Vec<i64>>,
    fail_second: AtomicBool,
    /// The poll for the last batch waits here twice: to say that it is open, and to go on.
    last_poll: Option<tokio::sync::Barrier>,
    batches: Vec<arrow::array::RecordBatch>,
}

impl Probe {
    fn new(consistency: SourceConsistency) -> Arc<Self> {
        Arc::new(Self::with_batches(
            consistency,
            vec![
                input_batch(&[("a", 60, 100_000)]),
                input_batch(&[("a", 50, 100_050)]),
            ],
        ))
    }

    /// A source that can replay `rows`, each of them a batch.
    pub(super) fn with_rows(rows: &[(&str, i64, i64)]) -> Arc<Self> {
        let batches = rows.iter().map(|row| input_batch(&[*row])).collect();
        Arc::new(Self::with_batches(SourceConsistency::Replayable, batches))
    }

    pub(super) fn with_batches(
        consistency: SourceConsistency,
        batches: Vec<arrow::array::RecordBatch>,
    ) -> Self {
        Self {
            contract: parking_lot::Mutex::new(contract(consistency)),
            available: AtomicU64::new(0),
            starts: parking_lot::Mutex::new(Vec::new()),
            amounts: parking_lot::Mutex::new(Vec::new()),
            fail_second: AtomicBool::new(false),
            last_poll: None,
            batches,
        }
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
        if self.cursor + 1 == self.probe.batches.len() as u64 {
            if let Some(gate) = &self.probe.last_poll {
                gate.wait().await;
                gate.wait().await;
            }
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

impl EachActivation for Sum {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let amount = activation.amount.expect("the function sets no timer");
        let mut amounts = self.probe.amounts.lock();
        assert!(amounts.len() < 8);
        amounts.push(amount);
        drop(amounts);
        if amount == 50 && self.probe.fail_second.swap(false, Ordering::AcqRel) {
            return Err(DbError::Pipeline("replay probe failure".into()));
        }
        let total = activation.state.unwrap_or(0) + self.factor * amount;
        let output = input_batch(&[(&activation.key, total, activation.event_time_us)]);
        Ok(Proposal {
            output: vec![output],
            state: Some(Some(total)),
            ..Proposal::default()
        })
    }
}

pub(super) fn binding() -> ProcessFunctionDescriptor {
    let mut binding = descriptor();
    binding.timer_names.clear();
    binding.output_schema = Arc::clone(&binding.input_schema);
    binding
}

pub(super) async fn database(
    path: &std::path::Path,
    probe: &Arc<Probe>,
    delivery: DeliveryGuarantee,
) -> Arc<LaminarDB> {
    let db = database_without_source(path, probe, delivery).await;
    db.execute(EVENTS).await.unwrap();
    db
}

pub(super) async fn database_without_source(
    path: &std::path::Path,
    probe: &Arc<Probe>,
    delivery: DeliveryGuarantee,
) -> Arc<LaminarDB> {
    let probe = Arc::clone(probe);
    LaminarDB::builder()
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
        .unwrap()
}

pub(super) async fn next_total(portal: &mut SubscriptionPortal) -> i64 {
    received_rows(portal, 1).await[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

pub(super) async fn register(db: &LaminarDB, probe: &Arc<Probe>) -> Result<(), DbError> {
    register_sum(db, probe, "activity").await
}

/// Register a function that publishes the running total of each account as `output`.
pub(super) async fn register_sum(
    db: &LaminarDB,
    probe: &Arc<Probe>,
    output: &str,
) -> Result<(), DbError> {
    let handler = Arc::new(Sum {
        probe: Arc::clone(probe),
        factor: 1,
    });
    db.register_native_process_function(output, "events", binding(), handler)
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
    db.execute(super::tests::KAFKA_SOURCE).await.unwrap();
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
    wait_for_fault(&first).await;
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
    assert_eq!(probe.amounts.lock().as_slice(), &[60, 50, 50]);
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

    let other_state = ProcessFunctionDescriptor {
        state_schema: rename_state(&upgraded.state_schema),
        ..upgraded.clone()
    };
    let refused = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    refused
        .register_native_process_function("activity", "events", other_state, handler.clone())
        .await
        .unwrap();
    let error = refused.start().await.unwrap_err();
    assert!(error.to_string().contains("identity"), "{error}");
    let _ = refused.shutdown().await;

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

/// A key counts from its latest row, or from the checkpoint when that was taken without a TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ttl_is_added_changed_and_removed_over_the_committed_state() {
    let directory = tempfile::tempdir().unwrap();
    let runs = [
        (None, ("a", 1, 100_000), 1),
        (Some(10), ("a", 2, 109_000), 3),
        (Some(20), ("a", 4, 120_000), 7),
        (Some(10), ("a", 8, 130_000), 8),
        (None, ("a", 16, 900_000), 24),
    ];
    let batches = runs.iter().map(|(_, row, _)| input_batch(&[*row]));
    let probe = Arc::new(Probe::with_batches(
        SourceConsistency::Replayable,
        batches.collect(),
    ));
    for (run, (ttl_ms, _, total)) in (1..).zip(runs) {
        let version = ProcessFunctionDescriptor {
            state_ttl: ttl_ms.map(Duration::from_millis),
            ..binding()
        };
        let totals = run_version(directory.path(), &probe, version, run, 1).await;
        assert_eq!(totals.unwrap(), [total], "run {run}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_covers_late_rows_once_their_dead_letters_are_published() {
    let directory = tempfile::tempdir().unwrap();
    let mut probe = Probe::new(SourceConsistency::Replayable);
    // A batch of late rows alone moves the source's cursor as well.
    Arc::get_mut(&mut probe).unwrap().batches[1] = input_batch(&[("a", 50, 1_000)]);
    let start = async || {
        let db = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
        let binding = ProcessFunctionDescriptor {
            late_row_policy: LateRowPolicy::DeadLetter,
            ..binding()
        };
        let handler = Arc::new(Sum {
            probe: Arc::clone(&probe),
            factor: 1,
        });
        db.register_native_process_function("activity", "events", binding, handler)
            .await
            .unwrap();
        db.start().await.unwrap();
        db
    };
    let first = start().await;
    let mut activity = subscribe(&first, "activity").await;
    let mut dead_letters = subscribe(&first, "activity_dead_letter").await;
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut activity).await, 60);
    probe.available.store(2, Ordering::Release);
    let late = letters(&received_rows(&mut dead_letters, 1).await);
    assert_eq!(late, [Letter::late_row("a", 50, 1_000)]);
    assert!(first.checkpoint().await.unwrap().success);
    first.shutdown().await.unwrap();
    drop((activity, dead_letters, first));

    let second = start().await;
    assert!(second.checkpoint().await.unwrap().success);
    second.shutdown().await.unwrap();
    assert_eq!(probe.starts.lock().as_slice(), &[0, 2]);
    assert_eq!(probe.amounts.lock().as_slice(), &[60]);
}

/// Batches of which the second makes `ticks` timers of key `a` due, one after the other.
fn catch_up_batches(ticks: usize) -> Vec<arrow::array::RecordBatch> {
    let gap_us = i64::try_from(ticks).unwrap() * TICK_US;
    vec![
        input_batch(&[("a", 1, 0)]),
        input_batch(&[("b", 1, gap_us)]),
    ]
}

async fn ticking_database(
    path: &std::path::Path,
    batches: Vec<arrow::array::RecordBatch>,
    last_poll: Option<tokio::sync::Barrier>,
) -> (Arc<LaminarDB>, Arc<Probe>, Arc<SlowTicks>) {
    let mut probe = Probe::new(SourceConsistency::Replayable);
    let fixture = Arc::get_mut(&mut probe).unwrap();
    fixture.batches = batches;
    fixture.last_poll = last_poll;
    probe
        .available
        .store(probe.batches.len() as u64, Ordering::Release);
    let db = database(path, &probe, DeliveryGuarantee::AtLeastOnce).await;
    let handler = Arc::new(SlowTicks::default());
    db.register_native_process_function(
        "activity",
        "events",
        SlowTicks::descriptor(),
        Arc::clone(&handler) as _,
    )
    .await
    .unwrap();
    db.start().await.unwrap();
    (db, probe, handler)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_does_not_wait_for_a_timer_catch_up_and_a_restart_continues_it() {
    const TICKS: usize = 1_000;
    let directory = tempfile::tempdir().unwrap();
    let (first, _, before) =
        ticking_database(directory.path(), catch_up_batches(TICKS), None).await;
    before.begin().await;
    assert!(first.checkpoint().await.unwrap().success);
    assert!(before.fired() < TICKS);
    first.shutdown().await.unwrap();
    drop(first);

    let (second, _, after) =
        ticking_database(directory.path(), catch_up_batches(TICKS), None).await;
    let last_tick_us = i64::try_from(TICKS).unwrap() * TICK_US;
    wait_until(|| after.times_of("a").last() == Some(&last_tick_us)).await;
    second.shutdown().await.unwrap();

    let (before, after) = (before.times_of("a"), after.times_of("a"));
    let from_the_cut = before
        .iter()
        .position(|fired_at| fired_at + TICK_US == after[0]);
    assert!(
        from_the_cut.is_some(),
        "{} after {}",
        after[0],
        before.len()
    );
    assert!(after.windows(2).all(|pair| pair[1] == pair[0] + TICK_US));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_saves_a_row_that_waits_for_the_timers_of_its_key() {
    const TICKS: usize = 2_000;
    let directory = tempfile::tempdir().unwrap();
    let mut batches = catch_up_batches(TICKS);
    let after_the_gap_us = i64::try_from(TICKS).unwrap() * TICK_US;
    batches.push(input_batch(&[("a", 1, after_the_gap_us)]));
    let gate = tokio::sync::Barrier::new(2);
    let (first, probe, before) =
        ticking_database(directory.path(), batches.clone(), Some(gate)).await;
    let gate = probe.last_poll.as_ref().unwrap();
    gate.wait().await;
    before.begin().await;
    // The barrier follows the row that the open poll returns.
    let (checkpoint, ()) = tokio::join!(first.checkpoint(), async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        gate.wait().await;
    });
    assert!(checkpoint.unwrap().success);
    assert!(before.fired() < TICKS);
    assert_eq!(before.rows_of("a"), [0]);
    first.shutdown().await.unwrap();
    drop(first);

    let (second, probe, after) = ticking_database(directory.path(), batches, None).await;
    wait_until(|| !after.rows_of("a").is_empty()).await;
    assert_eq!(probe.starts.lock().as_slice(), &[3]);
    assert_eq!(after.rows_of("a"), [after_the_gap_us]);
    let ticks = after.times_of("a");
    assert_eq!(ticks.last(), Some(&after_the_gap_us));
    assert!(ticks.windows(2).all(|pair| pair[1] == pair[0] + TICK_US));
    assert_eq!(second.last_fault(), None);
    second.shutdown().await.unwrap();
}
