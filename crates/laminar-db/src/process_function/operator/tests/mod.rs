//! One operator behaves the same with a native handler and with a worker.

mod expiry;
mod named_outputs;
mod processing_time;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use prometheus::IntCounter;

use super::timers::due_timers;
use super::{FunctionCounters, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{GraphExecutionMode, GraphOperator, InputFrontier, OperatorCheckpoint};
use crate::process_function::each_activation::{Activation, EachActivation, Proposal};
use crate::process_function::named_output_tests::alerts;
use crate::process_function::tests::{activity_rows, descriptor, input_batch, output_row, totals};
use crate::process_function::{
    ActivationRows, NamedOutputRows, NativeProcessFunction, ProcessCall, ProcessChanges,
    ProcessFunctionDescriptor, ProcessFunctionLimits, RecordError, RecordErrorPolicy, TimerChange,
    TimerOperation, DEAD_LETTER_OUTPUT,
};

const SECOND_US: i64 = 1_000_000;

/// Emits the running count twice per row and at each `tick`. The first row's amount picks the
/// time of the first tick; every tick sets the next one `period_us` later.
struct Ticking {
    period_us: i64,
}

impl EachActivation for Ticking {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let seen = activation.state.unwrap_or(0);
        let (total, copies, tick_at_us) = match activation.amount {
            Some(first_tick_us) => (seen + 1, 2, (seen == 0).then_some(first_tick_us)),
            None => (seen, 1, Some(activation.event_time_us + self.period_us)),
        };
        let output = output_row(
            &activation.key,
            "running",
            total,
            false,
            activation.event_time_us,
        );
        Ok(Proposal {
            output: vec![output; copies],
            state: Some(Some(total)),
            timers: tick_at_us
                .map(|at_us| ("tick", TimerOperation::Set { at_us }))
                .into_iter()
                .collect(),
            ..Proposal::default()
        })
    }
}

fn ticking_descriptor(limits: ProcessFunctionLimits) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        timer_names: vec!["tick".into()],
        limits,
        ..descriptor()
    }
}

pub(in crate::process_function::operator) fn install_counters(
    operator: &mut ProcessFunctionOperator,
) -> FunctionCounters {
    let counters = FunctionCounters {
        late_rows: IntCounter::new("late_rows", "late rows").unwrap(),
        skipped_records: IntCounter::new("skipped_records", "skipped records").unwrap(),
        expired_keys: IntCounter::new("expired_keys", "expired keys").unwrap(),
    };
    operator.set_counters(counters.clone());
    counters
}

/// An operator under test. A worker, when there is one, stops with the test's runtime.
struct Subject {
    runtime: &'static str,
    operator: ProcessFunctionOperator,
    counters: FunctionCounters,
    published_ms: i64,
    /// What the operator wrote to each named output, then to the dead letters.
    side_output: Vec<Vec<RecordBatch>>,
}

impl Subject {
    fn new(runtime: &'static str, mut operator: ProcessFunctionOperator) -> Self {
        let counters = install_counters(&mut operator);
        let output_count = operator.descriptor.side_outputs("").count();
        Self {
            runtime,
            operator,
            counters,
            published_ms: i64::MIN,
            side_output: vec![Vec::new(); output_count],
        }
    }

    /// One step, whose output must not be late downstream.
    async fn step(
        &mut self,
        batches: Vec<RecordBatch>,
        frontier: InputFrontier,
    ) -> Result<Vec<RecordBatch>, DbError> {
        let output = self
            .operator
            .process_with_frontiers(&[batches], &[frontier])
            .await?;
        let side_output = self.operator.take_side_output();
        for (rows, more) in self.side_output.iter_mut().zip(side_output) {
            rows.extend(more);
        }
        let published_us = self.published_ms.saturating_mul(1_000);
        let is_on_time = event_times(&output).iter().all(|at| *at >= published_us);
        assert!(is_on_time, "{}: behind {published_us}", self.runtime);
        let published = self.operator.output_frontier(frontier).watermark;
        self.published_ms = self.published_ms.max(published.unwrap_or(i64::MIN));
        Ok(output)
    }

    async fn each(binding: ProcessFunctionDescriptor, period_us: i64) -> Vec<Self> {
        Self::each_with(binding, Arc::new(Ticking { period_us })).await
    }

    #[cfg_attr(
        not(feature = "process-remote"),
        allow(clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    async fn each_with(
        binding: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
    ) -> Vec<Self> {
        let native = Self::new(
            "native",
            ProcessFunctionOperator::new(binding.clone(), Arc::clone(&handler), 4).unwrap(),
        );
        #[cfg(feature = "process-remote")]
        return vec![native, Self::worker(binding, handler).await];
        #[cfg(not(feature = "process-remote"))]
        vec![native]
    }

    #[cfg(feature = "process-remote")]
    async fn worker(
        mut binding: ProcessFunctionDescriptor,
        handler: Arc<dyn NativeProcessFunction>,
    ) -> Self {
        binding.runtime = crate::process_function::ProcessRuntime::RemoteRust;
        let (client, _, _) = crate::process_function::tests::remote_pipeline::worker_client(
            binding.clone(),
            handler,
            STEP_DEADLINE,
        )
        .await;
        Self::new(
            "worker",
            ProcessFunctionOperator::new_remote(
                binding,
                &client,
                tokio::runtime::Handle::current(),
                Arc::new(tokio::sync::Notify::new()),
                4,
            )
            .unwrap(),
        )
    }

    /// Step with this input, then without any until `is_done`. The operator keeps the mode afterwards,
    /// as in the graph.
    async fn step_until(
        &mut self,
        mode: GraphExecutionMode,
        batches: Vec<RecordBatch>,
        frontier: InputFrontier,
        is_done: impl Fn(&ProcessFunctionOperator) -> bool,
    ) -> Result<Vec<RecordBatch>, DbError> {
        self.operator.set_execution_mode(mode);
        let mut output = self.step(batches, frontier).await?;
        tokio::time::timeout(STEP_DEADLINE, async {
            while !is_done(&self.operator) {
                output.extend(self.step(Vec::new(), frontier).await?);
                tokio::task::yield_now().await;
            }
            Ok(output)
        })
        .await
        .unwrap()
    }

    /// Deliver input, then step until neither input nor a due timer is left.
    async fn deliver(
        &mut self,
        batches: Vec<RecordBatch>,
        watermark_ms: i64,
    ) -> Result<Vec<RecordBatch>, DbError> {
        self.step_until(
            GraphExecutionMode::Normal,
            batches,
            active(watermark_ms),
            ProcessFunctionOperator::wants_input,
        )
        .await
    }

    async fn deliver_before_watermark(&mut self, rows: RecordBatch) -> Vec<RecordBatch> {
        let no_watermark = InputFrontier::default();
        self.step_until(
            GraphExecutionMode::Normal,
            vec![rows],
            no_watermark,
            ProcessFunctionOperator::wants_input,
        )
        .await
        .unwrap()
    }

    /// Step until nothing is left to do at this watermark and this time.
    async fn settle(&mut self, watermark_ms: i64) -> Vec<RecordBatch> {
        let settled = self.step_until(
            GraphExecutionMode::Normal,
            Vec::new(),
            active(watermark_ms),
            is_settled,
        );
        settled.await.unwrap()
    }

    /// Deliver input, then step as a checkpoint's drain does.
    async fn drain(&mut self, batches: Vec<RecordBatch>, watermark_ms: i64) -> Vec<RecordBatch> {
        let drained = self.step_until(
            GraphExecutionMode::CheckpointDrain,
            batches,
            active(watermark_ms),
            |operator| !operator.checkpoint_drain_pending(),
        );
        drained.await.unwrap()
    }

    /// The frame of each vnode.
    fn capture_vnodes(&mut self) -> Vec<(u32, Vec<u8>)> {
        let captured = self
            .operator
            .checkpoint_vnodes(&[0, 1, 2, 3], 4, u64::MAX)
            .unwrap()
            .unwrap();
        let frames = captured.into_iter().map(|captured| {
            let frame = captured.state.unwrap();
            let frame = frame.materialize(&mut 0, u64::MAX).unwrap();
            (captured.vnode, frame.to_vec())
        });
        frames.collect()
    }

    /// Continue another subject's state.
    fn restore(&mut self, from: &mut Self) {
        let OperatorCheckpoint { data } = from.operator.checkpoint().unwrap().unwrap();
        self.operator.restore(OperatorCheckpoint { data }).unwrap();
        for (vnode, frame) in from.capture_vnodes() {
            self.operator.restore_vnode(vnode, 4, &frame).unwrap();
        }
    }
}

fn is_settled(operator: &ProcessFunctionOperator) -> bool {
    operator.wants_input() && !operator.deferred_work_is_runnable()
}

/// Counts the rows of each key and writes the count at every activation. The test picks the timers.
struct Counting(fn(&Activation) -> Vec<(&'static str, TimerOperation)>);

impl EachActivation for Counting {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let is_row = activation.amount.is_some();
        let count = activation.state.unwrap_or(0) + i64::from(is_row);
        let kind = activation.timer.as_ref().map_or("row", |timer| &timer.name);
        let (key, at_us) = (&activation.key, activation.event_time_us);
        Ok(Proposal {
            output: vec![output_row(key, kind, count, false, at_us)],
            state: is_row.then_some(Some(count)),
            timers: self.0(activation),
            ..Proposal::default()
        })
    }
}

fn set(name: &'static str, at_us: i64) -> (&'static str, TimerOperation) {
    (name, TimerOperation::Set { at_us })
}

/// What wrote each output row, with the key, its count and the time.
fn counted(output: &[RecordBatch]) -> Vec<(String, String, i64, i64)> {
    let rows = activity_rows(output).into_iter();
    rows.map(|(key, kind, count, _, at_us)| (key, kind, count, at_us))
        .collect()
}

/// The indexes and the counts of an operator are those that its keys call for.
fn assert_consistent(subject: &Subject) {
    let operator = &subject.operator;
    let (mut timers, mut checks) = (BTreeSet::new(), BTreeSet::new());
    let (mut bytes, mut key_count, mut timer_count) = (0, 0, 0);
    for (key, state) in operator.vnodes.iter().flat_map(|keys| &keys.state) {
        assert!(!state.is_empty(), "{}", subject.runtime);
        timers.extend(due_timers(key, &state.timers));
        checks.extend(state.expiry.map(|expiry| expiry.check(key.clone())));
        bytes += operator.charged_bytes(key, &state.value, &state.timers);
        key_count += 1;
        timer_count += state.timers.len();
    }
    assert_eq!(
        (&operator.timers, &operator.expiry_checks),
        (&timers, &checks)
    );
    assert_eq!(
        (
            operator.state_bytes,
            operator.key_count,
            operator.timer_count
        ),
        (bytes, key_count, timer_count),
        "{}",
        subject.runtime
    );
}

const STEP_DEADLINE: Duration = Duration::from_secs(5);

fn event_times(output: &[RecordBatch]) -> Vec<i64> {
    activity_rows(output).iter().map(|row| row.4).collect()
}

fn active(watermark_ms: i64) -> InputFrontier {
    InputFrontier {
        watermark: Some(watermark_ms),
        idle: false,
    }
}

const NEVER_US: i64 = 3_600 * SECOND_US;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_larger_than_one_step_is_applied_in_order_with_its_frontier_last() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_batch_rows: 2,
        max_input_rows: 4,
        max_output_rows: 4,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, SECOND_US).await {
        subject.deliver(Vec::new(), 1_000).await.unwrap();
        let rows = [("a", NEVER_US, 3 * SECOND_US); 5];
        let mut output = subject
            .operator
            .process_with_frontiers(
                &[vec![input_batch(&rows), input_batch(&rows)]],
                &[active(3_000)],
            )
            .await
            .unwrap();
        assert!(totals(&output).len() <= 8, "{}", subject.runtime);
        assert!(!subject.operator.wants_input());
        assert!(subject.operator.checkpoint().is_err());
        // Neither a newer graph frontier nor the one behind this input is published early.
        assert_eq!(
            subject.operator.output_frontier(active(9_000)),
            active(1_000),
            "{}",
            subject.runtime
        );

        output.extend(subject.deliver(Vec::new(), 9_000).await.unwrap());
        let expected = (1..=10)
            .flat_map(|total| [total, total])
            .collect::<Vec<_>>();
        assert_eq!(totals(&output), expected, "{}", subject.runtime);
        assert!(subject.operator.checkpoint().is_ok());
    }
}

#[tokio::test]
async fn a_step_merges_its_output_up_to_the_limit_of_one_call() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_batch_rows: 2,
        max_output_rows: 4,
        ..ProcessFunctionLimits::default()
    });
    let mut operator = ProcessFunctionOperator::new(
        binding,
        Arc::new(Ticking {
            period_us: NEVER_US,
        }),
        4,
    )
    .unwrap();
    let rows = ["a", "b", "c", "d", "e"].map(|key| (key, NEVER_US, 0));
    let output = operator
        .process_with_frontiers(&[vec![input_batch(&rows)]], &[active(0)])
        .await
        .unwrap();
    // Every activation answers with two rows, so a call of two fills the limit.
    let rows_per_batch = output.iter().map(RecordBatch::num_rows).collect::<Vec<_>>();
    assert_eq!(rows_per_batch, [4, 4, 2]);
}

#[cfg(feature = "process-remote")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_holds_the_watermark_until_the_due_timers_have_fired() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    let ticking = Arc::new(Ticking {
        period_us: SECOND_US,
    });
    let mut subject = Subject::worker(binding, ticking).await;
    let rows = ["a", "b", "c", "d", "e"].map(|key| (key, SECOND_US, 0));
    let mut input = vec![input_batch(&rows)];
    let mut row_count = 0;
    let mut published = InputFrontier::default();
    tokio::time::timeout(STEP_DEADLINE, async {
        while published != active(3_000) {
            let output = subject
                .operator
                .process_with_frontiers(&[std::mem::take(&mut input)], &[active(3_000)])
                .await
                .unwrap();
            row_count += output.iter().map(RecordBatch::num_rows).sum::<usize>();
            let earliest_us = event_times(&output).into_iter().min();
            let published_us = published.watermark.map(|watermark| watermark * 1_000);
            assert!(
                earliest_us.is_none() || earliest_us >= published_us,
                "{earliest_us:?} is late behind {published:?}"
            );
            published = subject.operator.output_frontier(active(3_000));
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Five rows answered twice and the ticks at 1, 2 and 3 seconds of five keys.
    assert_eq!(row_count, 25);
    assert!(!subject.operator.checkpoint_drain_pending());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timers_wait_for_the_last_row_delivered_ahead_of_their_frontier() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_input_rows: 1,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, NEVER_US).await {
        let rows = [
            ("a", 2 * SECOND_US, SECOND_US),
            ("a", 0, 3 * SECOND_US),
            ("a", 0, 4 * SECOND_US),
        ];
        let output = subject
            .deliver(vec![input_batch(&rows)], 2_000)
            .await
            .unwrap();
        assert_eq!(totals(&output).len(), 7, "{}", subject.runtime);
        assert_eq!(totals(&output)[6], 3, "{}", subject.runtime);
        assert_eq!(event_times(&output)[6], 2 * SECOND_US);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_above_the_byte_limit_stops_the_pipeline_without_applying_it() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_input_bytes: 64 * 1_024,
        ..ProcessFunctionLimits::default()
    });
    let oversized = "x".repeat(128 * 1_024);
    for mut subject in Subject::each(binding, SECOND_US).await {
        let error = subject
            .deliver(vec![input_batch(&[(&oversized, NEVER_US, 0)])], 0)
            .await
            .unwrap_err();
        assert!(error.requires_pipeline_halt(), "{error}");
        assert_eq!(subject.operator.key_count, 0, "{}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_behind_the_watermark_are_dropped_and_counted() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, SECOND_US).await {
        subject.deliver(Vec::new(), 1_000).await.unwrap();
        let output = subject
            .deliver(
                vec![input_batch(&[
                    ("late", NEVER_US, SECOND_US - 1),
                    ("on time", NEVER_US, SECOND_US),
                    ("on time", NEVER_US, SECOND_US - 1),
                ])],
                1_000,
            )
            .await
            .unwrap();
        let on_time = output_row("on time", "running", 1, false, SECOND_US);
        assert_eq!(
            activity_rows(&output),
            activity_rows(&[on_time.clone(), on_time]),
            "{}",
            subject.runtime
        );
        assert_eq!(subject.counters.late_rows.get(), 2, "{}", subject.runtime);
        assert_eq!(subject.operator.key_count, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_periodic_timer_catches_up_over_an_event_time_gap() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, SECOND_US).await {
        subject
            .deliver(vec![input_batch(&[("a", SECOND_US, 0)])], 0)
            .await
            .unwrap();
        let ticks = subject.deliver(Vec::new(), 5_500).await.unwrap();
        assert_eq!(
            event_times(&ticks),
            [1, 2, 3, 4, 5].map(|tick| tick * SECOND_US),
            "{}",
            subject.runtime
        );
        assert_eq!(
            subject.operator.output_frontier(active(5_500)),
            active(5_500)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn due_timers_fire_before_the_next_input() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, SECOND_US).await {
        subject
            .deliver(vec![input_batch(&[("a", SECOND_US, 0)])], 0)
            .await
            .unwrap();
        let mut ticks = subject
            .operator
            .process_with_frontiers(&[], &[active(5_500)])
            .await
            .unwrap();
        assert!(event_times(&ticks).len() <= 2, "{}", subject.runtime);
        assert!(!subject.operator.wants_input(), "{}", subject.runtime);

        // The graph may already hold rows behind a newer frontier, so this one is not applied.
        ticks.extend(subject.deliver(Vec::new(), 9_000).await.unwrap());
        assert_eq!(
            event_times(&ticks),
            [1, 2, 3, 4, 5].map(|tick| tick * SECOND_US),
            "{}",
            subject.runtime
        );
        let output = subject
            .deliver(vec![input_batch(&[("a", 0, 5_600_000)])], 5_600)
            .await
            .unwrap();
        assert_eq!(totals(&output)[0], 2, "{}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_keeps_due_timers_and_each_fires_once_after_it() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    });
    let subjects = Subject::each(binding.clone(), SECOND_US).await;
    let restored = Subject::each(binding, SECOND_US).await;
    for (mut subject, mut restored) in subjects.into_iter().zip(restored) {
        subject
            .deliver(vec![input_batch(&[("a", SECOND_US, 0)])], 0)
            .await
            .unwrap();
        let mut ticks = subject
            .operator
            .process_with_frontiers(&[], &[active(5_500)])
            .await
            .unwrap();
        ticks.extend(subject.drain(Vec::new(), 5_500).await);
        let fired = event_times(&ticks).len();
        assert!((1..=2).contains(&fired), "{}: {fired}", subject.runtime);

        restored.restore(&mut subject);
        let first_unfired_ms = (i64::try_from(fired).unwrap() + 1) * 1_000;
        for continued in [&mut subject, &mut restored] {
            assert_eq!(
                continued.operator.output_frontier(active(5_500)),
                active(first_unfired_ms - 1),
                "{}",
                continued.runtime
            );
            let mut all = ticks.clone();
            all.extend(continued.deliver(Vec::new(), 5_500).await.unwrap());
            assert_eq!(
                event_times(&all),
                [1, 2, 3, 4, 5].map(|tick| tick * SECOND_US),
                "{}",
                continued.runtime
            );
        }
    }
}

/// Key, running count and time of each output row.
fn counts(output: &[RecordBatch]) -> Vec<(String, i64, i64)> {
    let rows = activity_rows(output).into_iter();
    rows.map(|row| (row.0, row.2, row.4)).collect()
}

fn counts_of(output: &[(String, i64, i64)], key: &str) -> Vec<(i64, i64)> {
    let rows = output.iter().filter(|row| row.0 == key);
    rows.map(|row| (row.1, row.2)).collect()
}

/// Two keys, the first of which has five ticks due and the second none.
async fn catching_up_beside_an_idle_key(subject: &mut Subject) {
    let rows = [("late", SECOND_US, 0), ("quiet", NEVER_US, 0)];
    subject.deliver(vec![input_batch(&rows)], 0).await.unwrap();
    assert!(subject.drain(Vec::new(), 5_500).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_applies_rows_at_once_but_those_behind_due_timers() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    let subjects = Subject::each(binding.clone(), SECOND_US).await;
    let restored = Subject::each(binding, SECOND_US).await;
    for (mut subject, mut restored) in subjects.into_iter().zip(restored) {
        catching_up_beside_an_idle_key(&mut subject).await;
        let rows = [("late", 0, 5_600_000), ("quiet", 0, 5_700_000)];
        let drained = counts(&subject.drain(vec![input_batch(&rows)], 6_500).await);
        assert_eq!(
            drained,
            [
                ("quiet".to_string(), 2, 5_700_000),
                ("quiet".to_string(), 2, 5_700_000)
            ],
            "{}",
            subject.runtime
        );

        restored.restore(&mut subject);
        for continued in [&mut subject, &mut restored] {
            assert_eq!(
                continued.operator.output_frontier(active(6_500)),
                active(999),
                "{}",
                continued.runtime
            );
            let output = counts(&continued.deliver(Vec::new(), 6_500).await.unwrap());
            assert_eq!(
                counts_of(&output, "late"),
                [
                    (1, SECOND_US),
                    (1, 2 * SECOND_US),
                    (1, 3 * SECOND_US),
                    (1, 4 * SECOND_US),
                    (1, 5 * SECOND_US),
                    (2, 5_600_000),
                    (2, 5_600_000),
                    (2, 6 * SECOND_US),
                ],
                "{}",
                continued.runtime
            );
            assert_eq!(counts_of(&output, "quiet"), []);
            assert_eq!(continued.operator.waiting_bytes, 0);
            assert_eq!(continued.counters.late_rows.get(), 0);
            assert_eq!(
                continued.operator.output_frontier(active(6_500)),
                active(6_500)
            );
        }
    }
}

/// Ticks every second, but only once for the key "once".
struct TickingOnce;

impl EachActivation for TickingOnce {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let ticking = Ticking {
            period_us: SECOND_US,
        };
        let mut proposal = ticking.activate(activation)?;
        if activation.key == "once" && activation.amount.is_none() {
            proposal.timers.clear();
        }
        Ok(proposal)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_does_not_wait_for_the_catch_up_of_other_keys() {
    // The keys that catch up take every callback of a step.
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each_with(binding, Arc::new(TickingOnce)).await {
        let rows = [
            ("a", SECOND_US, 0),
            ("b", SECOND_US, 0),
            ("once", SECOND_US, 0),
        ];
        subject.deliver(vec![input_batch(&rows)], 0).await.unwrap();
        let row = vec![input_batch(&[("once", 0, 9_600_000)])];
        assert!(subject.drain(Vec::new(), 9_500).await.is_empty());
        assert!(subject.drain(row, 9_500).await.is_empty());

        let output = counts(&subject.deliver(Vec::new(), 9_500).await.unwrap());
        let expected = [(1, SECOND_US), (2, 9_600_000), (2, 9_600_000)];
        assert_eq!(counts_of(&output, "once"), expected, "{}", subject.runtime);
        let ticks_after = output.iter().rev().take_while(|row| row.0 != "once");
        assert!(ticks_after.count() > 10, "{}: {output:?}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_output_watermark_moves_on_while_later_rows_wait() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 1,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, SECOND_US).await {
        let first = input_batch(&[("a", SECOND_US, 0)]);
        subject.deliver(vec![first], 0).await.unwrap();
        for watermark_ms in [1_500, 4_500] {
            let row = vec![input_batch(&[("a", 0, watermark_ms * 1_000)])];
            subject.drain(Vec::new(), watermark_ms).await;
            assert!(subject.drain(row, watermark_ms).await.is_empty());
        }
        let mut published = Vec::new();
        let operator = &mut subject.operator;
        operator.set_execution_mode(GraphExecutionMode::Normal);
        while !subject.operator.wants_input() {
            subject.step(Vec::new(), active(4_500)).await.unwrap();
            published.push(subject.published_ms);
            tokio::task::yield_now().await;
        }
        // The second row still waits, and no longer the first.
        assert!(published.contains(&2_999), "{published:?}");
        assert_eq!(published.last(), Some(&4_500), "{}", subject.runtime);
    }
}

/// Checkpoints during a catch-up change neither the output of a key nor its order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_waits_overtakes_no_timer_of_the_watermarks_before_it() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    let deliveries = [
        (vec![("late", 0, 5_600_000)], 6_500),
        (vec![("late", 0, 6_600_000), ("quiet", 0, 6_600_000)], 6_500),
        (vec![], 8_500),
        (vec![("late", 0, 8_600_000), ("late", 0, 8_700_000)], 8_500),
    ];
    let undisturbed = Subject::each(binding.clone(), SECOND_US).await;
    let drained = Subject::each(binding, SECOND_US).await;
    for (mut undisturbed, mut drained) in undisturbed.into_iter().zip(drained) {
        catching_up_beside_an_idle_key(&mut undisturbed).await;
        catching_up_beside_an_idle_key(&mut drained).await;
        let mut expected = undisturbed.deliver(Vec::new(), 5_500).await.unwrap();
        let mut output = Vec::new();
        for (rows, watermark_ms) in &deliveries {
            let input = || vec![input_batch(rows)];
            expected.extend(undisturbed.deliver(input(), *watermark_ms).await.unwrap());
            output.extend(drained.drain(input(), *watermark_ms).await);
        }
        output.extend(drained.deliver(Vec::new(), 8_500).await.unwrap());
        let (expected, output) = (counts(&expected), counts(&output));
        for key in ["late", "quiet"] {
            assert_eq!(
                counts_of(&output, key),
                counts_of(&expected, key),
                "{}",
                drained.runtime
            );
        }
        assert_eq!(drained.counters.late_rows.get(), 0);
    }
}

/// The first row sets a timer at its amount, and every later row the same one again.
struct Rearming;

impl EachActivation for Rearming {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let fired_at_us = activation.event_time_us;
        Ok(match activation.amount {
            Some(at_us) => Proposal {
                state: Some(Some(1)),
                timers: vec![("tick", TimerOperation::Set { at_us })],
                ..Proposal::default()
            },
            None => Proposal {
                output: vec![output_row(&activation.key, "fired", 0, false, fired_at_us)],
                state: Some(Some(1)),
                ..Proposal::default()
            },
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_waited_sets_timers_as_if_it_had_not() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each_with(binding, Arc::new(Rearming)).await {
        let first = input_batch(&[("a", SECOND_US, 0)]);
        subject.deliver(vec![first], 0).await.unwrap();
        subject.drain(Vec::new(), 2_000).await;
        // The row arrives behind 2 s and sets a timer at 3 s, which the watermark passes meanwhile.
        let row = input_batch(&[("a", 3 * SECOND_US, 2_500_000)]);
        subject.drain(vec![row], 9_000).await;
        let output = subject.deliver(Vec::new(), 9_000).await.unwrap();
        assert_eq!(
            event_times(&output),
            [SECOND_US, 3 * SECOND_US],
            "{}",
            subject.runtime
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_waited_stay_in_order_on_an_owner_with_a_lower_watermark() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    let subjects = Subject::each(binding.clone(), SECOND_US).await;
    let owners = Subject::each(binding, SECOND_US).await;
    for (mut subject, mut owner) in subjects.into_iter().zip(owners) {
        let first = input_batch(&[("a", 4 * SECOND_US, 0)]);
        subject.deliver(vec![first], 0).await.unwrap();
        subject.drain(Vec::new(), 5_000).await;
        let row = |at_us| vec![input_batch(&[("a", 0, at_us)])];
        assert!(subject.drain(row(5_500_000), 5_000).await.is_empty());

        // The node that takes over a key can be behind the last owner's watermark.
        owner.restore(&mut subject);
        owner.operator.watermark_us = 2 * SECOND_US;
        assert!(owner.deliver(Vec::new(), 2_000).await.unwrap().is_empty());
        // This row was late for the last owner, and is on time here.
        let kept = owner.deliver(row(2_500_000), 2_000).await.unwrap();
        assert!(kept.is_empty(), "{}", owner.runtime);
        assert!(owner.deliver(Vec::new(), 3_500).await.unwrap().is_empty());
        assert_eq!(owner.published_ms, 2_000, "{}", owner.runtime);

        let output = owner.deliver(Vec::new(), 5_500).await.unwrap();
        let expected = [
            (1, 4 * SECOND_US),
            (1, 5 * SECOND_US),
            (2, 5_500_000),
            (2, 5_500_000),
            (3, 2_500_000),
            (3, 2_500_000),
        ];
        assert_eq!(
            counts_of(&counts(&output), "a"),
            expected,
            "{}",
            owner.runtime
        );
        assert_eq!(owner.operator.waiting_bytes, 0);
        assert_eq!(owner.published_ms, 5_500, "{}", owner.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_that_waited_are_applied_in_steps_within_the_input_limits() {
    let limits = ProcessFunctionLimits {
        max_batch_rows: 2,
        max_input_rows: 3,
        ..ProcessFunctionLimits::default()
    };
    let rows = (0..8)
        .zip(["a", "b"].into_iter().cycle())
        .map(|(row, key)| (key, 0, 2_100_000 + row))
        .collect::<Vec<_>>();
    for mut subject in Subject::each(ticking_descriptor(limits), SECOND_US).await {
        let first = [("a", SECOND_US, 0), ("b", SECOND_US, 0)];
        subject.deliver(vec![input_batch(&first)], 0).await.unwrap();
        subject.drain(Vec::new(), 2_000).await;
        assert!(subject
            .drain(vec![input_batch(&rows)], 2_000)
            .await
            .is_empty());
        let output = counts(&subject.deliver(Vec::new(), 2_000).await.unwrap());
        for (key, first_row) in [("a", 0), ("b", 1)] {
            let ticks = [(1, SECOND_US), (1, 2 * SECOND_US)];
            let applied = (0..4).flat_map(|row| [(row + 2, 2_100_000 + first_row + 2 * row); 2]);
            let expected = ticks.into_iter().chain(applied).collect::<Vec<_>>();
            assert_eq!(counts_of(&output, key), expected, "{}", subject.runtime);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_takes_no_input_above_a_quarter_of_the_free_budget_and_no_cut_above_half() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, SECOND_US).await {
        catching_up_beside_an_idle_key(&mut subject).await;
        let row = vec![input_batch(&[("late", 0, 5_600_000)])];
        assert!(subject.drain(row, 5_500).await.is_empty());
        let operator = &mut subject.operator;
        let (state, waiting) = (operator.state_bytes, operator.waiting_bytes);
        for (free, takes_input, may_cut) in [
            (3 * waiting, true, true),
            (3 * waiting - 1, false, true),
            (waiting, false, true),
            (waiting - 1, false, false),
        ] {
            operator.set_free_managed_state(free);
            assert_eq!(operator.wants_input(), takes_input, "{free}");
            assert_eq!(operator.checkpoint_drain_pending(), !may_cut, "{free}");
            let is_charged_in_full = operator.keyed_bytes() == state + waiting;
            assert_eq!(is_charged_in_full, may_cut, "{free}");
        }
        // Charging a part of the rows does not make the budget larger.
        operator.set_free_managed_state(waiting);
        assert_eq!(operator.waiting_room, 2 * waiting - 1);
        // Outside a drain nothing makes the rows leave before a cut.
        operator.set_execution_mode(GraphExecutionMode::Normal);
        assert_eq!(operator.keyed_bytes(), state + waiting);

        let output = counts(&subject.drain(Vec::new(), 5_500).await);
        assert_eq!(counts_of(&output, "late").len(), 7, "{}", subject.runtime);
        assert_eq!(subject.operator.waiting_bytes, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_with_rows_below_half_of_the_free_budget_ends_during_a_catch_up() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 1,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, SECOND_US).await {
        catching_up_beside_an_idle_key(&mut subject).await;
        let row = vec![input_batch(&[("late", 0, 5_600_000)])];
        assert!(subject.drain(row, 5_500).await.is_empty());
        let waiting = subject.operator.waiting_bytes;
        subject.operator.waiting_room = 3 * waiting;
        let ticks = event_times(&subject.drain(Vec::new(), 5_500).await);
        assert_eq!(ticks, [SECOND_US], "{}", subject.runtime);
        assert_eq!(subject.operator.waiting_bytes, waiting);
        // The graph steps the operator again when input still waits for it.
        assert!(subject.operator.deferred_work_is_runnable());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_applies_a_step_that_the_state_budget_has_no_room_for() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, SECOND_US).await {
        catching_up_beside_an_idle_key(&mut subject).await;
        let free = 1_024;
        let budget = subject.operator.keyed_bytes() + free;
        subject.operator.set_managed_state_budget(budget);
        subject.operator.set_free_managed_state(free);
        let rows = vec![input_batch(&[("late", 0, 5_600_000); 128])];
        let output = event_times(&subject.drain(rows, 5_500).await);
        assert_eq!(output.len(), 5 + 2 * 128, "{}", subject.runtime);
        assert_eq!(subject.operator.waiting_bytes, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_set_behind_the_watermark_fires_there_after_the_rows_of_its_step() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, NEVER_US).await {
        subject.deliver(Vec::new(), 2_000).await.unwrap();
        let output = subject
            .deliver(
                vec![input_batch(&[
                    ("a", SECOND_US, 3 * SECOND_US),
                    ("a", 0, 4 * SECOND_US),
                ])],
                2_000,
            )
            .await
            .unwrap();
        assert_eq!(totals(&output), [1, 1, 2, 2, 2], "{}", subject.runtime);
        assert_eq!(event_times(&output)[4], 2 * SECOND_US);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_callback_must_set_a_later_timer() {
    let binding = ticking_descriptor(ProcessFunctionLimits::default());
    for mut subject in Subject::each(binding, 0).await {
        let error = subject
            .deliver(vec![input_batch(&[("a", SECOND_US, 0)])], 1_000)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("is not later than the timer that set it"),
            "{}: {error}",
            subject.runtime
        );
    }
}

/// Sums amounts and sets a tick. It cannot process a negative amount or any tick, and reports the
/// lowest amount in an invalid way.
struct Fussy;

impl EachActivation for Fussy {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let amount = activation.amount.unwrap_or(-1);
        if amount < 0 {
            return Ok(Proposal {
                state: (amount == i64::MIN).then_some(None),
                error: Some("negative amount"),
                ..Proposal::default()
            });
        }
        let total = activation.state.unwrap_or(0) + amount;
        let output = output_row(
            &activation.key,
            "running",
            total,
            false,
            activation.event_time_us,
        );
        Ok(Proposal {
            output: vec![output],
            state: Some(Some(total)),
            timers: vec![("tick", TimerOperation::Set { at_us: SECOND_US })],
            ..Proposal::default()
        })
    }
}

fn fussy_descriptor(record_error_policy: RecordErrorPolicy) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        record_error_policy,
        ..ticking_descriptor(ProcessFunctionLimits::default())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_skipped_record_changes_nothing_and_is_counted() {
    let binding = fussy_descriptor(RecordErrorPolicy::Skip);
    for mut subject in Subject::each_with(binding, Arc::new(Fussy)).await {
        let rows = [("a", 5, 0), ("b", -1, 0), ("a", -2, 0), ("a", 1, 0)];
        let output = subject.deliver(vec![input_batch(&rows)], 0).await.unwrap();
        assert_eq!(totals(&output), [5, 6], "{}", subject.runtime);
        assert_eq!(subject.counters.skipped_records.get(), 2);
        assert_eq!(subject.operator.key_count, 1, "{}", subject.runtime);
        assert_eq!(subject.operator.timer_count, 1, "{}", subject.runtime);

        // A tick that fails is used up, or it would fire again in every step.
        let output = subject.deliver(Vec::new(), 1_000).await.unwrap();
        assert!(output.is_empty(), "{}", subject.runtime);
        assert_eq!(subject.counters.skipped_records.get(), 3);
        assert_eq!(subject.operator.timer_count, 0, "{}", subject.runtime);
        let rows = [("a", 1, SECOND_US)];
        let output = subject
            .deliver(vec![input_batch(&rows)], 1_000)
            .await
            .unwrap();
        assert_eq!(totals(&output[..1]), [7], "{}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_error_stops_the_pipeline_unless_the_function_skips_it() {
    let binding = fussy_descriptor(RecordErrorPolicy::Fail);
    for mut subject in Subject::each_with(binding, Arc::new(Fussy)).await {
        let rows = [("a", 5, 0), ("a", -1, 0)];
        let error = subject
            .deliver(vec![input_batch(&rows)], 0)
            .await
            .unwrap_err();
        assert!(
            error.requires_pipeline_halt(),
            "{}: {error}",
            subject.runtime
        );
        assert!(
            error
                .to_string()
                .contains("could not process a row at 0 us: negative amount"),
            "{}: {error}",
            subject.runtime
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_error_that_also_changes_state_is_an_invalid_response() {
    let binding = fussy_descriptor(RecordErrorPolicy::Skip);
    // The two rows of one key take two calls, so the second one fails in a step that is half done.
    for rows in [
        [("a", i64::MIN, 0)].as_slice(),
        &[("a", 5, 0), ("a", i64::MIN, 0)],
    ] {
        for mut subject in Subject::each_with(binding.clone(), Arc::new(Fussy)).await {
            let error = subject
                .deliver(vec![input_batch(rows)], 0)
                .await
                .unwrap_err();
            assert!(error.requires_pipeline_halt(), "{error}");
            assert!(
                error
                    .to_string()
                    .contains("record error together with output, state or a timer"),
                "{}: {error}",
                subject.runtime
            );
            assert_eq!(subject.counters.skipped_records.get(), 0);
        }
    }
}

/// Proposes the same changes for every call.
struct Proposing(ProcessChanges);

impl NativeProcessFunction for Proposing {
    fn invoke(&self, _: &ProcessCall) -> Result<ProcessChanges, DbError> {
        Ok(self.0.clone())
    }
}

/// Changes that no handler may return for a call of three rows, with the reason to refuse them.
fn malformed_changes() -> Vec<(&'static str, ProcessChanges)> {
    let states = |count| {
        let totals = Arc::new(Int64Array::from(vec![1; count]));
        RecordBatch::try_new(Arc::clone(&descriptor().state_schema), vec![totals]).unwrap()
    };
    let state = |rows, activations| ProcessChanges {
        state: Some(ActivationRows { rows, activations }),
        ..ProcessChanges::default()
    };
    let output = |at_us, activations: Vec<u32>| {
        let row = output_row("a", "running", 1, false, at_us);
        let rows = concat_batches(&row.schema(), &vec![row; activations.len()]).unwrap();
        ProcessChanges {
            output: Some(ActivationRows::new(rows, activations)),
            ..ProcessChanges::default()
        }
    };
    let timers = |names: &[(u32, &str)]| ProcessChanges {
        timers: names
            .iter()
            .map(|&(activation, name)| TimerChange {
                activation,
                name: name.into(),
                operation: TimerOperation::Cancel,
            })
            .collect(),
        ..ProcessChanges::default()
    };
    let errors = |activations: &[u32]| ProcessChanges {
        errors: activations
            .iter()
            .map(|&activation| RecordError {
                activation,
                message: "failed".into(),
            })
            .collect(),
        ..ProcessChanges::default()
    };
    let amounts = input_batch(&[("a", 1, 0)]).project(&[1]).unwrap();
    let alert = |at_us| ("alerts", input_batch(&[("a", 1, at_us)]));
    let named = |outputs: Vec<(&str, RecordBatch)>, output: Option<ActivationRows>| {
        let outputs = outputs.into_iter();
        ProcessChanges {
            output,
            named_outputs: outputs
                .map(|(name, rows)| NamedOutputRows {
                    name: name.into(),
                    rows: ActivationRows::new(rows, vec![0]),
                })
                .collect(),
            ..ProcessChanges::default()
        }
    };
    vec![
        ("2 state rows for 3 activations", state(states(2), None)),
        ("0 state rows for 3 activations", state(states(0), None)),
        (
            "2 state rows for 1 activations",
            state(states(2), Some(vec![0])),
        ),
        ("state for activation 0", state(states(2), Some(vec![1, 0]))),
        ("state for activation 1", state(states(2), Some(vec![1, 1]))),
        ("state for activation 3", state(states(1), Some(vec![3]))),
        (
            "state rows with column Field { \"amount\": Int64 }",
            state(amounts.clone(), Some(vec![0])),
        ),
        ("output for activation 1", output(0, vec![2, 1])),
        (
            "output for activation 4294967295",
            output(0, vec![u32::MAX]),
        ),
        ("before the time of its activation", output(-1, vec![0])),
        ("output budget exceeded", output(0, vec![0; 5])),
        (
            "output budget exceeded",
            named(vec![alert(0)], output(0, vec![0; 4]).output),
        ),
        (
            "before the time of its activation",
            named(vec![alert(-1)], None),
        ),
        (
            "alerts rows with column Field { \"amount\": Int64 }",
            named(vec![("alerts", amounts)], None),
        ),
        (
            "output 'alerts' twice",
            named(vec![alert(0), alert(0)], None),
        ),
        (
            "output 'dead_letter' twice, or did not declare it",
            named(
                vec![(DEAD_LETTER_OUTPUT, input_batch(&[("a", 1, 0)]))],
                None,
            ),
        ),
        (
            "timers for activation 0",
            timers(&[(1, "tick"), (0, "tick")]),
        ),
        ("timers for activation 3", timers(&[(3, "tick")])),
        ("undeclared", timers(&[(0, "tock")])),
        ("record errors for activation 1", errors(&[1, 1])),
        ("record errors for activation 3", errors(&[3])),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_malformed_result_stops_the_pipeline_without_applying_any_of_it() {
    let binding = ProcessFunctionDescriptor {
        named_outputs: vec![alerts()],
        ..ticking_descriptor(ProcessFunctionLimits {
            max_output_rows: 4,
            ..ProcessFunctionLimits::default()
        })
    };
    let rows = [("a", 1, 0), ("b", 1, 0), ("a", 1, 0)];
    for (reason, changes) in malformed_changes() {
        let handler = Arc::new(Proposing(changes));
        for mut subject in Subject::each_with(binding.clone(), handler).await {
            let error = subject
                .deliver(vec![input_batch(&rows)], 0)
                .await
                .unwrap_err();
            let runtime = subject.runtime;
            assert!(error.to_string().contains(reason), "{runtime}: {error}");
            assert!(error.requires_pipeline_halt(), "{runtime}: {error}");
            assert_eq!(subject.operator.key_count, 0, "{runtime}: {reason}");
        }
    }
}
