//! One operator behaves the same with a native handler and with a worker.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use prometheus::IntCounter;

use super::{DroppedInputCounters, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{GraphExecutionMode, GraphOperator, InputFrontier, OperatorCheckpoint};
use crate::process_function::each_activation::{Activation, EachActivation, Proposal};
use crate::process_function::tests::{activity_rows, descriptor, input_batch, output_row, totals};
use crate::process_function::{
    ActivationRows, NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
    ProcessFunctionLimits, RecordError, RecordErrorPolicy, TimerChange, TimerOperation,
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
            error: None,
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

pub(in crate::process_function::operator) fn count_dropped_input(
    operator: &mut ProcessFunctionOperator,
) -> DroppedInputCounters {
    let dropped = DroppedInputCounters {
        late_rows: IntCounter::new("late_rows", "late rows").unwrap(),
        skipped_records: IntCounter::new("skipped_records", "skipped records").unwrap(),
    };
    operator.set_dropped_input_counters(dropped.clone());
    dropped
}

/// An operator under test. A worker, when there is one, stops with the test's runtime.
struct Subject {
    runtime: &'static str,
    operator: ProcessFunctionOperator,
    dropped: DroppedInputCounters,
}

impl Subject {
    fn new(runtime: &'static str, mut operator: ProcessFunctionOperator) -> Self {
        let dropped = count_dropped_input(&mut operator);
        Self {
            runtime,
            operator,
            dropped,
        }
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

    /// Deliver input, then step until neither input nor a due timer is left.
    async fn deliver(
        &mut self,
        batches: Vec<RecordBatch>,
        watermark_ms: i64,
    ) -> Result<Vec<RecordBatch>, DbError> {
        let frontier = [active(watermark_ms)];
        let mut output = self
            .operator
            .process_with_frontiers(&[batches], &frontier)
            .await?;
        tokio::time::timeout(STEP_DEADLINE, async {
            while !self.operator.wants_input() {
                output.extend(self.operator.process_with_frontiers(&[], &frontier).await?);
                tokio::task::yield_now().await;
            }
            Ok(output)
        })
        .await
        .unwrap()
    }

    /// Deliver input, then step as a checkpoint's drain does.
    async fn drain(&mut self, batches: Vec<RecordBatch>, watermark_ms: i64) -> Vec<RecordBatch> {
        self.operator
            .set_execution_mode(GraphExecutionMode::CheckpointDrain);
        let frontier = [active(watermark_ms)];
        let mut output = self
            .operator
            .process_with_frontiers(&[batches], &frontier)
            .await
            .unwrap();
        tokio::time::timeout(STEP_DEADLINE, async {
            while self.operator.checkpoint_drain_pending() {
                output.extend(
                    self.operator
                        .process_with_frontiers(&[], &frontier)
                        .await
                        .unwrap(),
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        self.operator.set_execution_mode(GraphExecutionMode::Normal);
        output
    }

    /// Continue another subject's state.
    fn restore(&mut self, from: &mut Self) {
        let OperatorCheckpoint { data } = from.operator.checkpoint().unwrap().unwrap();
        self.operator.restore(OperatorCheckpoint { data }).unwrap();
        let vnodes = from
            .operator
            .checkpoint_vnodes(&[0, 1, 2, 3], 4, u64::MAX)
            .unwrap()
            .unwrap();
        for vnode in vnodes {
            let frame = vnode.state.unwrap().materialize(&mut 0, u64::MAX).unwrap();
            self.operator.restore_vnode(vnode.vnode, 4, &frame).unwrap();
        }
    }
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
        assert_eq!(subject.dropped.late_rows.get(), 2, "{}", subject.runtime);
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
async fn a_step_that_releases_waiting_rows_keeps_the_callback_limit() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    });
    let mut operator = ProcessFunctionOperator::new(
        binding,
        Arc::new(Ticking {
            period_us: SECOND_US,
        }),
        4,
    )
    .unwrap();
    operator
        .process_with_frontiers(&[vec![input_batch(&[("a", SECOND_US, 0)])]], &[active(0)])
        .await
        .unwrap();
    // Only a drain takes a row while ticks are due. The row waits for the fifth, and the watermark
    // that came with it then makes four more due.
    let row = input_batch(&[("a", 0, 5_600_000)]);
    let mut fired = Vec::new();
    for (mode, input, watermark_ms) in [
        (GraphExecutionMode::Normal, vec![], 5_500),
        (GraphExecutionMode::CheckpointDrain, vec![row], 9_000),
        (GraphExecutionMode::Normal, vec![], 9_000),
        (GraphExecutionMode::Normal, vec![], 9_000),
        (GraphExecutionMode::Normal, vec![], 9_000),
    ] {
        operator.set_execution_mode(mode);
        let output = operator
            .process_with_frontiers(&[input], &[active(watermark_ms)])
            .await
            .unwrap();
        let ticks = event_times(&output)
            .into_iter()
            .filter(|at_us| at_us % SECOND_US == 0);
        fired.push(ticks.count());
    }
    assert_eq!(fired, [2, 2, 1, 2, 2]);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_applies_a_row_after_the_due_timers_of_its_key_alone() {
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each(binding, SECOND_US).await {
        let first_ticks = [("a", SECOND_US, 0), ("b", SECOND_US, 0)];
        subject
            .deliver(vec![input_batch(&first_ticks)], 0)
            .await
            .unwrap();
        subject.drain(Vec::new(), 5_500).await;

        let row = input_batch(&[("a", 0, 5_600_000)]);
        let drained = activity_rows(&subject.drain(vec![row], 6_500).await);
        assert!(drained.iter().all(|row| row.0 == "a"), "{drained:?}");
        assert_eq!(
            drained.iter().map(|row| (row.2, row.4)).collect::<Vec<_>>(),
            [
                (1, SECOND_US),
                (1, 2 * SECOND_US),
                (1, 3 * SECOND_US),
                (1, 4 * SECOND_US),
                (1, 5 * SECOND_US),
                (2, 5_600_000),
                (2, 5_600_000),
            ],
            "{}",
            subject.runtime
        );
        assert_eq!(subject.dropped.late_rows.get(), 0);

        // The frontier behind the row made one more tick of its key due.
        let rest = activity_rows(&subject.deliver(Vec::new(), 6_500).await.unwrap());
        let ticks_of = |key: &str| rest.iter().filter(|row| row.0 == key).count();
        assert_eq!([ticks_of("a"), ticks_of("b")], [1, 6], "{rest:?}");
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
            error: None,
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
        assert_eq!(subject.dropped.skipped_records.get(), 2);
        assert_eq!(subject.operator.key_count, 1, "{}", subject.runtime);
        assert_eq!(subject.operator.timer_count, 1, "{}", subject.runtime);

        // A tick that fails is used up, or it would fire again in every step.
        let output = subject.deliver(Vec::new(), 1_000).await.unwrap();
        assert!(output.is_empty(), "{}", subject.runtime);
        assert_eq!(subject.dropped.skipped_records.get(), 3);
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
            assert_eq!(subject.dropped.skipped_records.get(), 0);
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
            "state with column Field { \"amount\": Int64 }",
            state(amounts, Some(vec![0])),
        ),
        ("output for activation 1", output(0, vec![2, 1])),
        (
            "output for activation 4294967295",
            output(0, vec![u32::MAX]),
        ),
        ("before the time of its activation", output(-1, vec![0])),
        ("output budget exceeded", output(0, vec![0; 5])),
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
    let binding = ticking_descriptor(ProcessFunctionLimits {
        max_output_rows: 4,
        ..ProcessFunctionLimits::default()
    });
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
