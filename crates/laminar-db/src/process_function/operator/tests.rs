//! One operator behaves the same with a native handler and with a worker.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use prometheus::IntCounter;

use super::{DroppedInputCounters, ProcessFunctionOperator};
use crate::error::DbError;
use crate::operator_graph::{GraphOperator, InputFrontier};
use crate::process_function::tests::{activity_rows, descriptor, input_batch, output_row, totals};
use crate::process_function::{
    NativeProcessFunction, ProcessActivation, ProcessActivationResult, ProcessCallback,
    ProcessFunctionDescriptor, ProcessFunctionLimits, RecordErrorPolicy, TimerOperation,
    ValueMutation, ValueState,
};

const SECOND_US: i64 = 1_000_000;

/// Emits the running count twice per row and at each `tick`. The first row's amount picks the
/// time of the first tick; every tick sets the next one `period_us` later.
struct Ticking {
    period_us: i64,
}

impl NativeProcessFunction for Ticking {
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        Ok(activations
            .iter()
            .map(|activation| self.result(activation))
            .collect())
    }
}

impl Ticking {
    fn result(&self, activation: &ProcessActivation) -> ProcessActivationResult {
        let seen = match activation.state {
            ValueState::Value(seen) => seen,
            ValueState::Absent | ValueState::Null => 0,
        };
        let (total, copies, tick_at_us) = match &activation.callback {
            ProcessCallback::Input(row) => {
                let first_tick_us = row
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0);
                (seen + 1, 2, (seen == 0).then_some(first_tick_us))
            }
            ProcessCallback::Timer { .. } => {
                (seen, 1, Some(activation.event_time_us + self.period_us))
            }
        };
        let output = output_row(
            &activation.key_text,
            "running",
            total,
            false,
            activation.event_time_us,
        );
        ProcessActivationResult {
            activation_id: activation.id,
            output: vec![output; copies],
            value: ValueMutation::Set(total),
            timers: tick_at_us
                .map(|at_us| TimerOperation::Set {
                    name: "tick".into(),
                    at_us,
                })
                .into_iter()
                .collect(),
            error: None,
        }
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
                "activity".into(),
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
async fn due_timers_fire_before_the_next_input_and_a_checkpoint() {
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
        assert!(subject.operator.checkpoint_drain_pending());

        // The graph may already hold rows behind a newer frontier, so this one is not applied.
        ticks.extend(subject.deliver(Vec::new(), 9_000).await.unwrap());
        assert_eq!(
            event_times(&ticks),
            [1, 2, 3, 4, 5].map(|tick| tick * SECOND_US),
            "{}",
            subject.runtime
        );
        assert!(!subject.operator.checkpoint_drain_pending());
        let output = subject
            .deliver(vec![input_batch(&[("a", 0, 5_600_000)])], 5_600)
            .await
            .unwrap();
        assert_eq!(totals(&output)[0], 2, "{}", subject.runtime);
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
                .contains("not later than its own callback"),
            "{}: {error}",
            subject.runtime
        );
    }
}

/// Sums amounts and sets a tick. It cannot process a negative amount or any tick, and reports the
/// lowest amount in an invalid way.
struct Fussy;

impl NativeProcessFunction for Fussy {
    fn invoke(
        &self,
        activations: &[ProcessActivation],
    ) -> Result<Vec<ProcessActivationResult>, DbError> {
        Ok(activations
            .iter()
            .map(|activation| {
                let amount = match &activation.callback {
                    ProcessCallback::Input(row) => row
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    ProcessCallback::Timer { .. } => -1,
                };
                if amount < 0 {
                    let mut failed =
                        ProcessActivationResult::failed(activation.id, "negative amount");
                    if amount == i64::MIN {
                        failed.value = ValueMutation::Clear;
                    }
                    return failed;
                }
                let total = match activation.state {
                    ValueState::Value(total) => total + amount,
                    ValueState::Absent | ValueState::Null => amount,
                };
                ProcessActivationResult {
                    activation_id: activation.id,
                    output: vec![output_row(
                        &activation.key_text,
                        "running",
                        total,
                        false,
                        activation.event_time_us,
                    )],
                    value: ValueMutation::Set(total),
                    timers: vec![TimerOperation::Set {
                        name: "tick".into(),
                        at_us: SECOND_US,
                    }],
                    error: None,
                }
            })
            .collect())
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
