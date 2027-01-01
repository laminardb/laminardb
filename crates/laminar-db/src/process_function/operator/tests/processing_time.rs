//! Timers of the wall clock.

use std::sync::atomic::{AtomicI64, Ordering};

use super::*;
use crate::process_function::operator::clock::WallClock;

pub(super) fn of_both_clocks(limits: ProcessFunctionLimits) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        timer_names: vec!["tick".into()],
        processing_time_timer_names: vec!["retry".into(), "report".into()],
        limits,
        ..descriptor()
    }
}

/// The operators under test, each with its clock.
pub(super) async fn each_at(
    binding: ProcessFunctionDescriptor,
    timers: fn(&Activation) -> Vec<(&'static str, TimerOperation)>,
    now_us: i64,
) -> Vec<(Subject, Arc<AtomicI64>)> {
    let subjects = Subject::each_with(binding, Arc::new(Counting(timers))).await;
    let subjects = subjects.into_iter().map(|mut subject| {
        let clock = Arc::new(AtomicI64::new(now_us));
        subject.operator.clock = WallClock::Manual(Arc::clone(&clock));
        (subject, clock)
    });
    subjects.collect()
}

fn row(key: &str, at_us: i64) -> RecordBatch {
    input_batch(&[(key, 0, at_us)])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_fires_without_input_once_its_time_and_a_watermark_have_come() {
    let retry_once = |activation: &Activation| {
        assert!(activation.processing_time_us.is_some());
        match activation.amount {
            Some(delay_us) => vec![set(
                "retry",
                activation.processing_time_us.unwrap() + delay_us,
            )],
            None => vec![],
        }
    };
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    for (mut subject, clock) in each_at(binding, retry_once, 1_000).await {
        let rows = input_batch(&[("a", 500, 7_000), ("b", 900, 7_000)]);
        let output = subject.deliver_before_watermark(rows).await;
        assert_eq!(counted(&output).len(), 2);
        clock.store(1_500, Ordering::Relaxed);
        assert!(
            !subject.operator.deferred_work_is_runnable(),
            "{}",
            subject.runtime
        );

        let output = subject.settle(5).await;
        let of_a = ("a".into(), "retry".into(), 1, 5_000);
        assert_eq!(counted(&output), [of_a], "{}", subject.runtime);
        assert!(!subject.operator.deferred_work_is_runnable());
        clock.store(1_900, Ordering::Relaxed);
        // Nothing holds back input or output for it.
        assert!(subject.operator.wants_input());
        assert_eq!(subject.operator.output_frontier(active(5)), active(5));
        assert!(
            subject.operator.deferred_work_is_runnable(),
            "{}",
            subject.runtime
        );
        let output = subject.settle(6).await;
        assert_eq!(counted(&output)[0].0, "b", "{}", subject.runtime);
        assert_consistent(&subject);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_leaves_due_timers_which_a_restart_fires_once() {
    let set_both = |activation: &Activation| match activation.amount {
        Some(_) => vec![set("retry", 100), set("tick", 50_000)],
        None => vec![],
    };
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    let subjects = each_at(binding.clone(), set_both, 0).await;
    let restored = each_at(binding, set_both, 9_000).await;
    for ((mut subject, clock), (mut restored, _)) in subjects.into_iter().zip(restored) {
        subject.deliver(vec![row("a", 5_000)], 5).await.unwrap();
        clock.store(200, Ordering::Relaxed);
        assert!(
            subject.drain(Vec::new(), 5).await.is_empty(),
            "{}",
            subject.runtime
        );
        // Without input, nothing else tells the graph to run after the checkpoint.
        assert!(
            subject.operator.deferred_work_is_runnable(),
            "{}",
            subject.runtime
        );

        restored.restore(&mut subject);
        assert_consistent(&restored);
        let output = restored.settle(5).await;
        let retried = ("a".into(), "retry".into(), 1, 5_000);
        assert_eq!(counted(&output), [retried], "{}", restored.runtime);
        let output = restored.settle(60).await;
        let ticked = ("a".into(), "tick".into(), 1, 50_000);
        assert_eq!(counted(&output), [ticked], "{}", restored.runtime);
        assert_consistent(&restored);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn neither_clock_starves_the_other_or_the_input() {
    let limits = ProcessFunctionLimits {
        max_timer_callbacks_per_step: 2,
        ..ProcessFunctionLimits::default()
    };
    // The key "ticks" catches up by event time for as long as the test runs, and "clock" by the clock.
    let forever = |activation: &Activation| match (activation.key.as_str(), &activation.timer) {
        ("ticks", _) => vec![set("tick", activation.event_time_us + 1)],
        ("clock", None) => vec![set("retry", 0)],
        ("clock", Some(timer)) => vec![set("retry", timer.at_us + 1)],
        _ => vec![],
    };
    for (mut subject, clock) in each_at(of_both_clocks(limits), forever, 0).await {
        let rows = input_batch(&[("ticks", 0, 0), ("clock", 0, 0)]);
        subject.deliver(vec![rows], 0).await.unwrap();
        clock.store(SECOND_US, Ordering::Relaxed);
        let mut output = Vec::new();
        tokio::time::timeout(STEP_DEADLINE, async {
            let fired = |output: &[RecordBatch], kind: &str| {
                counted(output).iter().filter(|row| row.1 == kind).count()
            };
            while fired(&output, "tick") < 20 || fired(&output, "retry") < 20 {
                output.extend(subject.step(Vec::new(), active(1_000)).await.unwrap());
                tokio::task::yield_now().await;
            }
            let (ticks, retries) = (fired(&output, "tick"), fired(&output, "retry"));
            assert!(ticks.abs_diff(retries) <= 20, "{ticks} and {retries}");
        })
        .await
        .unwrap();
    }

    for (mut subject, clock) in each_at(of_both_clocks(limits), forever, 0).await {
        subject.deliver(vec![row("clock", 0)], 0).await.unwrap();
        clock.store(SECOND_US, Ordering::Relaxed);
        for count in 1..=5 {
            let output = subject.deliver(vec![row("rows", 0)], 0).await.unwrap();
            let output = counted(&output);
            let of_row = output.iter().find(|row| row.0 == "rows").unwrap();
            assert_eq!(of_row.2, count, "{}", subject.runtime);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_row_puts_off_a_timer_that_is_already_due() {
    const INTERVAL_US: i64 = 100;
    // Reports at the next multiple of the interval, whichever row asks for it.
    let next_interval = |activation: &Activation| {
        let now_us = activation.processing_time_us.unwrap();
        let next_us = (now_us / INTERVAL_US + 1) * INTERVAL_US;
        match activation.amount {
            Some(_) => vec![set("report", next_us), set("retry", next_us)],
            None => vec![],
        }
    };
    // Far more timers come due at once than one step fires.
    let binding = of_both_clocks(ProcessFunctionLimits {
        max_timer_callbacks_per_step: 1,
        max_batch_rows: 2,
        ..ProcessFunctionLimits::default()
    });
    let keys = ["a", "b", "c", "d", "e"];
    let rows = input_batch(&keys.map(|key| (key, 0, 0)));
    for (mut subject, clock) in each_at(binding, next_interval, 0).await {
        let mut output = Vec::new();
        for interval in 0..5 {
            clock.store(interval * INTERVAL_US, Ordering::Relaxed);
            let rows = vec![rows.clone()];
            // A checkpoint can begin just when the timers come due.
            output.extend(match interval {
                2 | 3 => subject.drain(rows, 0).await,
                _ => subject.deliver(rows, 0).await.unwrap(),
            });
        }
        for key in keys {
            let of_key = counted(&output).into_iter().filter(|row| row.0 == key);
            let kinds = of_key.map(|row| row.1).collect::<Vec<_>>();
            let every_interval = ["row", "report", "retry"].repeat(5);
            assert_eq!(kinds, every_interval[..13], "{}: {key}", subject.runtime);
        }
        assert_consistent(&subject);
    }
}

/// Every row sets "retry", and "report" catches up in steps of its period.
fn report_every<const PERIOD_US: i64>(
    activation: &Activation,
) -> Vec<(&'static str, TimerOperation)> {
    match &activation.timer {
        None if activation.state.is_none() => vec![set("retry", 50), set("report", 10)],
        None => vec![set("retry", activation.processing_time_us.unwrap() + 50)],
        Some(timer) if timer.name == "report" => vec![set("report", timer.at_us + PERIOD_US)],
        Some(_) => vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_that_catches_up_does_not_take_the_turn_of_another() {
    let limits = ProcessFunctionLimits {
        max_timer_callbacks_per_step: 1,
        ..ProcessFunctionLimits::default()
    };
    // The next report is due before "retry", or after it.
    for timers in [report_every::<1>, report_every::<50>] {
        for (mut subject, clock) in each_at(of_both_clocks(limits), timers, 0).await {
            subject.deliver(vec![row("a", 0)], 0).await.unwrap();
            for now_us in [100, 200, 300, 400] {
                clock.store(now_us, Ordering::Relaxed);
                let output = subject.deliver(vec![row("a", 0)], 0).await.unwrap();
                let kinds = counted(&output).into_iter().map(|row| row.1);
                let before_row = kinds.take_while(|kind| kind != "row").collect::<Vec<_>>();
                assert_eq!(before_row, ["report", "retry"], "{}", subject.runtime);
            }
            assert_consistent(&subject);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_sees_the_time_by_which_the_timers_before_it_were_due() {
    let timers = |activation: &Activation| match (&activation.timer, activation.state) {
        (None, None) => vec![set("retry", 100), set("report", 200)],
        (None, Some(_)) => vec![set("tick", activation.processing_time_us.unwrap())],
        (Some(_), _) => vec![],
    };
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    for (mut subject, clock) in each_at(binding, timers, 0).await {
        subject.deliver(vec![row("a", 0)], 0).await.unwrap();
        clock.store(150, Ordering::Relaxed);
        let rows = vec![row("a", 0)];
        let mut output = subject.step(rows, active(0)).await.unwrap();
        // The report comes due while a worker still handles the retry.
        clock.store(250, Ordering::Relaxed);
        output.extend(subject.settle(0).await);
        output.extend(subject.settle(1).await);
        let kinds = counted(&output).into_iter().map(|row| (row.1, row.3));
        let expected = [("retry", 0), ("row", 0), ("report", 0), ("tick", 150)];
        assert_eq!(
            kinds.collect::<Vec<_>>(),
            expected.map(|(kind, at_us)| (kind.into(), at_us)),
            "{}",
            subject.runtime
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_waited_keeps_its_key_from_expiring() {
    let first_row_sets_timers = |activation: &Activation| match activation.state {
        None => vec![set("tick", 5_000), set("report", 1)],
        Some(_) => vec![],
    };
    let binding = ProcessFunctionDescriptor {
        state_ttl: Some(Duration::from_millis(10)),
        ..of_both_clocks(ProcessFunctionLimits::default())
    };
    for (mut subject, clock) in each_at(binding, first_row_sets_timers, 0).await {
        subject.deliver(vec![row("a", 0)], 0).await.unwrap();
        // The timer "tick" is due and stays for later, so the row waits for it.
        assert!(subject.drain(Vec::new(), 6).await.is_empty());
        assert!(subject.drain(vec![row("a", 9_000)], 12).await.is_empty());
        clock.store(1, Ordering::Relaxed);
        let output = subject.settle(12).await;
        let expected = [("tick", 1, 5_000), ("row", 2, 9_000), ("report", 2, 12_000)];
        let expected =
            expected.map(|(kind, count, at_us)| ("a".to_string(), kind.to_string(), count, at_us));
        assert_eq!(counted(&output), expected, "{}", subject.runtime);
        assert_consistent(&subject);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn due_work_by_event_time_goes_first_and_may_cancel_a_timer_of_the_clock() {
    let timers = |activation: &Activation| match &activation.timer {
        None => vec![set("tick", 3_000), set("retry", 0), set("report", 1)],
        Some(timer) if timer.name == "tick" => vec![("retry", TimerOperation::Cancel)],
        // An event time that the watermark has passed becomes the watermark.
        Some(_) if activation.state == Some(1) => vec![set("tick", 0)],
        Some(_) => vec![],
    };
    let limits = ProcessFunctionLimits::default();
    for (mut subject, clock) in each_at(of_both_clocks(limits), timers, -1).await {
        subject.deliver(vec![row("a", 2_000)], 2).await.unwrap();
        clock.store(1, Ordering::Relaxed);
        let output = subject.settle(4).await;
        let fired = [("tick", 3_000), ("report", 4_000), ("tick", 4_000)];
        let fired = fired.map(|(name, at_us)| ("a".to_string(), name.to_string(), 1, at_us));
        assert_eq!(counted(&output), fired, "{}", subject.runtime);
        assert_consistent(&subject);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_must_be_later_than_the_one_of_its_clock_that_set_it() {
    let again = |activation: &Activation| {
        let fired_at = activation.timer.as_ref().map_or(5, |timer| timer.at_us);
        vec![set("retry", fired_at)]
    };
    let limits = ProcessFunctionLimits::default();
    for (mut subject, clock) in each_at(of_both_clocks(limits), again, 0).await {
        subject.deliver(vec![row("a", 0)], 0).await.unwrap();
        clock.store(5, Ordering::Relaxed);
        let error = subject.deliver(Vec::new(), 0).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("'retry' is not later than the timer that set it"),
            "{}: {error}",
            subject.runtime
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_timer_keeps_its_clock() {
    let set_both = |_: &Activation| vec![set("retry", i64::MAX), set("tick", 50_000)];
    let limits = ProcessFunctionLimits::default();
    let operator =
        |binding| ProcessFunctionOperator::new(binding, Arc::new(Counting(set_both)), 4).unwrap();
    let mut subject = Subject::new("native", operator(of_both_clocks(limits)));
    subject.deliver(vec![row("a", 5_000)], 5).await.unwrap();
    let vnodes = &subject.operator.vnodes;
    let vnode = vnodes.iter().position(|keys| !keys.is_empty()).unwrap();
    let (vnode, frame) = subject.capture_vnodes().swap_remove(vnode);
    for (event_time, processing_time, reason) in [
        (
            vec!["tick", "retry"],
            vec![],
            "changed the clock of timer 'retry'",
        ),
        (
            vec![],
            vec!["tick", "retry"],
            "changed the clock of timer 'tick'",
        ),
        (
            vec!["tick"],
            vec!["report"],
            "no longer declares timer 'retry'",
        ),
    ] {
        let names = |names: Vec<&str>| names.into_iter().map(String::from).collect();
        let binding = ProcessFunctionDescriptor {
            timer_names: names(event_time),
            processing_time_timer_names: names(processing_time),
            ..of_both_clocks(limits)
        };
        let error = operator(binding).decode_vnode(vnode, &frame, usize::MAX, 0);
        let error = error.err().unwrap().to_string();
        assert!(error.contains(reason), "{error}");
    }
}
