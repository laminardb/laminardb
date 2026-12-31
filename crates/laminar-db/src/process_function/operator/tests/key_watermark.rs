//! Keys that moved to a node whose watermark is behind the one that they had reached.

use std::sync::atomic::Ordering;

use super::processing_time::{each_at, of_both_clocks};
use super::*;

/// Continue the state of `from` on a node whose watermark goes back to `watermark_ms`.
fn move_to_node_behind(from: &mut Subject, to: &mut Subject, watermark_ms: i64) {
    to.restore(from);
    to.operator.watermark_us = watermark_ms * 1_000;
    to.published_ms = watermark_ms;
}

fn row(key: &str, at_us: i64) -> Vec<RecordBatch> {
    vec![input_batch(&[(key, 0, at_us)])]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_row_stays_late_also_after_the_next_restart() {
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    let handler = Arc::new(Counting(|_| vec![]));
    let subjects = Subject::each_with(binding.clone(), handler.clone()).await;
    let behind = Subject::each_with(binding.clone(), handler.clone()).await;
    let restarted = Subject::each_with(binding, handler).await;
    for ((mut subject, mut behind), mut restarted) in
        subjects.into_iter().zip(behind).zip(restarted)
    {
        subject.deliver(row("a", SECOND_US), 5_000).await.unwrap();
        move_to_node_behind(&mut subject, &mut behind, 2_000);
        // A key that is new to its vnode is as late as one with state.
        for key in ["a", "b"] {
            let output = behind.deliver(row(key, 3 * SECOND_US), 2_000).await;
            assert!(output.unwrap().is_empty(), "{}", behind.runtime);
        }
        assert_eq!(behind.counters.late_rows.get(), 2);

        restarted.restore(&mut behind);
        assert_eq!(restarted.operator.watermark_us, 2 * SECOND_US);
        let output = restarted.deliver(row("a", 4 * SECOND_US), 3_000).await;
        assert!(output.unwrap().is_empty(), "{}", restarted.runtime);
        let output = restarted.deliver(row("a", 5 * SECOND_US), 3_000).await;
        assert_eq!(counted(&output.unwrap())[0].2, 2, "{}", restarted.runtime);

        restarted.settle(6_000).await;
        assert!(!restarted.operator.has_keys_ahead());
        restarted.deliver(row("a", 5_500_000), 6_000).await.unwrap();
        assert_eq!(restarted.counters.late_rows.get(), 2);
        assert_consistent(&restarted);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_is_not_set_before_the_watermark_of_its_key() {
    let ask_for_the_past = |activation: &Activation| match &activation.timer {
        None => vec![set("tick", 0), set("retry", 100)],
        Some(timer) if timer.name == "retry" => vec![set("tick", 0)],
        Some(_) => vec![],
    };
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    let subjects = each_at(binding.clone(), |_| vec![], 0).await;
    let behind = each_at(binding, ask_for_the_past, 0).await;
    for ((mut subject, _), (mut behind, clock)) in subjects.into_iter().zip(behind) {
        subject.deliver(row("a", SECOND_US), 5_000).await.unwrap();
        move_to_node_behind(&mut subject, &mut behind, 2_000);
        let rows = row("a", 6 * SECOND_US);
        behind.deliver(rows, 2_000).await.unwrap();
        clock.store(200, Ordering::Relaxed);
        let mut output = behind.settle(3_000).await;
        output.extend(behind.settle(4_999).await);
        // What a clock timer writes has the watermark of the node.
        let retried = ("a".into(), "retry".into(), 2, 3 * SECOND_US);
        assert_eq!(counted(&output), [retried], "{}", behind.runtime);

        let output = behind.settle(5_000).await;
        let ticked = ("a".into(), "tick".into(), 2, 5 * SECOND_US);
        assert_eq!(counted(&output), [ticked], "{}", behind.runtime);
        assert_consistent(&behind);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_waits_for_a_timer_that_was_due_before_the_move() {
    let set_both = |activation: &Activation| match activation.amount {
        Some(_) => vec![set("tick", 4 * SECOND_US), set("retry", 100)],
        None => vec![],
    };
    let binding = of_both_clocks(ProcessFunctionLimits::default());
    let subjects = each_at(binding.clone(), set_both, 0).await;
    let behind = each_at(binding, set_both, 0).await;
    for ((mut subject, _), (mut behind, clock)) in subjects.into_iter().zip(behind) {
        subject.deliver(row("a", SECOND_US), 1_000).await.unwrap();
        subject.drain(Vec::new(), 5_000).await;
        move_to_node_behind(&mut subject, &mut behind, 2_000);
        let output = behind.deliver(row("a", 6 * SECOND_US), 3_000).await;
        assert!(output.unwrap().is_empty(), "{}", behind.runtime);

        clock.store(200, Ordering::Relaxed);
        let output = behind.settle(3_000).await;
        let retried = ("a".into(), "retry".into(), 1, 3 * SECOND_US);
        assert_eq!(counted(&output), [retried], "{}", behind.runtime);

        clock.store(0, Ordering::Relaxed);
        let output = behind.settle(5_000).await;
        let expected = [
            ("a".into(), "tick".into(), 1, 4 * SECOND_US),
            ("a".into(), "row".into(), 2, 6 * SECOND_US),
            // Set by the row, in the past of its key.
            ("a".into(), "tick".into(), 2, 5 * SECOND_US),
        ];
        assert_eq!(counted(&output), expected, "{}", behind.runtime);
        assert_consistent(&behind);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_that_expired_before_the_move_is_not_found_after_it() {
    let retry = |activation: &Activation| match activation.amount {
        Some(_) => vec![set("retry", 100)],
        None => vec![],
    };
    let binding = ProcessFunctionDescriptor {
        state_ttl: Some(Duration::from_secs(10)),
        ..of_both_clocks(ProcessFunctionLimits::default())
    };
    let subjects = each_at(binding.clone(), retry, 0).await;
    let behind = each_at(binding, retry, 0).await;
    for ((mut subject, _), (mut behind, clock)) in subjects.into_iter().zip(behind) {
        let rows = input_batch(&[("a", 0, SECOND_US), ("b", 0, SECOND_US)]);
        subject.deliver(vec![rows], 2_000).await.unwrap();
        // Both keys expired at 11 s, and nothing has removed them yet.
        subject.operator.watermark_us = 12 * SECOND_US;
        move_to_node_behind(&mut subject, &mut behind, 2_000);
        clock.store(200, Ordering::Relaxed);

        let rows = row("a", 12 * SECOND_US);
        let mut output = behind.deliver(rows, 2_000).await.unwrap();
        output.extend(behind.settle(2_000).await);
        let expected = [
            ("a".into(), "row".into(), 1, 12 * SECOND_US),
            ("a".into(), "retry".into(), 1, 2 * SECOND_US),
        ];
        assert_eq!(counted(&output), expected, "{}", behind.runtime);
        assert_eq!(behind.counters.expired_keys.get(), 2, "{}", behind.runtime);
        assert_consistent(&behind);
    }
}
