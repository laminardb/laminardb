//! Keys that expire by event time.

use super::*;

const TTL_MS: i64 = 10;

fn expiring(limits: ProcessFunctionLimits) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        timer_names: vec!["tick".into(), "tock".into()],
        processing_time_timer_names: vec!["retry".into()],
        state_ttl: Some(Duration::from_millis(TTL_MS.unsigned_abs())),
        limits,
        ..descriptor()
    }
}

fn rows_ms(rows: &[(&str, i64)]) -> RecordBatch {
    let rows = rows.iter().map(|&(key, at_ms)| (key, 0, at_ms * 1_000));
    input_batch(&rows.collect::<Vec<_>>())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_event_time_of_a_row_decides_whether_its_key_has_expired() {
    let rows = [
        ("a", 0),
        ("b", 3),
        ("a", 9),
        ("a", 4),
        ("c", 5),
        ("a", 18),
        ("b", 13),
        ("a", 28),
        ("c", 14),
        ("a", 29),
    ];
    let expected = |key: &str| match key {
        "a" => vec![1, 2, 3, 4, 1, 2],
        "b" => vec![1, 1],
        _ => vec![1, 2],
    };
    for max_batch_rows in [1, 3, 1_024] {
        for rows_per_step in [1, 4, rows.len()] {
            // The watermark is behind every row, or as close behind as the rows still to come allow.
            for follows_closely in [false, true] {
                let binding = expiring(ProcessFunctionLimits {
                    max_batch_rows,
                    ..ProcessFunctionLimits::default()
                });
                for mut subject in Subject::each_with(binding, Arc::new(Counting(|_| vec![]))).await
                {
                    let mut output = Vec::new();
                    for (step, chunk) in rows.chunks(rows_per_step).enumerate() {
                        let still_to_come = rows.iter().skip((step + 1) * rows_per_step);
                        let earliest_ms = still_to_come.map(|row| row.1).min().unwrap_or(29);
                        let watermark_ms = if follows_closely { earliest_ms } else { 0 };
                        let batches = vec![rows_ms(chunk)];
                        output.extend(subject.deliver(batches, watermark_ms).await.unwrap());
                        assert_consistent(&subject);
                    }
                    let output = counts(&output);
                    for key in ["a", "b", "c"] {
                        let of_key = counts_of(&output, key).into_iter();
                        assert_eq!(
                            of_key.map(|(count, _)| count).collect::<Vec<_>>(),
                            expected(key),
                            "{}: {key}, {max_batch_rows} rows per call, {rows_per_step} per step, \
                             {follows_closely}",
                            subject.runtime
                        );
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_watermark_removes_what_expired_with_its_timers() {
    let handler = Arc::new(Counting(|activation| {
        let tock_at_us = activation.event_time_us + 60_000;
        vec![set("tock", tock_at_us), set("retry", i64::MAX)]
    }));
    for mut subject in Subject::each_with(expiring(ProcessFunctionLimits::default()), handler).await
    {
        // A key can arrive before the first watermark.
        subject.deliver_before_watermark(rows_ms(&[("a", 0)])).await;
        subject
            .deliver(vec![rows_ms(&[("a", 6), ("b", 2)])], -1_000)
            .await
            .unwrap();
        subject.settle(12).await;
        assert_consistent(&subject);
        assert_eq!(subject.operator.key_count, 1, "{}", subject.runtime);
        assert_eq!(subject.counters.expired_keys.get(), 1);

        subject.settle(16).await;
        assert_consistent(&subject);
        let operator = &subject.operator;
        assert_eq!(
            (operator.key_count, operator.state_bytes),
            (0, 0),
            "{}",
            subject.runtime
        );
        assert_eq!(subject.counters.expired_keys.get(), 2);
        assert_eq!(operator.output_frontier(active(16)), active(16));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_until_the_expiry_still_finds_the_state_and_a_later_one_is_dropped() {
    let handler = Arc::new(Counting(|activation| match activation.amount {
        Some(_) => vec![set("tick", 10_000), set("tock", 11_000)],
        None => vec![],
    }));
    for mut subject in Subject::each_with(expiring(ProcessFunctionLimits::default()), handler).await
    {
        subject
            .deliver(vec![rows_ms(&[("a", 0)])], 0)
            .await
            .unwrap();
        let output = subject.settle(30).await;
        assert_eq!(
            counted(&output),
            [("a".into(), "tick".into(), 1, 10_000)],
            "{}",
            subject.runtime
        );
        assert_eq!(subject.operator.key_count, 0);
        assert_consistent(&subject);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_keeps_the_expiry_and_a_new_ttl_starts_at_the_checkpoint() {
    let with_ttl = expiring(ProcessFunctionLimits::default());
    let without_ttl = ProcessFunctionDescriptor {
        state_ttl: None,
        ..with_ttl.clone()
    };
    let subjects = |binding: &ProcessFunctionDescriptor| {
        Subject::each_with(binding.clone(), Arc::new(Counting(|_| vec![])))
    };
    // How many keys are left after the watermarks 14, 17 and 100.
    for (before, after, key_counts) in [
        (&with_ttl, &with_ttl, [1, 0, 0]),
        (&without_ttl, &with_ttl, [2, 0, 0]),
        (&with_ttl, &without_ttl, [2, 2, 2]),
    ] {
        let restored = subjects(after).await;
        for (mut subject, mut restored) in subjects(before).await.into_iter().zip(restored) {
            let rows = rows_ms(&[("a", 2), ("b", 6)]);
            subject.deliver(vec![rows], 6).await.unwrap();
            restored.restore(&mut subject);
            assert_consistent(&restored);
            for (watermark_ms, key_count) in [14, 17, 100].into_iter().zip(key_counts) {
                restored.settle(watermark_ms).await;
                assert_eq!(restored.operator.key_count, key_count, "at {watermark_ms}");
                assert_consistent(&restored);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_ttl_starts_at_the_first_watermark_if_the_checkpoint_has_none() {
    let with_ttl = expiring(ProcessFunctionLimits::default());
    let without_ttl = ProcessFunctionDescriptor {
        state_ttl: None,
        ..with_ttl.clone()
    };
    let handler = Arc::new(Counting(|_| vec![]));
    let restored = Subject::each_with(with_ttl, handler.clone()).await;
    let subjects = Subject::each_with(without_ttl, handler).await;
    for (mut subject, mut restored) in subjects.into_iter().zip(restored) {
        let rows = rows_ms(&[("a", 6), ("b", 6)]);
        subject.deliver_before_watermark(rows).await;
        restored.restore(&mut subject);
        restored
            .deliver_before_watermark(rows_ms(&[("b", 7)]))
            .await;
        for (watermark_ms, key_count) in [(5, 2), (14, 2), (15, 1), (17, 0)] {
            restored.settle(watermark_ms).await;
            assert_eq!(restored.operator.key_count, key_count, "at {watermark_ms}");
            assert_consistent(&restored);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_with_a_row_at_the_last_time_never_expires() {
    // More than half of the limit is in use, so a step goes on until no check is due.
    let binding = expiring(ProcessFunctionLimits {
        max_keys: 1,
        ..ProcessFunctionLimits::default()
    });
    for mut subject in Subject::each_with(binding, Arc::new(Counting(|_| vec![]))).await {
        let row = ("a", 0, i64::MAX);
        let output = subject.deliver(vec![input_batch(&[row, row])], 0).await;
        assert_eq!(counts_of(&counts(&output.unwrap()), "a").len(), 2);
        subject.settle(i64::MAX).await;
        let output = subject.deliver(vec![input_batch(&[row])], i64::MAX).await;
        let count = counted(&output.unwrap())[0].2;
        assert_eq!(count, 3, "{}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keys_that_expire_make_room_for_new_ones() {
    let limits = ProcessFunctionLimits {
        max_keys: 100,
        max_timers: 100,
        ..ProcessFunctionLimits::default()
    };
    let handler = Arc::new(Counting(|activation| {
        vec![set("tock", activation.event_time_us + 60_000)]
    }));
    for mut subject in Subject::each_with(expiring(limits), handler).await {
        // More than half of the limit is always in use, and every key is new.
        for round in 0..50 {
            let at_ms = round * (TTL_MS + 1);
            let keys = (0..90)
                .map(|key| format!("{round}-{key}"))
                .collect::<Vec<_>>();
            let rows = keys
                .iter()
                .map(|key| (key.as_str(), at_ms))
                .collect::<Vec<_>>();
            subject.settle(at_ms).await;
            subject.deliver(vec![rows_ms(&rows)], at_ms).await.unwrap();
        }
        assert_eq!(subject.operator.key_count, 90, "{}", subject.runtime);
        assert_consistent(&subject);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_step_looks_at_a_bounded_number_of_expired_keys_while_there_is_room() {
    let binding = expiring(ProcessFunctionLimits {
        max_input_rows: 8_000,
        ..ProcessFunctionLimits::default()
    });
    let handler = Arc::new(Counting(|_| vec![]));
    let mut operator = ProcessFunctionOperator::new(binding, handler, 4).unwrap();
    let keys = (0..8_000).map(|key| key.to_string()).collect::<Vec<_>>();
    let rows = keys.iter().map(|key| (key.as_str(), 0)).collect::<Vec<_>>();
    let mut key_counts = Vec::new();
    let mut input = vec![rows_ms(&rows)];
    for watermark_ms in [0, 60, 60, 60] {
        operator
            .process_with_frontiers(&[std::mem::take(&mut input)], &[active(watermark_ms)])
            .await
            .unwrap();
        key_counts.push(operator.key_count);
        let has_due_check = watermark_ms > 0 && operator.key_count > 0;
        assert_eq!(operator.deferred_work_is_runnable(), has_due_check);
        // Rows need not wait for the clean-up.
        assert!(operator.wants_input());
    }
    assert_eq!(key_counts, [8_000, 3_904, 0, 0]);
}
