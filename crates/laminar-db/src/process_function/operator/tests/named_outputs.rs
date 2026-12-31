use std::sync::Arc;

use super::{Subject, SECOND_US};
use crate::process_function::named_output_tests::{letters, triage_descriptor, Letter, Triage};
use crate::process_function::tests::{input_batch, totals};
use crate::process_function::{
    LateRowPolicy, ProcessFunctionDescriptor, ProcessFunctionLimits, RecordErrorPolicy,
};

async fn subjects(binding: ProcessFunctionDescriptor) -> Vec<Subject> {
    Subject::each_with(binding, Arc::new(Triage)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_writes_to_the_outputs_that_it_names() {
    for mut subject in subjects(triage_descriptor()).await {
        let rows = [("a", 100, 0), ("b", 5, 0), ("a", 250, 1)];
        let output = subject.deliver(vec![input_batch(&rows)], 0).await.unwrap();
        assert_eq!(totals(&output), [100, 5, 350], "{}", subject.runtime);
        let [alerts, dead_letters] = &subject.side_output[..] else {
            panic!("{}: one named output and the dead letters", subject.runtime);
        };
        let expected = input_batch(&[("a", 100, 0), ("a", 250, 1)]);
        assert_eq!(alerts[..], [expected], "{}", subject.runtime);
        assert!(dead_letters.is_empty(), "{}", subject.runtime);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_record_changes_nothing_and_becomes_a_dead_letter() {
    let binding = ProcessFunctionDescriptor {
        // Neither the failed rows nor their letters fit into the output of one call.
        limits: ProcessFunctionLimits {
            max_output_rows: 1,
            ..ProcessFunctionLimits::default()
        },
        ..triage_descriptor()
    };
    for mut subject in subjects(binding).await {
        let runtime = subject.runtime;
        let rows = [("a", 7, 0), ("b", -1, 0), ("c", -2, 1)];
        let output = subject.deliver(vec![input_batch(&rows)], 0).await.unwrap();
        assert_eq!(totals(&output), [7], "{runtime}");
        assert_eq!(subject.operator.key_count, 1, "{runtime}");
        assert_eq!(
            letters(&subject.side_output[1]),
            [
                Letter::refused_row("b", -1, 0),
                Letter::refused_row("c", -2, 1)
            ],
            "{runtime}"
        );

        let output = subject.deliver(Vec::new(), 1_000).await.unwrap();
        assert!(output.is_empty(), "{runtime}");
        let failed_timer = Letter {
            error: Some("tick failed".into()),
            timer: Some("tick".into()),
            ..Letter::of("a", SECOND_US, "timer_error")
        };
        assert_eq!(
            letters(&subject.side_output[1])[2..],
            [failed_timer],
            "{runtime}"
        );
        assert_eq!(subject.counters.skipped_records.get(), 3, "{runtime}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_row_becomes_a_dead_letter_if_the_function_declares_it() {
    for late_row_policy in [LateRowPolicy::DeadLetter, LateRowPolicy::Drop] {
        let binding = ProcessFunctionDescriptor {
            late_row_policy,
            ..triage_descriptor()
        };
        for mut subject in subjects(binding).await {
            let runtime = subject.runtime;
            subject.deliver(Vec::new(), 1_000).await.unwrap();
            let rows = [("a", 1, SECOND_US), ("a", 2, SECOND_US - 1)];
            let output = subject
                .deliver(vec![input_batch(&rows)], 1_000)
                .await
                .unwrap();
            assert_eq!(totals(&output), [1], "{runtime}");
            assert_eq!(subject.counters.late_rows.get(), 1, "{runtime}");
            let late_row = Letter::late_row("a", 2, SECOND_US - 1);
            let is_declared = late_row_policy == LateRowPolicy::DeadLetter;
            let expected = is_declared.then_some(late_row);
            assert_eq!(
                letters(&subject.side_output[1]),
                Vec::from_iter(expected),
                "{runtime}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_rows_are_dead_letters_also_when_record_errors_stop_the_pipeline() {
    let binding = ProcessFunctionDescriptor {
        record_error_policy: RecordErrorPolicy::Fail,
        ..triage_descriptor()
    };
    for mut subject in subjects(binding).await {
        subject.deliver(Vec::new(), 1_000).await.unwrap();
        let late_row = input_batch(&[("a", 2, 0)]);
        subject.deliver(vec![late_row], 1_000).await.unwrap();
        assert_eq!(letters(&subject.side_output[1]).len(), 1);
        let failing_row = input_batch(&[("a", -1, SECOND_US)]);
        let error = subject.deliver(vec![failing_row], 1_000).await.unwrap_err();
        assert!(error.requires_pipeline_halt(), "{error}");
    }
}
