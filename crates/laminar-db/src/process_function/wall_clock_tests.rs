//! Timers of the wall clock in a pipeline.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use laminar_connectors::connector::{DeliveryGuarantee, SourceConsistency};

use super::each_activation::{Activation, EachActivation, Proposal};
use super::named_output_tests::subscribe;
use super::replay_tests::{binding, database, next_total, Probe};
use super::tests::{input_batch, received_rows};
use super::{ProcessFunctionDescriptor, TimerOperation};
use crate::DbError;

const DELAY_US: i64 = 100_000;

/// Publishes the amount of a row again once the delay has passed, unless it still has to wait.
struct Echo {
    waits: bool,
}

impl EachActivation for Echo {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let echo = TimerOperation::Set {
            at_us: activation.processing_time_us.unwrap() + DELAY_US,
        };
        if activation.timer.is_some() && self.waits {
            return Ok(Proposal {
                timers: vec![("echo", echo)],
                ..Proposal::default()
            });
        }
        let amount = activation.amount.or(activation.state);
        Ok(Proposal {
            output: vec![input_batch(&[(
                &activation.key,
                amount.unwrap(),
                activation.event_time_us,
            )])],
            state: Some(activation.amount),
            timers: Vec::from_iter(activation.amount.map(|_| ("echo", echo))),
            ..Proposal::default()
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timer_of_the_wall_clock_fires_behind_a_silent_source_and_once_over_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::with_batches(
        SourceConsistency::Replayable,
        vec![input_batch(&[("a", 7, 100_000)])],
    ));
    probe.available.store(1, Ordering::Release);
    let start = async |echo: Echo| {
        let db = database(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
        let binding = ProcessFunctionDescriptor {
            processing_time_timer_names: vec!["echo".into()],
            ..binding()
        };
        db.register_native_process_function("activity", "events", binding, Arc::new(echo))
            .await
            .unwrap();
        let portal = subscribe(&db, "activity").await;
        db.start().await.unwrap();
        (db, portal)
    };

    let (first, mut portal) = start(Echo { waits: true }).await;
    assert_eq!(next_total(&mut portal).await, 7);
    assert!(first.checkpoint().await.unwrap().success);
    first.shutdown().await.unwrap();
    drop((portal, first));

    // The timer comes due while nothing runs, or soon after the start.
    let (second, mut portal) = start(Echo { waits: false }).await;
    let echo = received_rows(&mut portal, 1).await;
    assert_eq!(echo, [input_batch(&[("a", 7, 100_000)])]);
    assert!(second.checkpoint().await.unwrap().success);
    second.shutdown().await.unwrap();
    drop((portal, second));

    let (third, mut portal) = start(Echo { waits: false }).await;
    let again = tokio::time::timeout(Duration::from_millis(500), portal.next_frame()).await;
    assert!(again.is_err(), "{again:?}");
    assert_eq!(third.last_fault(), None);
    third.shutdown().await.unwrap();
}
