//! Process functions beside topology migrations on one node.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use laminar_connectors::connector::{DeliveryGuarantee, SourceConsistency};

use super::replay_tests::{database_without_source, next_total, register, Probe, EVENTS};
use super::tests::input_batch;
use crate::subscription::{SubscribeStart, SubscriptionPortal};
use crate::LaminarDB;

fn three_rows() -> Arc<Probe> {
    let batches = [("a", 60, 100_000), ("a", 50, 100_050), ("a", 1, 100_100)]
        .map(|row| input_batch(&[row]))
        .to_vec();
    Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches))
}

async fn subscribe(db: &LaminarDB, stream: &str) -> SubscriptionPortal {
    db.open_subscription(stream, None, SubscribeStart::Tail)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_registered_before_its_source_is_published_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let probe = three_rows();
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let db = database_without_source(directory.path(), &probe, delivery).await;
    register(&db, &probe).await.unwrap();
    let repeated = register(&db, &probe).await.unwrap_err();
    assert!(repeated.to_string().contains("activity"), "{repeated}");
    let missing = db.start().await.unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("'activity' reads source 'events', which does not exist"),
        "{missing}"
    );
    assert!(db.streams().is_empty());
    drop(db);

    let db = database_without_source(directory.path(), &probe, delivery).await;
    register(&db, &probe).await.unwrap();
    db.execute(EVENTS).await.unwrap();
    assert_eq!(db.streams().len(), 1);
    let mut portal = subscribe(&db, "activity").await;
    db.start().await.unwrap();
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 60);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_source_that_a_registered_function_cannot_read_is_not_created() {
    let directory = tempfile::tempdir().unwrap();
    let probe = three_rows();
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let db = database_without_source(directory.path(), &probe, delivery).await;
    register(&db, &probe).await.unwrap();
    let other_columns = EVENTS.replace("amount BIGINT", "amount VARCHAR");
    let refused = db.execute(&other_columns).await.unwrap_err();
    assert!(refused.to_string().contains("schema"), "{refused}");
    assert!(db.sources().is_empty());
    assert!(db.streams().is_empty());
    assert_eq!(db.process_functions().len(), 1);
}

/// Dropping a source created before the function's makes the migration create that one again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_migration_that_creates_the_source_again_keeps_its_function() {
    let directory = tempfile::tempdir().unwrap();
    let probe = three_rows();
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let parent = async || {
        let db = database_without_source(directory.path(), &probe, delivery).await;
        register(&db, &probe).await.unwrap();
        let other = "CREATE SOURCE other FROM GENERATOR ('max.rows' = '1')";
        for statement in [
            other,
            EVENTS,
            "CREATE STREAM copy AS SELECT * FROM activity",
        ] {
            db.execute(statement).await.unwrap();
        }
        db
    };
    let db = parent().await;
    db.start().await.unwrap();
    let mut portal = subscribe(&db, "copy").await;
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 60);
    assert!(db.checkpoint().await.unwrap().success);
    db.execute("DROP SOURCE other").await.unwrap();
    let mut portal = subscribe(&db, "copy").await;
    probe.available.store(2, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 110);
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    drop(portal);
    drop(db);

    let restarted = parent().await;
    restarted.start().await.unwrap();
    let mut portal = subscribe(&restarted, "copy").await;
    assert_eq!(restarted.sources().len(), 1);
    probe.available.store(3, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 111);
    restarted.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_migration_leaves_the_function_with_its_parent_topology() {
    let directory = tempfile::tempdir().unwrap();
    let probe = three_rows();
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let parent = async || {
        let db = database_without_source(directory.path(), &probe, delivery).await;
        register(&db, &probe).await.unwrap();
        db.execute(EVENTS).await.unwrap();
        db
    };
    let db = parent().await;
    let mut portal = subscribe(&db, "activity").await;
    db.start().await.unwrap();
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 60);
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    drop(portal);
    drop(db);

    let db = parent().await;
    db.migrate_topology("CREATE STREAM copy AS SELECT * FROM activity")
        .await
        .unwrap();
    assert_eq!(db.streams().len(), 2);
    db.abandon_topology_migration().await.unwrap();
    assert_eq!(db.streams().len(), 1);
    let mut portal = subscribe(&db, "activity").await;
    db.start().await.unwrap();
    probe.available.store(2, Ordering::Release);
    assert_eq!(next_total(&mut portal).await, 110);
    db.shutdown().await.unwrap();
}

#[cfg(feature = "process-remote")]
mod remote {
    use std::time::Duration;

    use super::super::replay_tests::{binding, sum};
    use super::super::tests::{remote_pipeline::worker_client, wait_until};
    use super::super::{NativeProcessFunction, ProcessCall, ProcessChanges, ProcessRuntime};
    use super::*;
    use crate::DbError;

    /// Holds every call while `is_open` is false.
    struct Gated {
        sum: Arc<dyn NativeProcessFunction>,
        is_open: std::sync::atomic::AtomicBool,
        calls: std::sync::atomic::AtomicUsize,
    }

    impl NativeProcessFunction for Gated {
        fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            while !self.is_open.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            self.sum.invoke(call)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_live_migration_waits_for_the_worker_and_goes_on_with_it() {
        let directory = tempfile::tempdir().unwrap();
        let probe = three_rows();
        let mut descriptor = binding();
        descriptor.runtime = ProcessRuntime::RemoteRust;
        let handler = Arc::new(Gated {
            sum: sum(&probe),
            is_open: true.into(),
            calls: 0.into(),
        });
        let worker_handler = Arc::clone(&handler) as _;
        let timeout = Duration::from_secs(10);
        let (client, shutdown, worker) =
            worker_client(descriptor.clone(), worker_handler, timeout).await;
        let delivery = DeliveryGuarantee::AtLeastOnce;
        let db = database_without_source(directory.path(), &probe, delivery).await;
        db.register_remote_process_function("activity", "events", descriptor, client)
            .await
            .unwrap();
        db.execute(EVENTS).await.unwrap();
        let mut portal = subscribe(&db, "activity").await;
        db.start().await.unwrap();
        probe.available.store(1, Ordering::Release);
        assert_eq!(next_total(&mut portal).await, 60);
        assert!(db.checkpoint().await.unwrap().success);

        handler.is_open.store(false, Ordering::Release);
        probe.available.store(2, Ordering::Release);
        wait_until(|| handler.calls.load(Ordering::Acquire) == 2).await;
        let migration = tokio::spawn({
            let db = Arc::clone(&db);
            async move {
                db.execute("CREATE STREAM copy AS SELECT * FROM activity")
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!migration.is_finished());
        handler.is_open.store(true, Ordering::Release);
        migration.await.unwrap().unwrap();

        let mut portal = subscribe(&db, "copy").await;
        probe.available.store(3, Ordering::Release);
        assert_eq!(next_total(&mut portal).await, 111);
        assert_eq!(handler.calls.load(Ordering::Acquire), 3);
        db.shutdown().await.unwrap();
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }
}
