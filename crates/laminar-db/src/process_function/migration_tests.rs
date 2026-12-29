//! Process functions beside topology migrations on one node.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use laminar_connectors::connector::{DeliveryGuarantee, SourceConsistency};

use super::named_output_tests::{letters, subscribe, triage_descriptor, Letter, Triage};
use super::replay_tests::{database_without_source, next_total, register, Probe, EVENTS};
use super::tests::{input_batch, received_rows, totals};
use super::{LateRowPolicy, ProcessFunctionDescriptor, RecordErrorPolicy};
use crate::LaminarDB;

fn three_rows() -> Arc<Probe> {
    let batches = [("a", 60, 100_000), ("a", 50, 100_050), ("a", 1, 100_100)]
        .map(|row| input_batch(&[row]))
        .to_vec();
    Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches))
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
async fn dropping_another_object_with_the_name_of_a_waiting_function_keeps_the_function() {
    let directory = tempfile::tempdir().unwrap();
    let probe = three_rows();
    let checkpointed =
        database_without_source(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce).await;
    for db in [checkpointed, LaminarDB::open().unwrap()] {
        register(&db, &probe).await.unwrap();
        db.execute("CREATE SOURCE activity (id BIGINT)")
            .await
            .unwrap();
        db.execute("DROP SOURCE activity").await.unwrap();
        assert_eq!(db.process_functions().len(), 1);
    }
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
async fn a_migration_keeps_the_function_and_can_create_its_source_again() {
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
    for change in [
        "DROP SOURCE events",
        "DROP SOURCE events CASCADE",
        "DROP STREAM activity CASCADE",
    ] {
        let refused = db.execute(change).await.unwrap_err().to_string();
        let reason = "process function 'activity' cannot be dropped";
        assert!(refused.contains(reason), "{change}: {refused}");
    }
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

/// The database of a restart in which `version` of the function runs.
async fn restarted_with(
    path: &std::path::Path,
    probe: &Arc<Probe>,
    version: ProcessFunctionDescriptor,
) -> Arc<LaminarDB> {
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let db = database_without_source(path, probe, delivery).await;
    db.register_native_process_function("activity", "events", version, Arc::new(Triage))
        .await
        .unwrap();
    db
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_version_changes_the_outputs_that_nothing_reads_and_keeps_the_state() {
    let directory = tempfile::tempdir().unwrap();
    let batches = [
        ("a", 60, 100_000),
        ("a", -1, 100_050),
        ("a", 100, 100_100),
        ("a", 5, 100_150),
    ]
    .map(|row| input_batch(&[row]))
    .to_vec();
    let probe = Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches));
    let one_output = ProcessFunctionDescriptor {
        named_outputs: Vec::new(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
        ..triage_descriptor()
    };
    let restarted = |version| restarted_with(directory.path(), &probe, version);

    let db = restarted(one_output.clone()).await;
    db.execute(EVENTS).await.unwrap();
    let mut activity = subscribe(&db, "activity").await;
    db.start().await.unwrap();
    probe.available.store(1, Ordering::Release);
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [60]);
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    drop((activity, db));

    let db = restarted(triage_descriptor()).await;
    db.migrate_topology("CREATE STREAM alerted AS SELECT account, amount FROM activity_alerts")
        .await
        .unwrap();
    let mut activity = subscribe(&db, "activity").await;
    let mut dead_letters = subscribe(&db, "activity_dead_letter").await;
    db.start().await.unwrap();
    probe.available.store(3, Ordering::Release);
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [160]);
    assert_eq!(
        letters(&received_rows(&mut dead_letters, 1).await),
        [Letter::refused_row("a", -1, 100_050)]
    );
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    drop((activity, dead_letters, db));

    let mut other_alerts = triage_descriptor();
    let mut columns = other_alerts.named_outputs[0].schema.fields().to_vec();
    columns.push(Arc::new(Field::new("note", DataType::Utf8, true)));
    other_alerts.named_outputs[0].schema = Arc::new(Schema::new(columns));
    for (version, reason) in [(other_alerts, "identity"), (one_output, "activity_alerts")] {
        let refused = restarted(version).await;
        refused.execute(EVENTS).await.unwrap();
        let error = refused.start().await.unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
        let _ = refused.shutdown().await;
    }

    let only_alerts = ProcessFunctionDescriptor {
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
        ..triage_descriptor()
    };
    let db = restarted(only_alerts).await;
    db.execute(EVENTS).await.unwrap();
    db.start().await.unwrap();
    assert_eq!(db.streams().len(), 3);
    let mut activity = subscribe(&db, "activity").await;
    probe.available.store(4, Ordering::Release);
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [165]);
    db.shutdown().await.unwrap();
}

#[cfg(feature = "process-remote")]
mod remote {
    use std::time::Duration;

    use super::super::tests::descriptor;
    use super::super::tests::remote_pipeline::{worker_client, DelayedActivity};
    use super::super::ProcessRuntime;
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_live_migration_waits_for_the_worker_and_goes_on_with_it() {
        let directory = tempfile::tempdir().unwrap();
        let batches = [("a", 60, 100_000), ("a", 999, 100_050), ("a", 1, 100_100)]
            .map(|row| input_batch(&[row]))
            .to_vec();
        let probe = Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches));
        let mut descriptor = descriptor();
        descriptor.runtime = ProcessRuntime::RemoteRust;
        let (handler, release) = DelayedActivity::new();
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
        assert_eq!(totals(&received_rows(&mut portal, 1).await), [60]);
        assert!(db.checkpoint().await.unwrap().success);

        probe.available.store(2, Ordering::Release);
        tokio::time::timeout(timeout, handler.entered.notified())
            .await
            .unwrap();
        let migration = tokio::spawn({
            let db = Arc::clone(&db);
            async move {
                db.execute("CREATE STREAM copy AS SELECT * FROM activity")
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!migration.is_finished());
        release.send(()).unwrap();
        migration.await.unwrap().unwrap();

        let mut portal = subscribe(&db, "copy").await;
        probe.available.store(3, Ordering::Release);
        assert_eq!(totals(&received_rows(&mut portal, 1).await), [1_060]);
        db.shutdown().await.unwrap();
        shutdown.cancel();
        worker.await.unwrap().unwrap();
    }
}
