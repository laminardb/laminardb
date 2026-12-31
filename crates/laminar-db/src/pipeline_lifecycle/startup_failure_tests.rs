use super::*;

async fn roundtrip(error: DbError) -> DbError {
    let attempt = StartupAttempt::new();
    attempt.complete(Err(error));
    attempt.wait().await.expect_err("startup must fail")
}

#[tokio::test]
async fn startup_attempt_preserves_every_terminal_error_variant() {
    assert!(matches!(
        roundtrip(DbError::PipelineTerminal("pipeline poison".into())).await,
        DbError::PipelineTerminal(reason) if reason == "pipeline poison"
    ));
    assert!(matches!(
        roundtrip(DbError::BackpressureFail("bounded queue".into())).await,
        DbError::BackpressureFail(reason) if reason == "bounded queue"
    ));
    assert!(matches!(
        roundtrip(DbError::GraphBufferBudgetExceeded {
            node: "target".into(), port: 1, batches: 2, bytes: 17,
            max_batches: 4, max_bytes: Some(16),
        }).await,
        DbError::GraphBufferBudgetExceeded {
            node, port: 1, batches: 2, bytes: 17, max_batches: 4, max_bytes: Some(16),
        } if node == "target"
    ));
    assert!(matches!(
        roundtrip(DbError::ShuffleTerminal("invalid owner".into())).await,
        DbError::ShuffleTerminal(reason) if reason == "invalid owner"
    ));
    assert!(matches!(
        roundtrip(DbError::ManagedStateBudgetExceeded {
            context: "restore budget".into(),
            accounted_bytes: 17,
            limit_bytes: 16,
        })
        .await,
        DbError::ManagedStateBudgetExceeded {
            context,
            accounted_bytes: 17,
            limit_bytes: 16,
        } if context == "restore budget"
    ));
}

#[tokio::test]
async fn failed_start_cleanup_cancels_the_prepared_runtime_generation() {
    let db = LaminarDB::open().unwrap();
    let prepared = tokio_util::sync::CancellationToken::new();
    *db.runtime_shutdown.write() = prepared.clone();

    db.cleanup_failed_start().await.unwrap();

    assert!(prepared.is_cancelled());
    db.shutdown().await.unwrap();
}

/// The part of a start that replaces the coordinator, before recovery selects a checkpoint.
async fn replace_coordinator(db: &LaminarDB) {
    db.initialize_checkpointing(
        crate::pipeline_identity::PipelineRegistrations::new(
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
            std::iter::empty(),
        ),
        &crate::exchange_plan::ExchangePlan::default(),
        RuntimeMode::Local,
        None,
        None,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_restarting_pipeline_keeps_serving_its_committed_cut() {
    let storage = tempfile::tempdir().unwrap();
    let db = LaminarDB::builder()
        .storage_dir(storage.path())
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    db.execute("CREATE SOURCE gen FROM GENERATOR ('max.rows' = '1')")
        .await
        .unwrap();
    db.execute("CREATE MATERIALIZED VIEW ids AS SELECT seq, COUNT(*) AS n FROM gen GROUP BY seq")
        .await
        .unwrap();
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    let read = || db.query_committed("SELECT n FROM ids", crate::CommittedRead::Latest);
    let served = read().await.unwrap();
    db.stop_pipeline().await.unwrap();
    assert_eq!(read().await.unwrap().epoch, served.epoch);

    replace_coordinator(&db).await;

    assert_eq!(read().await.unwrap().epoch, served.epoch);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_start_that_fails_before_recovery_keeps_the_committed_topology() {
    let storage = tempfile::tempdir().unwrap();
    let db = LaminarDB::builder()
        .storage_dir(storage.path())
        .checkpoint(laminar_core::streaming::StreamCheckpointConfig {
            interval_ms: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    db.execute("CREATE SOURCE gen FROM GENERATOR ('max.rows' = '1')")
        .await
        .unwrap();
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    db.stop_pipeline().await.unwrap();

    // A failed start leaves the coordinator it installed, before recovery found the checkpoint.
    replace_coordinator(&db).await;
    assert!(db
        .coordinator
        .lock()
        .await
        .as_ref()
        .is_some_and(|coordinator| coordinator.last_committed_manifest().is_none()));

    let error = db
        .execute("CREATE STREAM ids AS SELECT seq FROM gen")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("LDB-6043"), "{error}");
    db.shutdown().await.unwrap();
}
