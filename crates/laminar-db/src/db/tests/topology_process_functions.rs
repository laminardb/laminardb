//! A running cluster changes its topology beside a process function, which keeps its state.

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use laminar_core::cluster::control::CatalogObjectKind;

use super::*;
use crate::process_function::named_output_tests::{letters, triage_descriptor, Letter, Triage};
use crate::process_function::tests::{input_batch, totals};

const SECOND_US: i64 = 1_000_000;

fn sink(name: &str, input: &str) -> String {
    format!("CREATE SINK {name} FROM {input} INTO \"planning-sink\" ('topic' = '{name}')")
}

/// A sealed catalog in which [`Triage`] runs over the accounts of `trades`.
async fn cluster_with_function() -> Fixture {
    cluster_with_function_over("trades", &[]).await
}

/// The same with a function that reads `input`, one of `streams` or `trades`.
async fn cluster_with_function_over(input: &str, streams: &[&str]) -> Fixture {
    let (authority, process, _) = preparation_authority().await;
    let mut fixture = Fixture::unsealed(authority, HARNESS_DELIVERY).await;
    fixture.process_lease = Some(process);
    let db = &fixture.db;
    db.register_native_process_function("activity", input, triage_descriptor(), Arc::new(Triage))
        .await
        .unwrap();
    let mut catalog = vec![
        "CREATE SOURCE trades (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
         FROM \"planning-accounts\" ('topic' = 'old')"
            .into(),
    ];
    catalog.extend(streams.iter().map(ToString::to_string));
    catalog.extend(db.process_function_bootstrap_sql("activity").unwrap());
    catalog.push(sink("totals", "activity"));
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    fixture
}

fn deliver(probe: &runtime_probe::InstallationProbe, row: (&str, i64, i64), position: u64) {
    let batch = runtime_probe::positioned(input_batch(&[row]), position);
    let mut input = probe.input.lock();
    input.entry("trades".into()).or_default().push_back(batch);
}

#[tokio::test]
async fn topology_migration_keeps_the_state_of_a_process_function() {
    let fixture = Box::pin(cluster_with_function()).await;
    let probe = Box::pin(start_parent(&fixture)).await;
    deliver(&probe, ("a", 100, 1_000), 0);
    deliver(&probe, ("a", 7, 2_000), 1);
    wait_until(|| totals(&received(&probe, "totals")) == [100, 107]).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    let addition = request(
        1701,
        vec![
            sink("letters", "activity_dead_letter"),
            "CREATE STREAM alert_counts AS SELECT account, COUNT(*) AS alerts \
             FROM activity_alerts GROUP BY account EMIT CHANGES"
                .into(),
            sink("alert_counts_out", "alert_counts"),
            "CREATE STREAM totals_per_second AS SELECT account, COUNT(*) AS totals \
             FROM activity GROUP BY account, TUMBLE(ts, INTERVAL '1' SECOND) \
             EMIT ON WINDOW CLOSE"
                .into(),
            sink("windows", "totals_per_second"),
        ],
    );
    Box::pin(fixture.db.submit_cluster_topology_change(&addition))
        .await
        .unwrap();
    active(&fixture, addition.operation_id).await;

    // The timer that the first rows set fires after the migration, and fails.
    deliver(&probe, ("b", 100, 10 * SECOND_US), 2);
    wait_until(|| !received(&probe, "letters").is_empty()).await;
    deliver(&probe, ("a", 3, 1_000), 3);
    deliver(&probe, ("a", 5, 11 * SECOND_US), 4);
    wait_until(|| totals(&received(&probe, "totals")) == [100, 107, 100, 112]).await;
    wait_until(|| letters(&received(&probe, "letters")).len() == 2).await;
    let failed_timer = Letter {
        error: Some("tick failed".into()),
        timer: Some("tick".into()),
        ..Letter::of("a", SECOND_US + 2_000, "timer_error")
    };
    assert_eq!(
        letters(&received(&probe, "letters")),
        [failed_timer, Letter::late_row("a", 3, 1_000)]
    );
    wait_until(|| !received(&probe, "alert_counts_out").is_empty()).await;
    let alerts = received(&probe, "alert_counts_out");
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0]["account"].as_string::<i32>().value(0), "b");
    assert_eq!(alerts[0]["alerts"].as_primitive::<Int64Type>().value(0), 1);
    wait_until(|| !received(&probe, "windows").is_empty()).await;
    let windows = received(&probe, "windows");
    assert_eq!(windows[0]["account"].as_string::<i32>().value(0), "b");
    assert_eq!(windows[0]["totals"].as_primitive::<Int64Type>().value(0), 1);
    let metrics = fixture.db.engine_metrics().unwrap();
    let counters = metrics.flow.process.counters("activity");
    assert_eq!(counters.skipped_records.get(), 1);

    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);
    let prior_starts = probe.starts.lock().len();
    super::super::recovery::restart_settled_target(&fixture, &probe, prior_starts).await;
    super::super::recovery::released(&fixture).await;
    deliver(&probe, ("a", 1, 12 * SECOND_US), 5);
    wait_until(|| totals(&received(&probe, "totals")).last() == Some(&113)).await;
    Box::pin(fixture.db.shutdown()).await.unwrap();
}

/// Every node stops between the commit of a change and the first checkpoint of its target.
#[tokio::test]
async fn a_committed_target_with_a_process_function_cold_starts_before_its_first_checkpoint() {
    let fixture = Box::pin(cluster_with_function()).await;
    let probe = Box::pin(start_parent(&fixture)).await;
    deliver(&probe, ("a", 100, 1_000), 0);
    wait_until(|| totals(&received(&probe, "totals")) == [100]).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);
    let addition = request(1702, vec![sink("letters", "activity_dead_letter")]);
    Box::pin(fixture.db.submit_cluster_topology_change(&addition))
        .await
        .unwrap();
    active(&fixture, addition.operation_id).await;

    let prior_starts = probe.starts.lock().len();
    super::super::recovery::cold_start_committed_target(&fixture, &probe, prior_starts).await;
    super::super::recovery::released(&fixture).await;
    deliver(&probe, ("a", 7, 2_000), 1);
    wait_until(|| totals(&received(&probe, "totals")) == [100, 107]).await;
    Box::pin(fixture.db.shutdown()).await.unwrap();
}

#[tokio::test]
async fn topology_changes_leave_the_function_and_its_source_as_they_are() {
    let fixture = Box::pin(cluster_with_function()).await;
    let changed = "CREATE OR REPLACE STREAM activity AS SELECT * FROM trades";
    for (change, reason) in [
        ("DROP STREAM activity", "cannot be dropped"),
        ("DROP STREAM activity_alerts", "drop 'activity' instead"),
        ("DROP SOURCE trades", "activity"),
        (changed, "is an output of process function 'activity'"),
    ] {
        let result = fixture.validate(&[change.into()]).await;
        let error = result.unwrap_err().to_string();
        assert!(error.contains(reason), "{change}: {error}");
    }
    let added = [sink("letters", "activity_dead_letter")];
    let plan = fixture.validate(&added).await.unwrap();
    let function_streams = plan.objects.iter().filter_map(|object| {
        let kept = object.transition == ClusterTopologyObjectTransition::Preserve;
        let input = object.dependencies.first()?.as_str();
        let state = object.managed_state_contract.as_deref();
        (kept && object.kind == CatalogObjectKind::Stream).then_some((
            object.name.as_str(),
            input,
            state,
        ))
    });
    assert_eq!(
        function_streams.collect::<Vec<_>>(),
        [
            ("activity", "trades", Some("process_function_v1")),
            ("activity_alerts", "activity", None),
            ("activity_dead_letter", "activity", None),
        ]
    );
    fixture.db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_stream_cannot_read_the_function_that_reads_it() {
    let large = "CREATE STREAM large AS SELECT account, amount, ts FROM trades WHERE amount > 10";
    let fixture = Box::pin(cluster_with_function_over("large", &[large])).await;
    for output in ["activity", "activity_alerts"] {
        let change = format!("CREATE OR REPLACE STREAM large AS SELECT * FROM {output}");
        let error = fixture.validate(&[change]).await.unwrap_err().to_string();
        assert!(error.contains("through a cycle"), "{output}: {error}");
    }
    fixture.db.shutdown().await.unwrap();
}
