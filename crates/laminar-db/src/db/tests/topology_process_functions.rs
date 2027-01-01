//! A running cluster changes its topology beside a process function, which keeps its state.

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use laminar_core::checkpoint::PipelineIdentity;
use laminar_core::cluster::control::CatalogObjectKind;

use super::*;
use crate::process_function::named_output_tests::{letters, triage_descriptor, Letter, Triage};
use crate::process_function::tests::{input_batch, totals};

const SECOND_US: i64 = 1_000_000;

fn sink(name: &str, input: &str) -> String {
    format!("CREATE SINK {name} FROM {input} INTO \"planning-sink\" ('topic' = '{name}')")
}

const TRADES: &str = "CREATE SOURCE trades (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
     ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) \
     FROM \"planning-accounts\" ('topic' = 'old')";

async fn register_triage(db: &LaminarDB, input: &str) {
    let handler = Arc::new(Triage);
    db.register_native_process_function("activity", input, triage_descriptor(), handler)
        .await
        .unwrap();
}

async fn unsealed_node() -> Fixture {
    let (authority, process, _) = preparation_authority().await;
    let mut fixture = Fixture::unsealed(authority, HARNESS_DELIVERY).await;
    fixture.process_lease = Some(process);
    fixture
}

/// A sealed catalog in which [`Triage`] runs over the accounts of `trades`.
async fn cluster_with_function() -> Fixture {
    cluster_with_function_over("trades", &[]).await
}

/// The same with a function that reads `input`, one of `streams` or `trades`.
async fn cluster_with_function_over(input: &str, streams: &[&str]) -> Fixture {
    let fixture = unsealed_node().await;
    let db = &fixture.db;
    register_triage(db, input).await;
    let mut catalog = vec![TRADES.into()];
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
    let changed_alerts = "CREATE OR REPLACE STREAM activity_alerts AS \
                          SELECT account, total AS amount, ts FROM activity";
    for (change, reason) in [
        ("DROP STREAM activity", "depended on by totals"),
        ("DROP STREAM activity_alerts", "drop 'activity' instead"),
        ("DROP SOURCE trades", "activity"),
        (changed, "is an output of process function 'activity'"),
        (
            changed_alerts,
            "is an output of process function 'activity'",
        ),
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

/// A sealed catalog without a function, on a node that offers [`Triage`] over `trades`.
async fn cluster_that_offers_function() -> Fixture {
    let fixture = unsealed_node().await;
    let catalog = [
        TRADES.to_owned(),
        "CREATE STREAM volumes AS SELECT account, SUM(amount) AS volume FROM trades \
         GROUP BY account EMIT CHANGES"
            .into(),
        sink("volumes_out", "volumes"),
    ];
    let db = &fixture.db;
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    register_triage(db, "trades").await;
    // A restarted node finds the catalog sealed, and its registration changes nothing in it.
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    fixture
}

/// Whether a batch of `volumes_out` holds `volume`.
fn has_volume(probe: &runtime_probe::InstallationProbe, volume: i64) -> bool {
    let batches = received(probe, "volumes_out");
    let mut volumes = batches
        .iter()
        .flat_map(|batch| batch["volume"].as_primitive::<Int64Type>().values());
    volumes.any(|received| *received == volume)
}

async fn change_topology(fixture: &Fixture, operation: u128, parent: u64, statements: &[&str]) {
    let mut change = request(
        operation,
        statements.iter().map(|sql| (*sql).into()).collect(),
    );
    change.expected_parent_version = TopologyVersion::new(parent).unwrap();
    when_planning_idle(|| Box::pin(fixture.db.submit_cluster_topology_change(&change)))
        .await
        .unwrap();
    active(fixture, change.operation_id).await;
}

const CREATE_ACTIVITY: &str = "CREATE STREAM activity AS SELECT * FROM laminar_process('trades')";

#[tokio::test]
async fn a_running_cluster_adds_drops_and_recreates_a_process_function() {
    let fixture = Box::pin(cluster_that_offers_function()).await;
    let probe = Box::pin(start_parent(&fixture)).await;
    let is_running = || fixture.db.process_functions()[0].is_running;
    assert!(!is_running());
    deliver(&probe, ("a", 100, 1_000), 0);
    wait_until(|| has_volume(&probe, 100)).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    let (totals_sink, alerts_sink) = (
        sink("totals", "activity"),
        sink("alerts", "activity_alerts"),
    );
    let creation = [CREATE_ACTIVITY, &totals_sink, &alerts_sink];
    Box::pin(change_topology(&fixture, 1711, 1, &creation)).await;
    assert!(is_running());
    deliver(&probe, ("a", 7, 2_000), 1);
    deliver(&probe, ("a", 5, 3_000), 2);
    wait_until(|| totals(&received(&probe, "totals")) == [7, 12]).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    let removal = [
        "DROP SINK alerts",
        "DROP SINK totals",
        "DROP STREAM activity",
    ];
    Box::pin(change_topology(&fixture, 1712, 2, &removal)).await;
    assert!(!is_running());
    deliver(&probe, ("a", 1, 4_000), 3);
    wait_until(|| has_volume(&probe, 113)).await;
    assert_eq!(totals(&received(&probe, "totals")), [7, 12]);
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    // Another stream takes the name of one of its outputs meanwhile.
    let other = "CREATE STREAM activity_alerts AS SELECT account, COUNT(*) AS trades FROM trades \
                 GROUP BY account EMIT CHANGES";
    Box::pin(change_topology(&fixture, 1713, 3, &[other])).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);
    let removal = ["DROP STREAM activity_alerts"];
    Box::pin(change_topology(&fixture, 1714, 4, &removal)).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    Box::pin(change_topology(&fixture, 1715, 5, &creation)).await;
    assert!(is_running());
    let catalog = fixture.db.catalog_manifest_inventory().unwrap();
    let generations = ["activity", "activity_alerts", "activity_dead_letter"].map(|output| {
        let mut entries = catalog.iter();
        let entry = entries.find(|entry| entry.canonical_name == output);
        entry.unwrap().catalog_generation
    });
    assert_eq!(generations, [2, 3, 2]);
    deliver(&probe, ("a", 2, 5_000), 4);
    wait_until(|| totals(&received(&probe, "totals")) == [7, 12, 2]).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);

    let prior_starts = probe.starts.lock().len();
    super::super::recovery::restart_settled_target(&fixture, &probe, prior_starts).await;
    super::super::recovery::released(&fixture).await;
    deliver(&probe, ("a", 4, 6_000), 5);
    wait_until(|| totals(&received(&probe, "totals")) == [7, 12, 2, 6]).await;
    Box::pin(fixture.db.shutdown()).await.unwrap();
}

#[tokio::test]
async fn a_cluster_that_added_a_function_cold_starts_before_its_first_checkpoint() {
    let fixture = Box::pin(cluster_that_offers_function()).await;
    let probe = Box::pin(start_parent(&fixture)).await;
    deliver(&probe, ("a", 100, 1_000), 0);
    wait_until(|| has_volume(&probe, 100)).await;
    assert!(Box::pin(fixture.db.checkpoint()).await.unwrap().success);
    let totals_sink = sink("totals", "activity");
    let creation = [CREATE_ACTIVITY, &totals_sink];
    Box::pin(change_topology(&fixture, 1721, 1, &creation)).await;

    let prior_starts = probe.starts.lock().len();
    super::super::recovery::cold_start_committed_target(&fixture, &probe, prior_starts).await;
    super::super::recovery::released(&fixture).await;
    deliver(&probe, ("a", 7, 2_000), 1);
    wait_until(|| totals(&received(&probe, "totals")) == [7]).await;
    Box::pin(fixture.db.shutdown()).await.unwrap();
}

/// The first start of a cluster, whose configuration creates the function.
#[tokio::test]
async fn a_bootstrap_statement_creates_every_output_of_a_process_function() {
    let fixture = unsealed_node().await;
    let db = &fixture.db;
    let totals = sink("totals", "activity");
    let catalog = [CREATE_ACTIVITY.to_owned(), TRADES.into(), totals];
    let refusal = async |catalog: &[String]| {
        let refused = db.execute_cluster_bootstrap_batch(catalog).await;
        refused.unwrap_err().to_string()
    };
    let unregistered = refusal(&catalog).await;
    assert!(
        unregistered.contains("no process function with the output 'activity' is registered"),
        "{unregistered}"
    );
    register_triage(db, "trades").await;
    let alerts =
        "CREATE STREAM activity_alerts AS SELECT * FROM laminar_process_output('activity')";
    let alone = refusal(&[TRADES.into(), alerts.into()]).await;
    assert!(alone.contains("cannot be created alone"), "{alone}");
    let undefined = refusal(&[TRADES.replace("trades", "orders")]).await;
    assert!(
        undefined.contains("reads 'trades', which the catalog of the cluster does not define"),
        "{undefined}"
    );
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    // A restarted node finds the catalog sealed.
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    for other in [
        CREATE_ACTIVITY.replace("trades", "orders"),
        CREATE_ACTIVITY.replace("activity", "unknown"),
    ] {
        let other = refusal(&[other, TRADES.into(), sink("totals", "activity")]).await;
        assert!(other.contains("must exactly match"), "{other}");
    }
    let entries = db.catalog_manifest_inventory().unwrap();
    let names = entries.iter().map(|entry| entry.canonical_name.as_str());
    assert_eq!(
        names.collect::<Vec<_>>(),
        [
            "trades",
            "activity",
            "activity_alerts",
            "activity_dead_letter",
            "totals"
        ]
    );
    assert!(db.process_functions()[0].is_running);
    db.shutdown().await.unwrap();
}

fn names_with(
    plan: &ClusterTopologyValidation,
    transition: ClusterTopologyObjectTransition,
) -> Vec<&str> {
    let objects = plan.objects.iter();
    objects
        .filter(|object| object.transition == transition)
        .map(|object| object.name.as_str())
        .collect()
}

#[tokio::test]
async fn a_change_creates_and_drops_a_process_function_whole() {
    let offering = Box::pin(cluster_that_offers_function()).await;
    let plan = offering.validate(&[CREATE_ACTIVITY.into()]).await.unwrap();
    assert_eq!(
        names_with(&plan, ClusterTopologyObjectTransition::AddFutureOnly),
        ["activity", "activity_alerts", "activity_dead_letter"]
    );
    for (change, reason) in [
        (
            "CREATE STREAM other AS SELECT * FROM laminar_process('trades')",
            "other",
        ),
        (
            "CREATE STREAM activity AS SELECT * FROM laminar_process('volumes')",
            "trades",
        ),
    ] {
        let error = offering.validate(&[change.into()]).await.unwrap_err();
        assert!(error.to_string().contains(reason), "{change}: {error}");
    }
    offering.db.shutdown().await.unwrap();

    let running = Box::pin(cluster_with_function()).await;
    let removal = ["DROP SINK totals".into(), "DROP STREAM activity".into()];
    let plan = running.validate(&removal).await.unwrap();
    assert_eq!(
        names_with(&plan, ClusterTopologyObjectTransition::Remove),
        [
            "activity",
            "activity_alerts",
            "activity_dead_letter",
            "totals"
        ]
    );
    let [drop_sink, drop_function] = removal;
    let recreation = [drop_sink, drop_function, CREATE_ACTIVITY.into()];
    let error = running.validate(&recreation).await.unwrap_err().to_string();
    assert!(error.contains("dropped and recreated in one"), "{error}");
    running.db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_change_creates_a_process_function_with_its_source() {
    let fixture = unsealed_node().await;
    let db = &fixture.db;
    let catalog = [TRADES.replace("SOURCE trades", "SOURCE orders")];
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    register_triage(db, "trades").await;
    let totals = sink("totals", "activity");
    let trades = TRADES.replace("'topic' = 'old'", "'topic' = 'new', 'start' = 'latest'");
    let creation = [trades, CREATE_ACTIVITY.into(), totals];
    let plan = fixture.validate(&creation).await.unwrap();
    assert_eq!(
        names_with(&plan, ClusterTopologyObjectTransition::AddFutureOnly),
        [
            "activity",
            "activity_alerts",
            "activity_dead_letter",
            "totals",
            "trades"
        ]
    );
    db.shutdown().await.unwrap();
}

/// What the nodes compare before they exchange rows, and what a checkpoint is bound to.
#[tokio::test]
async fn an_offered_function_changes_neither_the_pipeline_nor_the_shuffle_identity() {
    let fixture = unsealed_node().await;
    let catalog = [
        TRADES.to_owned(),
        "CREATE STREAM volumes AS SELECT account, SUM(amount) AS volume FROM trades \
         GROUP BY account EMIT CHANGES"
            .into(),
    ];
    let db = &fixture.db;
    db.execute_cluster_bootstrap_batch(&catalog).await.unwrap();
    let change = [sink("volumes_out", "volumes")];
    let before = fixture.validate(&change).await.unwrap();
    register_triage(db, "trades").await;
    assert_eq!(fixture.validate(&change).await.unwrap(), before);
    let unbound = PipelineIdentity::empty();
    assert_eq!(db.shuffle_identity(&unbound).unwrap(), unbound);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_node_keeps_offering_a_function_while_the_topology_changes() {
    let fixture = Box::pin(cluster_that_offers_function()).await;
    let db = &fixture.db;
    db.topology_cut_hold.store(true, Ordering::Release);
    let error = db.unregister_process_function("activity").await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("while the topology changes"), "{error}");
    assert_eq!(db.process_functions().len(), 1);

    db.topology_cut_hold.store(false, Ordering::Release);
    db.unregister_process_function("activity").await.unwrap();
    let creation = fixture.validate(&[CREATE_ACTIVITY.into()]).await;
    let error = creation.unwrap_err().to_string();
    assert!(error.contains("no process function"), "{error}");
    db.shutdown().await.unwrap();
}
