//! Functions that a topology change on one node adds and drops while checkpoints exist.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use laminar_connectors::connector::DeliveryGuarantee;

use super::named_output_tests::{letters, register_triage, stream_names, subscribe, Letter};
use super::replay_tests::{database_without_source, next_total, register_sum, Probe, EVENTS};
use super::stream_input_tests::register_running_total;
use super::tests::received_rows;
use crate::{LaminarDB, TopologyDeclaration};

const CREATE_ADDED: &str = "CREATE STREAM added AS SELECT * FROM laminar_process('events')";

fn rows(amounts: &[i64]) -> Arc<Probe> {
    let rows = amounts.iter().zip(1..);
    let rows = rows.map(|(&amount, at)| ("a", amount, at * 100_000));
    Probe::with_rows(&rows.collect::<Vec<_>>())
}

/// A process that registers `functions` over the source, and has not stated its definitions.
async fn registered(path: &Path, probe: &Arc<Probe>, functions: &[&str]) -> Arc<LaminarDB> {
    let db = database_without_source(path, probe, DeliveryGuarantee::AtLeastOnce).await;
    for function in functions {
        register_sum(&db, probe, function).await.unwrap();
    }
    db
}

/// A process that registers `functions` over the source, then states its one definition.
async fn opened(path: &Path, probe: &Arc<Probe>, functions: &[&str]) -> Arc<LaminarDB> {
    let db = registered(path, probe, functions).await;
    db.execute(EVENTS).await.unwrap();
    db
}

async fn refusal(db: &LaminarDB, sql: &str) -> String {
    db.execute(sql).await.unwrap_err().to_string()
}

async fn checkpoint_and_shut_down(db: Arc<LaminarDB>) {
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
}

/// Start `db`, let it read up to row `available`, and return the next total of each of `functions`.
async fn started_totals<const N: usize>(
    db: &Arc<LaminarDB>,
    probe: &Probe,
    available: u64,
    functions: [&str; N],
) -> [i64; N] {
    let mut portals = Vec::new();
    for function in functions {
        portals.push(subscribe(db, function).await);
    }
    db.start().await.unwrap();
    probe.available.store(available, Ordering::Release);
    let mut totals = [0; N];
    for (total, portal) in totals.iter_mut().zip(&mut portals) {
        *total = next_total(portal).await;
    }
    totals
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_pipeline_adds_and_drops_a_function_and_the_other_keeps_its_state() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1, 5]);
    let opened = async |functions| opened(directory.path(), &probe, functions).await;

    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    checkpoint_and_shut_down(db).await;

    let db = opened(&["kept", "added"]).await;
    db.migrate_topology(CREATE_ADDED).await.unwrap();
    let totals = started_totals(&db, &probe, 2, ["kept", "added"]).await;
    assert_eq!(totals, [110, 50]);
    checkpoint_and_shut_down(db).await;

    let db = opened(&["kept", "added"]).await;
    db.migrate_topology("DROP STREAM added").await.unwrap();
    assert_eq!(started_totals(&db, &probe, 3, ["kept"]).await, [111]);
    checkpoint_and_shut_down(db).await;

    // Registered and not in the catalog: it does not run, and a statement creates it again
    // without its old total.
    let db = database_without_source(directory.path(), &probe, DeliveryGuarantee::AtLeastOnce);
    let db = db.await;
    db.execute(EVENTS).await.unwrap();
    assert!(stream_names(&db).is_empty());
    for function in ["added", "kept"] {
        register_sum(&db, &probe, function).await.unwrap();
    }
    assert_eq!(stream_names(&db), ["kept"]);
    db.start().await.unwrap();
    assert_eq!(stream_names(&db), ["kept"]);
    db.shutdown().await.unwrap();
    let db = opened(&["kept", "added"]).await;
    db.migrate_topology(CREATE_ADDED).await.unwrap();
    let totals = started_totals(&db, &probe, 4, ["kept", "added"]).await;
    assert_eq!(totals, [116, 5]);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_pipeline_adds_and_drops_a_function_and_the_other_keeps_its_state() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1, 5, 3]);
    let db = opened(directory.path(), &probe, &["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);

    register_sum(&db, &probe, "added").await.unwrap();
    assert_eq!(stream_names(&db), ["kept"]);
    db.execute(CREATE_ADDED).await.unwrap();
    let (mut kept, mut added) = (subscribe(&db, "kept").await, subscribe(&db, "added").await);
    probe.available.store(2, Ordering::Release);
    assert_eq!(next_total(&mut kept).await, 110);
    assert_eq!(next_total(&mut added).await, 50);

    let running = db.unregister_process_function("added").await.unwrap_err();
    assert!(running.to_string().contains("runs"), "{running}");
    db.execute("DROP STREAM added").await.unwrap();
    let mut kept = subscribe(&db, "kept").await;
    probe.available.store(3, Ordering::Release);
    assert_eq!(next_total(&mut kept).await, 111);
    assert_eq!(db.process_functions().len(), 2);

    db.execute(CREATE_ADDED).await.unwrap();
    let (mut kept, mut added) = (subscribe(&db, "kept").await, subscribe(&db, "added").await);
    probe.available.store(4, Ordering::Release);
    assert_eq!(next_total(&mut kept).await, 116);
    assert_eq!(next_total(&mut added).await, 5);
    db.execute("DROP STREAM added").await.unwrap();
    db.unregister_process_function("added").await.unwrap();
    checkpoint_and_shut_down(db).await;

    let db = opened(directory.path(), &probe, &["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 5, ["kept"]).await, [119]);
    db.shutdown().await.unwrap();
}

/// The application restarts without a function that the catalog holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_is_not_registered_stops_the_start_until_it_is_dropped() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1]);
    let opened = async |functions| opened(directory.path(), &probe, functions).await;
    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);
    register_sum(&db, &probe, "added").await.unwrap();
    db.execute(CREATE_ADDED).await.unwrap();
    checkpoint_and_shut_down(db).await;

    let refused = opened(&["kept"]).await;
    let error = refused.start().await.unwrap_err().to_string();
    assert!(error.contains("'added'"), "{error}");
    drop(refused);

    let db = opened(&["kept"]).await;
    db.migrate_topology("DROP STREAM added").await.unwrap();
    assert_eq!(db.process_functions().len(), 1);
    assert_eq!(started_totals(&db, &probe, 2, ["kept"]).await, [110]);
    db.shutdown().await.unwrap();
}

/// The migration installs the catalog, with the function that it lacks, and then fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_is_registered_after_a_migration_that_lacked_it() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1]);
    let db = opened(directory.path(), &probe, &["added"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["added"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);
    register_sum(&db, &probe, "dropped").await.unwrap();
    let change = "CREATE STREAM dropped AS SELECT * FROM laminar_process('events')";
    db.execute(change).await.unwrap();
    checkpoint_and_shut_down(db).await;

    let db = registered(directory.path(), &probe, &[]).await;
    let change = "DROP STREAM dropped";
    let error = db.migrate_topology(change).await.unwrap_err().to_string();
    assert!(
        error.contains("'added', which is not registered"),
        "{error}"
    );
    let other = register_running_total(&db, "added", "dropped", 1_000_000).await;
    let other = other.unwrap_err().to_string();
    assert!(other.contains("another input, contract"), "{other}");
    register_sum(&db, &probe, "added").await.unwrap();
    db.migrate_topology(change).await.unwrap();
    // The installed catalog does not hold this one.
    register_sum(&db, &probe, "offered").await.unwrap();
    assert_eq!(stream_names(&db), ["added"]);
    assert_eq!(started_totals(&db, &probe, 2, ["added"]).await, [110]);
    let functions = db.process_functions();
    let running = functions.iter().filter(|function| function.is_running);
    let running = running.map(|function| function.output_name.as_str());
    assert_eq!(running.collect::<Vec<_>>(), ["added"]);
    assert_eq!(functions.len(), 2);
    db.shutdown().await.unwrap();
}

/// The parent's catalog does not name functions, and the start of one that is added to it is
/// refused until a migration adds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_registered_over_an_older_checkpoint_needs_a_migration() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50]);
    let opened = async |functions| opened(directory.path(), &probe, functions).await;
    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    checkpoint_and_shut_down(db).await;

    let refused = opened(&["kept", "added"]).await;
    let error = refused.start().await.unwrap_err().to_string();
    assert!(error.contains("identity"), "{error}");
    let _ = refused.shutdown().await;
    drop(refused);

    let db = opened(&["kept", "added"]).await;
    let other = "CREATE STREAM copy AS SELECT * FROM kept";
    let error = db.migrate_topology(other).await.unwrap_err().to_string();
    assert!(error.contains(CREATE_ADDED), "{error}");
    db.migrate_topology(&format!("{other}; {CREATE_ADDED}"))
        .await
        .unwrap();
    let totals = started_totals(&db, &probe, 2, ["kept", "added"]).await;
    assert_eq!(totals, [110, 50]);
    assert_eq!(stream_names(&db), ["added", "copy", "kept"]);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_migration_leaves_out_the_function_that_it_added() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1]);
    let opened = async |functions| opened(directory.path(), &probe, functions).await;
    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    checkpoint_and_shut_down(db).await;

    let db = opened(&["kept", "added"]).await;
    db.migrate_topology(CREATE_ADDED).await.unwrap();
    db.abandon_topology_migration().await.unwrap();
    assert_eq!(stream_names(&db), ["kept"]);
    assert_eq!(started_totals(&db, &probe, 2, ["kept"]).await, [110]);
    checkpoint_and_shut_down(db).await;

    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 3, ["kept"]).await, [111]);
    db.shutdown().await.unwrap();
}

/// The version that names the functions is recorded before the one that adds another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_between_the_two_versions_of_a_migration_leaves_the_parent() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50]);
    let opened = async |functions| opened(directory.path(), &probe, functions).await;
    let db = opened(&["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    checkpoint_and_shut_down(db).await;

    let db = opened(&["kept", "added"]).await;
    let receipt = db.migrate_topology(CREATE_ADDED).await.unwrap();
    assert_eq!(receipt.catalog_version, 3);
    db.shutdown().await.unwrap();
    drop(db);
    let versions = directory.path().join("catalog/local-topology-v1");
    std::fs::remove_file(versions.join(format!("v{:020}.json", 3))).unwrap();

    let db = opened(&["kept", "added"]).await;
    assert_eq!(stream_names(&db), ["kept"]);
    assert_eq!(started_totals(&db, &probe, 2, ["kept"]).await, [110]);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_creates_and_drops_all_outputs_of_a_function() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, -1, -2]);
    let db = opened(directory.path(), &probe, &["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);
    register_triage(&db, "triage", "events").await.unwrap();

    let create = "CREATE STREAM triage AS SELECT * FROM laminar_process('events')";
    let create_alone = "CREATE STREAM triage_alerts AS SELECT * FROM laminar_process('triage')";
    let refused = refusal(&db, create_alone).await;
    assert!(refused.contains("triage"), "{refused}");
    db.execute(&format!(
        "{create}; CREATE STREAM refused AS SELECT * FROM triage_dead_letter"
    ))
    .await
    .unwrap();
    let outputs = ["triage", "triage_alerts", "triage_dead_letter"];
    assert_eq!(
        stream_names(&db),
        [&["kept", "refused"][..], &outputs].concat()
    );
    let mut dead_letters = subscribe(&db, "refused").await;
    probe.available.store(2, Ordering::Release);
    assert_eq!(
        letters(&received_rows(&mut dead_letters, 1).await),
        [Letter::refused_row("a", -1, 200_000)]
    );

    for (change, reason) in [
        ("DROP STREAM triage_alerts", "drop 'triage' instead"),
        ("DROP STREAM triage", "use CASCADE"),
        ("DROP SOURCE events", "use CASCADE"),
    ] {
        let refused = refusal(&db, change).await;
        assert!(refused.contains(reason), "{change}: {refused}");
    }
    db.execute("DROP STREAM triage CASCADE").await.unwrap();
    assert_eq!(stream_names(&db), ["kept"]);
    let mut kept = subscribe(&db, "kept").await;
    probe.available.store(3, Ordering::Release);
    assert_eq!(next_total(&mut kept).await, 57);
    db.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_creates_only_the_function_that_is_registered() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60]);
    let db = opened(directory.path(), &probe, &["kept"]).await;
    let early = refusal(&db, CREATE_ADDED).await;
    assert!(early.contains("'added'"), "{early}");
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);

    let unknown = refusal(&db, CREATE_ADDED).await;
    assert!(unknown.contains("register"), "{unknown}");
    register_sum(&db, &probe, "added").await.unwrap();
    for (change, reason) in [
        (CREATE_ADDED.replace("'events'", "'kept'"), "events"),
        (format!("{CREATE_ADDED} WHERE amount > 0"), "clause"),
        (
            CREATE_ADDED.replace("STREAM", "MATERIALIZED VIEW"),
            "laminar_process",
        ),
        (
            format!(
                "DROP STREAM kept; {}",
                CREATE_ADDED.replace("added", "kept")
            ),
            "cannot be replaced in one migration",
        ),
    ] {
        let refused = refusal(&db, &change).await;
        assert!(refused.contains(reason), "{change}: {refused}");
    }
    assert_eq!(stream_names(&db), ["kept"]);

    let again = CREATE_ADDED.replace("STREAM added", "STREAM IF NOT EXISTS added");
    db.execute(&again).await.unwrap();
    db.execute(&again).await.unwrap();
    assert_eq!(stream_names(&db), ["added", "kept"]);
    let unknown = db.unregister_process_function("other").await.unwrap_err();
    assert!(unknown.to_string().contains("other"), "{unknown}");
    db.shutdown().await.unwrap();
}

/// A server declares its configuration at each start and reload: the functions with the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_topology_says_which_functions_run() {
    const CREATE_KEPT: &str = "CREATE STREAM kept AS SELECT * FROM laminar_process('events')";
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50, 1]);
    let declare = async |db: &Arc<LaminarDB>, definitions: &[&str]| {
        let definitions = definitions.join(";");
        db.declare_topology_with_process_functions(&definitions)
            .await
    };
    let db = opened(directory.path(), &probe, &["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    checkpoint_and_shut_down(db).await;

    // The function that reads the added stream stands before it.
    let reads_added = "CREATE STREAM second AS SELECT * FROM laminar_process('added')";
    let parent = [EVENTS, CREATE_KEPT];
    let db = registered(directory.path(), &probe, &["kept", "added"]).await;
    register_running_total(&db, "second", "added", 1_000_000)
        .await
        .unwrap();
    assert!(matches!(
        declare(&db, &parent).await.unwrap(),
        TopologyDeclaration::Unchanged
    ));
    let target = [reads_added, CREATE_ADDED, CREATE_KEPT, EVENTS];
    assert!(matches!(
        declare(&db, &target).await.unwrap(),
        TopologyDeclaration::Migrated(_)
    ));
    let totals = started_totals(&db, &probe, 2, ["kept", "added", "second"]).await;
    assert_eq!(totals, [110, 50, 50]);
    assert!(db.checkpoint().await.unwrap().success);

    // Without them the functions stay, and a change made since the declaration stands.
    db.execute("DROP STREAM second").await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    for unchanged in [
        db.declare_topology(EVENTS).await,
        declare(&db, &target).await,
    ] {
        assert!(matches!(unchanged.unwrap(), TopologyDeclaration::Unchanged));
    }
    assert_eq!(stream_names(&db), ["added", "kept"]);
    let undone = [EVENTS, CREATE_KEPT];
    declare(&db, &undone).await.unwrap();
    assert_eq!(stream_names(&db), ["kept"]);
    let mut kept = subscribe(&db, "kept").await;
    probe.available.store(3, Ordering::Release);
    assert_eq!(next_total(&mut kept).await, 111);
    checkpoint_and_shut_down(db).await;

    let db = registered(directory.path(), &probe, &["kept"]).await;
    assert!(matches!(
        declare(&db, &undone).await.unwrap(),
        TopologyDeclaration::Unchanged
    ));
    db.execute(EVENTS).await.unwrap();
    db.start().await.unwrap();
    db.shutdown().await.unwrap();
}

/// The declaration leaves out the running function that the new ones build on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_function_can_read_one_that_the_declaration_leaves_out() {
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60, 50]);
    let db = opened(directory.path(), &probe, &["kept"]).await;
    assert_eq!(started_totals(&db, &probe, 1, ["kept"]).await, [60]);
    assert!(db.checkpoint().await.unwrap().success);
    for (output, input) in [("first", "second"), ("second", "kept")] {
        register_running_total(&db, output, input, 1_000_000)
            .await
            .unwrap();
    }
    let definitions = format!(
        "{EVENTS};
         CREATE STREAM first AS SELECT * FROM laminar_process('second');
         CREATE STREAM second AS SELECT * FROM laminar_process('kept')"
    );
    assert!(matches!(
        db.declare_topology(&definitions).await.unwrap(),
        TopologyDeclaration::Migrated(_)
    ));
    assert_eq!(stream_names(&db), ["first", "kept", "second"]);
    db.shutdown().await.unwrap();
}

/// The stream `offer` has the name of a registered function that does not run, and `offer_alerts` the
/// name of its other output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_function_reads_a_stream_named_like_an_output_that_is_only_offered() {
    let projection =
        |name| format!("CREATE STREAM {name} AS SELECT account, amount, ts FROM events");
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60]);
    let db = registered(directory.path(), &probe, &[]).await;
    db.execute(EVENTS).await.unwrap();
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    register_triage(&db, "offer", "events").await.unwrap();
    db.execute(&projection("offer")).await.unwrap();
    register_running_total(&db, "total", "offer_alerts", 1_000_000)
        .await
        .unwrap();
    let definitions = format!(
        "{EVENTS}; {}; {};
         CREATE STREAM total AS SELECT * FROM laminar_process('offer_alerts')",
        projection("offer"),
        projection("offer_alerts"),
    );
    db.declare_topology(&definitions).await.unwrap();
    assert_eq!(stream_names(&db), ["offer", "offer_alerts", "total"]);
    db.shutdown().await.unwrap();
}

/// `circle` would publish a stream with the name of the one that the function it reads is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_function_cannot_publish_a_stream_that_exists() {
    const TAKEN: &str = "CREATE STREAM circle_alerts AS SELECT account, amount, ts FROM events";
    let directory = tempfile::tempdir().unwrap();
    let probe = rows(&[60]);
    let db = registered(directory.path(), &probe, &[]).await;
    for definition in [EVENTS, TAKEN] {
        db.execute(definition).await.unwrap();
    }
    db.start().await.unwrap();
    assert!(db.checkpoint().await.unwrap().success);
    register_running_total(&db, "total", "circle_alerts", 1_000_000)
        .await
        .unwrap();
    register_triage(&db, "circle", "total").await.unwrap();
    let definitions = format!(
        "{EVENTS}; {TAKEN};
         CREATE STREAM total AS SELECT * FROM laminar_process('circle_alerts');
         CREATE STREAM circle AS SELECT * FROM laminar_process('total')"
    );
    let error = db.declare_topology(&definitions).await.unwrap_err();
    assert!(error.to_string().contains("circle_alerts"), "{error}");
    db.shutdown().await.unwrap();
}
