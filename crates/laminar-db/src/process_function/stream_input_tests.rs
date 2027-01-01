//! Functions that read streams, and SQL that orders by the event time of their outputs.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::Schema;
use laminar_connectors::connector::{DeliveryGuarantee, SourceConsistency};

use super::each_activation::{Activation, EachActivation, Proposal};
use super::named_output_tests::{letters, register_triage, subscribe, triage_descriptor, Letter};
use super::replay_tests::{binding, database_without_source, next_total, Probe, EVENTS};
use super::tests::{descriptor, input_batch, received_rows, wait_for_fault, AccountActivity};
use super::{ProcessFunctionDescriptor, TimerOperation};
use crate::handle::PipelineNodeType;
use crate::{DbError, LaminarDB};

/// An account, an amount and a time in milliseconds.
type Row = (String, i64, i64);

/// Publishes the running total of an account, and its final one at `closes_at_ms`.
struct RunningTotal {
    closes_at_ms: i64,
}

impl EachActivation for RunningTotal {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let at_us = activation.event_time_us;
        let total = activation.state.unwrap_or(0) + activation.amount.unwrap_or(0);
        let closes_at_us = self.closes_at_ms * 1_000;
        let close = TimerOperation::Set {
            at_us: closes_at_us,
        };
        Ok(Proposal {
            output: vec![input_batch(&[(&activation.key, total, at_us)])],
            state: Some(Some(total)),
            timers: Vec::from_iter((at_us < closes_at_us).then_some(("close", close))),
            ..Proposal::default()
        })
    }
}

pub(crate) async fn register_running_total(
    db: &LaminarDB,
    output: &str,
    input: &str,
    closes_at_ms: i64,
) -> Result<(), DbError> {
    let handler = Arc::new(RunningTotal { closes_at_ms });
    let mut binding = ProcessFunctionDescriptor {
        timer_names: vec!["close".into()],
        ..binding()
    };
    if db.catalog.get_source(input).is_none() {
        // SQL types a sum as nullable.
        let mut fields = binding.input_schema.fields().to_vec();
        fields[1] = Arc::new(fields[1].as_ref().clone().with_nullable(true));
        binding.input_schema = Arc::new(Schema::new(fields));
    }
    db.register_native_process_function(output, input, binding, handler)
        .await
}

enum Definition {
    Query(String),
    /// A [`RunningTotal`] that closes then, in milliseconds.
    RunningTotal(i64),
}

/// A stream with the columns `account`, `amount` and `ts`, whose inputs have the same.
struct Step {
    name: &'static str,
    inputs: &'static [&'static str],
    definition: Definition,
    rows: usize,
}

fn query(
    name: &'static str,
    inputs: &'static [&'static str],
    query: impl Into<String>,
    rows: usize,
) -> Step {
    Step {
        name,
        inputs,
        definition: Definition::Query(query.into()),
        rows,
    }
}

const fn running_total(
    name: &'static str,
    input: &'static [&'static str; 1],
    closes_at_ms: i64,
    rows: usize,
) -> Step {
    Step {
        name,
        inputs: input,
        definition: Definition::RunningTotal(closes_at_ms),
        rows,
    }
}

fn source_ddl(name: &str) -> String {
    format!(
        "CREATE SOURCE {name} (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)"
    )
}

fn sorted_rows(batches: &[RecordBatch]) -> Vec<Row> {
    let mut rows = Vec::new();
    for batch in batches {
        let accounts = batch["account"].as_string::<i32>();
        let amounts = batch["amount"].as_primitive::<Int64Type>();
        let times = batch["ts"].as_primitive::<TimestampMicrosecondType>();
        rows.extend((0..batch.num_rows()).map(|row| {
            let account = accounts.value(row).to_owned();
            (account, amounts.value(row), times.value(row) / 1_000)
        }));
    }
    rows.sort_by(|left, right| (left.2, left).cmp(&(right.2, right)));
    rows
}

fn batches_of(rows: &[Row], rows_per_batch: usize) -> Vec<RecordBatch> {
    let batches = rows.chunks(rows_per_batch).map(|rows| {
        let rows = rows.iter();
        let rows = rows.map(|(account, amount, at_ms)| (&**account, *amount, at_ms * 1_000));
        input_batch(&Vec::from_iter(rows))
    });
    batches.collect()
}

/// The rows that each of `steps` publishes, when one pipeline runs all of them.
async fn run(
    db: Arc<LaminarDB>,
    sources: &BTreeMap<&str, Vec<Row>>,
    steps: &[Step],
    rows_per_batch: usize,
) -> Vec<Vec<Row>> {
    for source in sources.keys() {
        db.execute(&source_ddl(source)).await.unwrap();
    }
    for step in steps {
        let name = step.name;
        match &step.definition {
            Definition::Query(query) => {
                let statement = format!("CREATE STREAM {name} AS {query}");
                db.execute(&statement).await.unwrap();
            }
            Definition::RunningTotal(closes_at_ms) => {
                register_running_total(&db, name, step.inputs[0], *closes_at_ms)
                    .await
                    .unwrap();
            }
        }
    }
    db.start().await.unwrap();
    let mut portals = Vec::new();
    for step in steps {
        portals.push(subscribe(&db, step.name).await);
    }

    let mut feeds = sources
        .iter()
        .map(|(source, rows)| {
            let source = db.source_untyped(source).unwrap();
            (source, batches_of(rows, rows_per_batch).into_iter())
        })
        .collect::<Vec<_>>();
    while !feeds.is_empty() {
        feeds.retain_mut(|(source, batches)| {
            let batch = batches.next();
            batch
                .map(|batch| source.push_arrow(batch).unwrap())
                .is_some()
        });
    }

    let mut published = Vec::new();
    for (step, portal) in steps.iter().zip(&mut portals) {
        published.push(sorted_rows(&received_rows(portal, step.rows).await));
    }
    assert_eq!(db.last_fault(), None);
    db.shutdown().await.unwrap();
    published
}

/// Require that one pipeline publishes the rows that a pipeline per step publishes, each of them
/// over the rows of the ones before it in event-time order.
async fn assert_equals_a_pipeline_per_step(steps: &[Step]) {
    let rows = |rows: &[(&str, i64, i64)]| {
        let rows = rows.iter();
        rows.map(|(account, amount, at_ms)| ((*account).to_owned(), *amount, *at_ms))
            .collect::<Vec<_>>()
    };
    let events = [
        ("a", 5, 100),
        ("b", 7, 200),
        ("a", -1, 300),
        ("a", 3, 900),
        ("b", 2, 1_100),
        ("a", 4, 2_500),
        ("c", 1, 2_600),
        ("a", 6, 9_000),
        ("end", 1, 60_000),
        ("last", 1, 120_000),
    ];
    let others = [
        ("a", 10, 150),
        ("b", 20, 1_000),
        ("c", 30, 2_700),
        ("end", 1, 60_000),
        ("last", 1, 120_000),
    ];
    let mut known = BTreeMap::from([("events", rows(&events)), ("others", rows(&others))]);
    let sources = known.clone();
    let mut expected = Vec::new();
    for step in steps {
        let mut inputs = known.clone();
        inputs.retain(|name, _| step.inputs.contains(name));
        let published = run(
            LaminarDB::open().unwrap(),
            &inputs,
            std::slice::from_ref(step),
            1,
        )
        .await
        .remove(0);
        assert_eq!(published.len(), step.rows, "{}: {published:?}", step.name);
        known.insert(step.name, published.clone());
        expected.push(published);
    }
    for rows_per_batch in [1, 4, 100] {
        let published = run(LaminarDB::open().unwrap(), &sources, steps, rows_per_batch).await;
        for (step, (published, expected)) in steps.iter().zip(published.iter().zip(&expected)) {
            let name = step.name;
            assert_eq!(published, expected, "{name}, {rows_per_batch} rows a batch");
        }
    }
}

fn per_second(input: &str) -> String {
    format!(
        "SELECT account, SUM(amount) AS amount, tumble_end(ts, INTERVAL '1' SECOND) AS ts \
         FROM {input} GROUP BY account, tumble(ts, INTERVAL '1' SECOND), \
         tumble_end(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE"
    )
}

/// Each row of `left` with the rows of its account in `right` up to a second later.
fn joined(left: &str, right: &str) -> String {
    format!(
        "SELECT l.account AS account, l.amount + r.amount AS amount, l.ts AS ts \
         FROM {left} l JOIN {right} r ON l.account = r.account \
         AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '1' SECOND"
    )
}

#[tokio::test]
async fn a_function_between_a_filter_a_window_and_another_function() {
    let positive = "SELECT account, amount, ts FROM events WHERE amount > 0";
    assert_equals_a_pipeline_per_step(&[
        query("positive", &["events"], positive, 9),
        running_total("totals", &["positive"], 20_000, 12),
        query("per_second", &["totals"], per_second("totals"), 10),
        running_total("totals_of_totals", &["totals"], 40_000, 15),
    ])
    .await;
}

#[tokio::test]
async fn a_function_over_a_closed_window() {
    assert_equals_a_pipeline_per_step(&[
        query("per_second", &["events"], per_second("events"), 7),
        running_total("totals", &["per_second"], 20_000, 10),
    ])
    .await;
}

#[tokio::test]
async fn a_function_over_an_interval_join() {
    let joined = joined("events", "others");
    assert_equals_a_pipeline_per_step(&[
        query("joined", &["events", "others"], joined, 5),
        running_total("totals", &["joined"], 20_000, 8),
    ])
    .await;
}

/// Each account comes from one branch, because the order of rows across branches is open.
#[tokio::test]
async fn a_function_over_a_union() {
    let united = "SELECT account, amount, ts FROM events WHERE account <> 'b' \
         UNION ALL SELECT account, amount, ts FROM others WHERE account = 'b'";
    assert_equals_a_pipeline_per_step(&[
        query("united", &["events", "others"], united, 9),
        running_total("totals", &["united"], 20_000, 12),
    ])
    .await;
}

#[tokio::test]
async fn an_interval_join_of_a_function_with_a_source() {
    let joined = joined("totals", "others");
    assert_equals_a_pipeline_per_step(&[
        running_total("totals", &["events"], 20_000, 13),
        query("joined", &["totals", "others"], joined, 5),
    ])
    .await;
}

#[tokio::test]
async fn an_interval_join_and_a_union_of_two_functions() {
    let joined = joined("totals", "other_totals");
    let united = "SELECT account, amount, ts FROM totals \
         UNION ALL SELECT account, amount, ts FROM other_totals";
    assert_equals_a_pipeline_per_step(&[
        running_total("totals", &["events"], 20_000, 13),
        running_total("other_totals", &["others"], 20_000, 8),
        query("joined", &["totals", "other_totals"], joined, 8),
        query("united", &["totals", "other_totals"], united, 21),
        query("per_second", &["united"], per_second("united"), 10),
    ])
    .await;
}

#[tokio::test]
async fn registered_functions_are_published_with_the_streams_they_read() {
    let registered = async || {
        let db = LaminarDB::open().unwrap();
        // The last of the chain first.
        for (output, input) in [
            ("third", "second"),
            ("second", "first"),
            ("first", "positive"),
        ] {
            register_running_total(&db, output, input, 1_000)
                .await
                .unwrap();
        }
        db
    };
    let db = registered().await;
    let error = db.start().await.unwrap_err().to_string();
    let waiting = "'first' reads 'positive', 'second' reads 'first', 'third' reads 'second'";
    assert!(error.contains(waiting), "{error}");

    let db = registered().await;
    db.execute(&source_ddl("events")).await.unwrap();
    assert!(db.streams().is_empty());
    db.execute("CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0")
        .await
        .unwrap();
    assert_eq!(db.streams().len(), 4);
    db.start().await.unwrap();
    let mut third = subscribe(&db, "third").await;
    let source = db.source_untyped("events").unwrap();
    source
        .push_arrow(input_batch(&[
            ("a", 2, 100_000),
            ("a", -9, 200_000),
            ("a", 3, 300_000),
        ]))
        .unwrap();
    // The totals 2 and 5, their totals 2 and 7, and the totals of those.
    let published = sorted_rows(&received_rows(&mut third, 2).await);
    assert_eq!(published, [("a".into(), 2, 100), ("a".into(), 9, 300)]);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_stream_that_a_registered_function_cannot_read_is_not_created() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_running_total(&db, "second", "first", 1_000)
        .await
        .unwrap();
    register_running_total(&db, "first", "positive", 1_000)
        .await
        .unwrap();
    let without_time = "CREATE STREAM positive AS SELECT account, amount FROM events";
    let error = db.execute(without_time).await.unwrap_err().to_string();
    assert!(error.contains("'first' cannot read 'positive'"), "{error}");
    assert!(db.streams().is_empty());
    assert_eq!(db.process_functions().len(), 2);
    db.execute("CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0")
        .await
        .unwrap();
    assert_eq!(db.streams().len(), 3);
}

/// The function that reads the stream is published before the one that cannot read its output.
#[tokio::test]
async fn a_stream_is_not_created_when_a_later_function_of_the_chain_fails() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_running_total(&db, "second", "first", 1_000)
        .await
        .unwrap();
    let handler = Arc::new(AccountActivity);
    db.register_native_process_function("first", "copied", descriptor(), handler)
        .await
        .unwrap();
    let copied = db.execute("CREATE STREAM copied AS SELECT * FROM events");
    let error = copied.await.unwrap_err().to_string();
    assert!(error.contains("'second' cannot read 'first'"), "{error}");
    assert!(db.streams().is_empty());
    assert_eq!(db.process_functions().len(), 2);
}

/// The registration of a function publishes the ones that wait for it, or nothing.
#[tokio::test]
async fn a_function_that_another_one_cannot_read_is_not_registered() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_running_total(&db, "second", "first", 1_000)
        .await
        .unwrap();
    let error = db
        .register_native_process_function(
            "first",
            "events",
            descriptor(),
            Arc::new(AccountActivity),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("'second' cannot read 'first'"), "{error}");
    assert!(db.streams().is_empty());
    assert_eq!(db.process_functions().len(), 1);
    register_running_total(&db, "first", "events", 1_000)
        .await
        .unwrap();
    assert_eq!(db.streams().len(), 2);
}

#[tokio::test]
async fn a_function_reads_only_append_only_streams_that_carry_its_event_time() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_triage(&db, "triage", "events").await.unwrap();
    let view = "CREATE MATERIALIZED VIEW input AS SELECT account, amount, ts FROM events \
         WITH (retention = '10 rows')";
    for (reason, input) in [
        (
            "carries event time on 'ts'",
            "CREATE STREAM input AS SELECT account, amount FROM events",
        ),
        (
            "carries event time on 'ts'",
            "CREATE STREAM input AS SELECT account, SUM(amount) AS amount, MAX(ts) AS ts \
             FROM events GROUP BY account",
        ),
        (
            "carries event time on 'ts'",
            "CREATE STREAM input AS SELECT account, amount, ts + INTERVAL '1' SECOND AS ts \
             FROM events",
        ),
        (
            "do not fit",
            "CREATE STREAM input AS SELECT amount, account, ts FROM events",
        ),
        (
            "do not fit",
            "CREATE STREAM input AS SELECT account, CAST(amount AS INT) AS amount, ts FROM events",
        ),
        (
            "account Utf8, amount Int64",
            "CREATE STREAM input AS SELECT NULLIF(account, 'x') AS account, amount, ts FROM events",
        ),
        ("neither a source nor a stream", view),
    ] {
        db.execute(input).await.unwrap();
        let error = register_running_total(&db, "totals", "input", 1_000).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains(reason), "{input}: {error}");
        assert_eq!(db.process_functions().len(), 1);
        let kind = if input.contains("VIEW") {
            "MATERIALIZED VIEW"
        } else {
            "STREAM"
        };
        db.execute(&format!("DROP {kind} input")).await.unwrap();
    }
    // The function waits for its input, and a view takes the name.
    register_running_total(&db, "totals", "input", 1_000)
        .await
        .unwrap();
    db.execute(view).await.unwrap();
    let error = db.start().await.unwrap_err().to_string();
    assert!(error.contains("neither a source nor a stream"), "{error}");
    let error = register_running_total(&db, "late_totals", "triage_dead_letter", 1_000).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("carries event time on 'ts'"), "{error}");
}

#[tokio::test]
async fn a_window_over_dead_letters_is_refused() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_triage(&db, "triage", "events").await.unwrap();
    let per_second = |input: &str| {
        format!(
            "CREATE STREAM per_second AS SELECT account, COUNT(*) AS n FROM {input} \
             GROUP BY account, tumble(ts, INTERVAL '1' SECOND) EMIT ON WINDOW CLOSE"
        )
    };
    let refused = db.execute(&per_second("triage_dead_letter")).await;
    let error = refused.unwrap_err().to_string();
    assert!(
        error.contains("dead letters are not in event-time order"),
        "{error}"
    );
    db.execute(&per_second("triage_alerts")).await.unwrap();
}

#[tokio::test]
async fn a_table_below_a_function_is_not_a_source() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::with_batches(
        SourceConsistency::Replayable,
        Vec::new(),
    ));
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let db = database_without_source(directory.path(), &probe, delivery).await;
    for statement in [
        EVENTS,
        "CREATE TABLE allowlist (account VARCHAR PRIMARY KEY)",
        "CREATE STREAM allowed AS SELECT account, amount, ts FROM events \
         WHERE account IN (SELECT account FROM allowlist)",
    ] {
        db.execute(statement).await.unwrap();
    }
    register_running_total(&db, "totals", "allowed", 1_000)
        .await
        .unwrap();
}

#[tokio::test]
async fn delivery_across_failures_requires_every_source_below_to_replay() {
    let directory = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::with_batches(
        SourceConsistency::Replayable,
        Vec::new(),
    ));
    let delivery = DeliveryGuarantee::AtLeastOnce;
    let db = database_without_source(directory.path(), &probe, delivery).await;
    for statement in [
        EVENTS,
        &source_ddl("pushed"),
        "CREATE STREAM replayed AS SELECT * FROM events WHERE amount > 0",
        "CREATE STREAM united AS SELECT account, amount, ts FROM replayed \
         UNION ALL SELECT account, amount, ts FROM pushed",
    ] {
        db.execute(statement).await.unwrap();
    }
    register_running_total(&db, "totals", "replayed", 1_000)
        .await
        .unwrap();
    let error = register_running_total(&db, "united_totals", "united", 1_000).await;
    let error = error.unwrap_err().to_string();
    assert!(
        error.contains("rows pushed into 'pushed' cannot be replayed"),
        "{error}"
    );
}

/// The second function reads the first, which reads a stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_migration_beside_a_chain_keeps_the_state_of_every_function() {
    let directory = tempfile::tempdir().unwrap();
    let batches = [("a", 2, 100_000), ("a", 3, 200_000), ("a", 4, 300_000)];
    let batches = batches.map(|row| input_batch(&[row])).to_vec();
    let probe = Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches));
    let parent = async || {
        let delivery = DeliveryGuarantee::AtLeastOnce;
        let db = database_without_source(directory.path(), &probe, delivery).await;
        for (output, input) in [("second", "first"), ("first", "positive")] {
            register_running_total(&db, output, input, 1_000_000)
                .await
                .unwrap();
        }
        for statement in [
            EVENTS,
            "CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0",
        ] {
            db.execute(statement).await.unwrap();
        }
        db
    };
    let db = parent().await;
    db.start().await.unwrap();
    let mut second = subscribe(&db, "second").await;
    probe.available.store(1, Ordering::Release);
    assert_eq!(next_total(&mut second).await, 2);
    assert!(db.checkpoint().await.unwrap().success);

    for change in ["DROP STREAM positive", "DROP STREAM positive CASCADE"] {
        let refused = db.execute(change).await.unwrap_err().to_string();
        assert!(
            refused.contains("cannot be dropped while checkpoints"),
            "{change}: {refused}"
        );
    }
    db.execute("CREATE STREAM copy AS SELECT * FROM second")
        .await
        .unwrap();
    let mut copy = subscribe(&db, "copy").await;
    probe.available.store(2, Ordering::Release);
    // The totals 2 and 5 of the first function.
    assert_eq!(next_total(&mut copy).await, 7);
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    drop((db, second, copy));

    let restarted = parent().await;
    restarted.start().await.unwrap();
    let mut copy = subscribe(&restarted, "copy").await;
    probe.available.store(3, Ordering::Release);
    assert_eq!(next_total(&mut copy).await, 16);
    restarted.shutdown().await.unwrap();
}

struct Failing;

impl EachActivation for Failing {
    fn activate(&self, _: &Activation) -> Result<Proposal, DbError> {
        Err(DbError::Pipeline("handler failed".into()))
    }
}

#[tokio::test]
async fn an_error_of_a_function_over_a_stream_stops_the_pipeline() {
    let db = LaminarDB::open().unwrap();
    // Registered first, so its node is in the graph before the one it reads.
    let handler = Arc::new(Failing);
    db.register_native_process_function("failing", "positive", binding(), handler)
        .await
        .unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    db.execute("CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0")
        .await
        .unwrap();
    db.start().await.unwrap();
    let source = db.source_untyped("events").unwrap();
    source
        .push_arrow(input_batch(&[("a", 1, 100_000)]))
        .unwrap();
    let fault = wait_for_fault(&db).await;
    assert!(fault.contains("handler failed"), "{fault}");
}

/// Two functions read one source, and a third one the output of the first with its refused rows.
#[tokio::test]
async fn several_functions_read_one_source() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    register_running_total(&db, "totals", "events", 1_000_000)
        .await
        .unwrap();
    register_triage(&db, "triage", "events").await.unwrap();
    register_triage(&db, "retriage", "totals").await.unwrap();
    db.start().await.unwrap();
    let mut totals = subscribe(&db, "totals").await;
    let mut refused = subscribe(&db, "triage_dead_letter").await;
    let mut refused_totals = subscribe(&db, "retriage_dead_letter").await;
    let source = db.source_untyped("events").unwrap();
    source
        .push_arrow(input_batch(&[("a", 5, 100_000), ("a", -8, 200_000)]))
        .unwrap();
    assert_eq!(
        sorted_rows(&received_rows(&mut totals, 2).await),
        [("a".into(), 5, 100), ("a".into(), -3, 200)]
    );
    assert_eq!(
        letters(&received_rows(&mut refused, 1).await),
        [Letter::refused_row("a", -8, 200_000)]
    );
    assert_eq!(
        letters(&received_rows(&mut refused_totals, 1).await),
        [Letter::refused_row("a", -3, 200_000)]
    );
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_chain_is_dropped_only_as_a_whole_and_only_while_it_is_stopped() {
    let chain = async || {
        let db = LaminarDB::open().unwrap();
        db.execute(&source_ddl("events")).await.unwrap();
        db.execute("CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0")
            .await
            .unwrap();
        for (output, input) in [("first", "positive"), ("second", "first")] {
            register_running_total(&db, output, input, 1_000)
                .await
                .unwrap();
        }
        db.execute("CREATE STREAM copy AS SELECT * FROM second")
            .await
            .unwrap();
        db
    };
    let db = chain().await;
    let error = db.execute("DROP STREAM positive").await.unwrap_err();
    assert!(
        error.to_string().contains("depended on by first;"),
        "{error}"
    );
    db.execute("DROP STREAM positive CASCADE").await.unwrap();
    assert!(db.streams().is_empty());
    assert!(db.process_functions().is_empty());
    assert_eq!(db.sources().len(), 1);

    let db = chain().await;
    db.start().await.unwrap();
    for change in ["DROP STREAM positive CASCADE", "DROP STREAM second CASCADE"] {
        let error = db.execute(change).await.unwrap_err().to_string();
        assert!(error.contains("DROP PROCESS STREAM"), "{change}: {error}");
    }
    assert_eq!(db.streams().len(), 4);
    db.execute("DROP STREAM copy").await.unwrap();
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_topology_shows_functions_between_their_inputs_and_readers() {
    let db = LaminarDB::open().unwrap();
    db.execute(&source_ddl("events")).await.unwrap();
    db.execute("CREATE STREAM positive AS SELECT * FROM events WHERE amount > 0")
        .await
        .unwrap();
    register_triage(&db, "triage", "positive").await.unwrap();
    db.execute("CREATE STREAM large AS SELECT * FROM triage_alerts")
        .await
        .unwrap();
    let topology = db.pipeline_topology();
    let node = |name: &str| {
        topology
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap()
    };
    assert_eq!(node("triage").node_type, PipelineNodeType::Stream);
    assert_eq!(
        node("triage").schema,
        Some(triage_descriptor().output_schema)
    );
    assert_eq!(node("triage").sql, None);
    let mut edges = Vec::from_iter(topology.edges.iter().map(|edge| (&*edge.from, &*edge.to)));
    edges.sort_unstable();
    let expected = [
        ("events", "positive"),
        ("positive", "triage"),
        ("triage", "triage_alerts"),
        ("triage", "triage_dead_letter"),
        ("triage_alerts", "large"),
    ];
    assert_eq!(edges, expected);
}

/// Only the idle timeout lets `events` take the watermark past the row of `others`.
#[tokio::test]
async fn event_time_that_an_idle_source_held_back_closes_windows_and_fires_timers() {
    let db = LaminarDB::builder().source_idle_timeout(Duration::from_millis(200));
    let row = |account: &str, amount, at_ms| (account.to_owned(), amount, at_ms);
    let sources = BTreeMap::from([
        ("events", vec![row("a", 2, 200), row("end", 3, 60_000)]),
        ("others", vec![row("b", 1, 100)]),
    ]);
    let union = "SELECT * FROM events UNION ALL SELECT * FROM others";
    let steps = [
        query("united", &["events", "others"], union, 3),
        query("per_second", &["united"], per_second("united"), 2),
        running_total("totals", &["united"], 5_000, 5),
    ];
    let published = run(db.build().await.unwrap(), &sources, &steps, 100).await;
    assert_eq!(published[1], [row("a", 2, 1_000), row("b", 1, 1_000)]);
    assert_eq!(published[2][2..4], [row("a", 2, 5_000), row("b", 1, 5_000)]);
}
