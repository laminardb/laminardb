//! Process functions between the streams of a case. In the statements of a case,
//! `FUNCTION totals OVER events` stands for a [`Totals`] that reads `events` and publishes `totals`.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow_schema::{DataType, Field, Schema};

use super::oracle::OutputForm;
use super::source::FixtureSource;
use super::tests::{self, events, events_in, verdict};
use super::views::{self, ViewCase};
use super::{Case, Verdict};
use crate::process_function::each_activation::{Activation, EachActivation, Proposal};
use crate::process_function::{ProcessFunctionDescriptor, TimerOperation};
use crate::{DbError, LaminarDB};

/// Before the last window that the events close, and after most of them.
const TOTALS_AT_US: i64 = 1_395_000;

/// Forwards each row, and adds a row with the total of each key's rows before [`TOTALS_AT_US`] then.
/// Its output does not depend on the order of the rows.
struct Totals;

impl EachActivation for Totals {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let Some(value) = activation.amount else {
            let total = activation
                .state
                .expect("the timer of a key follows its rows");
            return Ok(Proposal {
                output: vec![event(&activation.key, total, TOTALS_AT_US)],
                state: Some(None),
                ..Proposal::default()
            });
        };
        let mut proposal = Proposal {
            output: vec![event(&activation.key, value, activation.event_time_us)],
            ..Proposal::default()
        };
        if activation.event_time_us < TOTALS_AT_US {
            let set = TimerOperation::Set {
                at_us: TOTALS_AT_US,
            };
            proposal.state = Some(Some(activation.state.unwrap_or(0) + value));
            proposal.timers.push(("totals", set));
        }
        Ok(proposal)
    }
}

fn event(key: &str, value: i64, at_us: i64) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![key])),
        Arc::new(Int64Array::from(vec![value])),
        Arc::new(TimestampMicrosecondArray::from(vec![at_us])),
    ];
    RecordBatch::try_new(event_schema(false), columns).unwrap()
}

/// SQL types a sum as nullable.
fn event_schema(is_value_nullable: bool) -> Arc<Schema> {
    let time = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, is_value_nullable),
        Field::new("ts", time, false),
    ]))
}

fn totals(input: &str) -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        function_id: "totals".into(),
        input_schema: event_schema(input.starts_with("computed")),
        output_schema: event_schema(false),
        key_columns: vec!["k".into()],
        timer_names: vec!["totals".into()],
        ..crate::process_function::tests::descriptor()
    }
}

/// The output and the input of the function that `statement` stands for.
fn parse(statement: &str) -> Option<(&str, &str)> {
    statement.strip_prefix("FUNCTION ")?.split_once(" OVER ")
}

/// Whether a function of a case publishes `stream`.
pub(super) fn is_function_output(statements: &[String], stream: &str) -> bool {
    let mut functions = statements.iter().filter_map(|statement| parse(statement));
    functions.any(|(output, _)| output == stream)
}

/// Execute one statement of a case on one node.
pub(super) async fn define(db: &LaminarDB, statement: &str) -> Result<(), DbError> {
    let Some((output, input)) = parse(statement) else {
        return db.execute(statement).await.map(|_| ());
    };
    db.register_native_process_function(output, input, totals(input), Arc::new(Totals))
        .await
}

/// Register the functions of a case on a cluster node, and return its other statements.
pub(super) async fn register(db: &LaminarDB, statements: &[String]) -> Vec<String> {
    let mut catalog = Vec::new();
    for statement in statements {
        if parse(statement).is_some() {
            define(db, statement).await.unwrap();
        } else {
            catalog.push(statement.clone());
        }
    }
    catalog
}

/// `source` with text keys, which functions need.
fn keyed_by_text(source: FixtureSource) -> FixtureSource {
    let batches = source.partitions.iter().map(|batches| {
        let batches = batches.iter().map(|batch| {
            let mut columns = batch.columns().to_vec();
            columns[0] = cast(&columns[0], &DataType::Utf8).unwrap();
            RecordBatch::try_new(event_schema(false), columns).unwrap()
        });
        batches.collect()
    });
    FixtureSource {
        columns: "(k VARCHAR NOT NULL, v BIGINT NOT NULL, ts TIMESTAMP NOT NULL, \
                  WATERMARK FOR ts AS ts - INTERVAL '1' MILLISECOND)",
        partitions: batches.collect(),
        ..source
    }
}

fn case(name: &'static str, streams: &[&str]) -> Case {
    Case {
        sources: vec![keyed_by_text(events("events", 0))],
        ..tests::case(name, streams, OutputForm::Rows, None)
    }
}

/// The output of a [`Totals`] over `events`.
const TOTALS: &str = "SELECT k, v, ts FROM events UNION ALL \
     SELECT k, SUM(v) AS v, CAST(1395000 AS TIMESTAMP(6)) AS ts FROM events \
     WHERE ts < CAST(1395000 AS TIMESTAMP(6)) GROUP BY k";

fn per_100_ms(input: &str) -> String {
    format!(
        "SELECT k, tumble(ts, INTERVAL '100' MILLISECOND) AS w, COUNT(*) AS n, \
         SUM(v) AS s FROM {input} GROUP BY k, tumble(ts, INTERVAL '100' MILLISECOND)"
    )
}

/// The windows over `input` that close.
fn closed_windows(input: &str) -> &'static str {
    let input = format!("(SELECT * FROM ({input}) WHERE ts < CAST(1400000 AS TIMESTAMP(6)))");
    per_100_ms(&input).leak()
}

fn windows_over(name: &'static str, streams: &[&str], input: &str) -> Case {
    let window = format!(
        "CREATE STREAM out AS {} EMIT ON WINDOW CLOSE",
        per_100_ms(input)
    );
    let streams = [streams, &[window.as_str()]].concat();
    case(name, &streams)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_is_equal() {
    let case = Case {
        ground_truth: Some(TOTALS),
        ..case("function", &["FUNCTION out OVER events"])
    };
    assert_eq!(verdict(case).await, Verdict::Equal);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_a_function_is_equal() {
    let functions = ["FUNCTION totals OVER events"];
    let case = Case {
        ground_truth: Some(closed_windows(TOTALS)),
        ..windows_over("window_over_function", &functions, "totals")
    };
    assert_eq!(verdict(case).await, Verdict::Equal);
}

/// Two partitions over three nodes leave one node without input. Its function has the watermark of
/// the others, and is not idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn windows_over_a_function_close_past_a_node_without_input() {
    let functions = ["FUNCTION totals OVER events"];
    let case = Case {
        sources: vec![keyed_by_text(events_in("events", 0, 2, 9))],
        ..windows_over("window_over_function_idle_node", &functions, "totals")
    };
    assert_eq!(verdict(case).await, Verdict::Equal);
}

/// The second function reads each total of the first, and publishes the same totals.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_a_function_over_a_function_is_equal() {
    let functions = ["FUNCTION totals OVER events", "FUNCTION again OVER totals"];
    let twice = format!("{TOTALS} {}", TOTALS.split_once("events ").unwrap().1);
    for checkpoint_under_load in [false, true] {
        let case = Case {
            ground_truth: Some(closed_windows(&twice)),
            checkpoint_under_load,
            ..windows_over("window_over_two_functions", &functions, "again")
        };
        assert_eq!(verdict(case).await, Verdict::Equal);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn functions_that_share_a_source_are_equal() {
    let functions = ["FUNCTION totals OVER events", "FUNCTION others OVER events"];
    let union = "CREATE STREAM both AS SELECT k, v, ts FROM totals UNION ALL \
                 SELECT k, v, ts FROM others WHERE v > 10";
    let join = "CREATE STREAM out AS SELECT a.k AS k, a.v AS av, b.v AS bv, b.ts AS ts \
                FROM totals a JOIN others b ON a.k = b.k \
                AND b.ts BETWEEN a.ts AND a.ts + INTERVAL '50' MILLISECOND";
    let [first, second] = functions;
    let cases = [
        windows_over("window_over_union", &[first, second, union], "both"),
        windows_over(
            "function_over_union",
            &[first, second, union, "FUNCTION again OVER both"],
            "again",
        ),
        case("join_of_functions", &[first, second, join]),
    ];
    for case in cases {
        let name = case.name;
        assert_eq!(verdict(case).await, Verdict::Equal, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn functions_over_streams_are_equal() {
    let filtered = "CREATE STREAM filtered AS SELECT k, v, ts FROM events WHERE v > 10";
    let joined = "CREATE STREAM joined AS SELECT o.k AS k, p.v AS v, o.ts AS ts \
                  FROM events o JOIN payments p ON o.k = p.k \
                  AND p.ts BETWEEN o.ts AND o.ts + INTERVAL '50' MILLISECOND";
    let computed = "CREATE STREAM computed AS SELECT k, SUM(v) AS v, \
                    tumble(ts, INTERVAL '20' MILLISECOND) AS ts FROM events \
                    GROUP BY k, tumble(ts, INTERVAL '20' MILLISECOND) EMIT ON WINDOW CLOSE";
    for (stream, function) in [
        (filtered, "FUNCTION totals OVER filtered"),
        (joined, "FUNCTION totals OVER joined"),
        (computed, "FUNCTION totals OVER computed"),
    ] {
        let case = Case {
            sources: [events("events", 0), events("payments", 3)]
                .map(keyed_by_text)
                .into(),
            ..windows_over("function_over_stream", &[stream, function], "totals")
        };
        assert_eq!(verdict(case).await, Verdict::Equal, "{stream}");
    }
}

/// The watermark ends at 1.469 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_over_a_function_keeps_an_interval_on_its_event_time() {
    let kept = format!("SELECT * FROM ({TOTALS}) WHERE ts >= CAST(1369000 AS TIMESTAMP(6))");
    let case = ViewCase {
        name: "function_view_interval",
        sources: vec![keyed_by_text(events("events", 0))],
        views: views::views(&[
            "FUNCTION totals OVER events",
            "CREATE MATERIALIZED VIEW recent AS SELECT k, v, ts FROM totals \
             WITH (retention = '100 milliseconds')",
        ]),
        // Named columns: a subscription delivers every row, not only the retained ones.
        reads: vec![("SELECT k, v, ts FROM recent", kept.leak())],
        same_cycle_invariants: vec![],
    };
    assert_eq!(views::verdict(case).await, Verdict::Equal);
}
