//! Process functions between the streams of a case. In the statements of a case,
//! `FUNCTION totals OVER events` stands for a [`Totals`] that reads `events` and publishes `totals`.

use std::sync::Arc;

use arrow::array::{
    Array, AsArray, Int64Array, RecordBatch, TimestampMicrosecondArray, UInt32Array,
};
use arrow::compute::{cast, take_record_batch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::{DataType, Field, Schema};

use super::oracle::OutputForm;
use super::source::FixtureSource;
use super::tests::{self, events, events_in, verdict};
use super::views::{self, ViewCase};
use super::{Case, Verdict};
use crate::process_function::{
    ActivationRows, DueTimers, KeyedRows, LateRowPolicy, NativeProcessFunction, ProcessCall,
    ProcessChanges, ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime,
    RecordErrorPolicy, TimerChange, TimerOperation,
};
use crate::{DbError, LaminarDB};

/// Before the last window that the events close, and after most of them.
const TOTALS_AT_US: i64 = 1_395_000;

/// Forwards each row, and adds a row with the total of each key's rows before [`TOTALS_AT_US`] then.
/// Its output does not depend on the order of the rows.
struct Totals;

impl NativeProcessFunction for Totals {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        match call {
            ProcessCall::Rows(rows) => Ok(add_rows(rows)),
            ProcessCall::Timers(timers) => Ok(publish_totals(timers)),
        }
    }
}

fn add_rows(call: &KeyedRows) -> ProcessChanges {
    let values = call.rows["v"].as_primitive::<Int64Type>();
    let times = call.rows["ts"].as_primitive::<TimestampMicrosecondType>();
    let states = call.state["total"].as_primitive::<Int64Type>();
    let mut totals: Vec<_> = states.iter().collect();
    let rows = RecordBatch::try_new(event_schema(false), call.rows.columns().to_vec()).unwrap();
    let mut changes = ProcessChanges {
        output: Some(ActivationRows::one_each(rows)),
        ..ProcessChanges::default()
    };
    let (mut updated, mut updated_by) = (Vec::new(), Vec::new());
    for (row, activation) in (0..call.rows.num_rows()).zip(0..) {
        if times.value(row) >= TOTALS_AT_US {
            continue;
        }
        let total = &mut totals[call.key_indices[row] as usize];
        *total = Some(total.unwrap_or(0) + values.value(row));
        updated.push(*total);
        updated_by.push(activation);
        changes.timers.push(TimerChange {
            activation,
            name: "totals".into(),
            operation: TimerOperation::Set {
                at_us: TOTALS_AT_US,
            },
        });
    }
    let updated = RecordBatch::try_new(
        call.state.schema(),
        vec![Arc::new(Int64Array::from(updated))],
    )
    .unwrap();
    changes.state = Some(ActivationRows::new(updated, updated_by));
    changes
}

fn publish_totals(call: &DueTimers) -> ProcessChanges {
    let totals = RecordBatch::try_new(
        event_schema(false),
        vec![
            Arc::new(call.keys.clone()),
            Arc::clone(&call.state["total"]),
            Arc::new(TimestampMicrosecondArray::from(vec![
                TOTALS_AT_US;
                call.keys.len()
            ])),
        ],
    )
    .unwrap();
    let none = UInt32Array::from(vec![None; call.keys.len()]);
    let cleared = take_record_batch(&call.state, &none).unwrap();
    ProcessChanges {
        output: Some(ActivationRows::one_each(totals)),
        state: Some(ActivationRows::one_each(cleared)),
        ..ProcessChanges::default()
    }
}

/// SQL types a sum as nullable.
fn event_schema(is_sum: bool) -> Arc<Schema> {
    let time = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, is_sum),
        Field::new("ts", time, false),
    ]))
}

fn totals(input: &str) -> ProcessFunctionDescriptor {
    let total = Field::new("total", DataType::Int64, true);
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "totals".into(),
        pipeline_state_id: "conformance".into(),
        implementation_digest: "a".repeat(64),
        input_schema: event_schema(input.starts_with("computed")),
        output_schema: event_schema(false),
        key_columns: vec!["k".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![total])),
        added_state_columns: Vec::new(),
        timer_names: vec!["totals".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits::default(),
        record_error_policy: RecordErrorPolicy::Fail,
        late_row_policy: LateRowPolicy::Drop,
        named_outputs: Vec::new(),
    }
}

/// The output and the input of the function that `statement` stands for.
fn parse(statement: &str) -> Option<(&str, &str)> {
    statement.strip_prefix("FUNCTION ")?.split_once(" OVER ")
}

/// Whether a function of a case publishes `stream`.
pub(super) fn publish(statements: &[String], stream: &str) -> bool {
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
