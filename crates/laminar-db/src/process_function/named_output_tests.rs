//! A function whose rows go to several outputs, from its registration to the streams that read them.

use std::sync::Arc;

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use super::each_activation::{Activation, EachActivation, Proposal};
use super::tests::{descriptor, input_batch, output_row, received_rows, totals, AccountActivity};
use super::{
    LateRowPolicy, NamedOutput, ProcessFunctionDescriptor, RecordErrorPolicy, TimerOperation,
    DEAD_LETTER_OUTPUT, MANIFEST_VERSION,
};
use crate::subscription::{SubscribeStart, SubscriptionPortal};
use crate::{DbError, LaminarDB};

/// Large amounts, in the input's schema.
pub(super) fn alerts() -> NamedOutput {
    NamedOutput {
        name: "alerts".into(),
        schema: descriptor().input_schema,
        event_time_column: "ts".into(),
    }
}

/// Publishes the running total of every row, and an alert for an amount from 100. Refuses negative
/// amounts. An amount of 7 sets a timer that fails a second later.
pub(crate) struct Triage;

impl EachActivation for Triage {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError> {
        let (key, at_us) = (&activation.key, activation.event_time_us);
        let refused = |error| {
            Ok(Proposal {
                error: Some(error),
                ..Proposal::default()
            })
        };
        let Some(amount) = activation.amount else {
            return refused("tick failed");
        };
        if amount < 0 {
            return refused("negative amount");
        }
        let total = activation.state.unwrap_or(0) + amount;
        let alert = (amount >= 100).then(|| ("alerts", input_batch(&[(key, amount, at_us)])));
        let tick = TimerOperation::Set {
            at_us: at_us + 1_000_000,
        };
        Ok(Proposal {
            output: vec![output_row(key, "running", total, false, at_us)],
            named_output: Vec::from_iter(alert),
            state: Some(Some(total)),
            timers: Vec::from_iter((amount == 7).then_some(("tick", tick))),
            ..Proposal::default()
        })
    }
}

pub(crate) fn triage_descriptor() -> ProcessFunctionDescriptor {
    ProcessFunctionDescriptor {
        timer_names: vec!["tick".into()],
        named_outputs: vec![alerts()],
        record_error_policy: RecordErrorPolicy::DeadLetter,
        late_row_policy: LateRowPolicy::DeadLetter,
        ..descriptor()
    }
}

#[derive(Debug, PartialEq)]
pub(crate) struct Letter {
    pub(crate) account: String,
    pub(crate) amount: Option<i64>,
    pub(crate) at_us: i64,
    pub(crate) reason: String,
    pub(crate) error: Option<String>,
    pub(crate) timer: Option<String>,
}

impl Letter {
    pub(crate) fn of(account: &str, at_us: i64, reason: &str) -> Self {
        Self {
            account: account.into(),
            amount: None,
            at_us,
            reason: reason.into(),
            error: None,
            timer: None,
        }
    }

    pub(crate) fn late_row(account: &str, amount: i64, at_us: i64) -> Self {
        Self {
            amount: Some(amount),
            ..Self::of(account, at_us, "late_row")
        }
    }

    /// A row that [`Triage`] refused.
    pub(crate) fn refused_row(account: &str, amount: i64, at_us: i64) -> Self {
        Self {
            amount: Some(amount),
            error: Some("negative amount".into()),
            ..Self::of(account, at_us, "row_error")
        }
    }
}

pub(crate) fn letters(batches: &[RecordBatch]) -> Vec<Letter> {
    let rows = batches.iter().flat_map(|batch| {
        let text = |name: &str, row: usize| {
            let mut values = batch[name].as_string::<i32>().iter();
            values.nth(row).flatten().map(str::to_owned)
        };
        let amounts = batch["amount"].as_primitive::<Int64Type>();
        let times = batch["ts"].as_primitive::<TimestampMicrosecondType>();
        (0..batch.num_rows()).map(move |row| Letter {
            account: text("account", row).unwrap(),
            amount: amounts.iter().nth(row).flatten(),
            at_us: times.value(row),
            reason: text("dead_letter_reason", row).unwrap(),
            error: text("dead_letter_error", row),
            timer: text("dead_letter_timer", row),
        })
    });
    rows.collect()
}

#[test]
fn a_manifest_carries_the_side_outputs_in_version_3() {
    let one_output = descriptor();
    assert_eq!(one_output.manifest_version(), MANIFEST_VERSION - 1);
    let binding = triage_descriptor();
    let bytes = binding.to_manifest_json().unwrap();
    let restored = ProcessFunctionDescriptor::from_manifest_json(&bytes).unwrap();
    assert_eq!(restored.to_manifest_json().unwrap(), bytes);
    assert_eq!(restored.manifest_version(), MANIFEST_VERSION);
    assert_eq!(restored.late_row_policy, LateRowPolicy::DeadLetter);
    assert_eq!(restored.record_error_policy, RecordErrorPolicy::DeadLetter);
    assert_eq!(restored.named_outputs[0].name, "alerts");
    assert_eq!(restored.named_outputs[0].schema, alerts().schema);

    // A worker of release 0.47 refuses the version instead of a field that it does not know.
    let text = String::from_utf8(bytes).unwrap();
    let as_version_2 = text.replacen("\"version\":3", "\"version\":2", 1);
    assert_ne!(as_version_2, text);
    let error = ProcessFunctionDescriptor::from_manifest_json(as_version_2.as_bytes()).unwrap_err();
    assert!(
        error.to_string().contains("version 3 exactly when"),
        "{error}"
    );
}

#[test]
fn another_output_leaves_the_stored_state_as_it_is() {
    assert_eq!(
        triage_descriptor().state_contract_sha256().unwrap(),
        descriptor().state_contract_sha256().unwrap(),
    );
}

#[test]
fn a_side_output_is_bound_to_its_schema_and_its_event_time_column() {
    let contract = |schema: Vec<Field>, event_time_column: &str| {
        let binding = ProcessFunctionDescriptor {
            named_outputs: vec![NamedOutput {
                schema: Arc::new(Schema::new(schema)),
                event_time_column: event_time_column.into(),
                ..alerts()
            }],
            ..descriptor()
        };
        let output = binding.side_outputs("activity").next().unwrap();
        output.contract_sha256().unwrap()
    };
    let time = |name: &str| {
        let microseconds = DataType::Timestamp(TimeUnit::Microsecond, None);
        Field::new(name, microseconds, false)
    };
    let by_open = contract(vec![time("opened"), time("closed")], "opened");
    assert_ne!(
        by_open,
        contract(vec![time("opened"), time("closed")], "closed")
    );
    assert_ne!(by_open, contract(vec![time("opened")], "opened"));
}

#[test]
fn invalid_named_outputs_are_refused() {
    let named = |name: &str| NamedOutput {
        name: name.into(),
        ..alerts()
    };
    let with_column = |column: Field| {
        let mut fields = descriptor().input_schema.fields().to_vec();
        fields.push(Arc::new(column));
        Arc::new(Schema::new(fields))
    };
    let of = |named_outputs| ProcessFunctionDescriptor {
        named_outputs,
        ..descriptor()
    };
    let mutable = NamedOutput {
        schema: with_column(Field::new("__weight", DataType::Int64, false)),
        ..alerts()
    };
    let without_time = NamedOutput {
        event_time_column: "at".into(),
        ..alerts()
    };
    let many = (0..17).map(|index| named(&format!("output_{index}")));
    let taken_column = ProcessFunctionDescriptor {
        input_schema: with_column(Field::new("dead_letter_error", DataType::Utf8, true)),
        ..triage_descriptor()
    };
    for (binding, reason) in [
        (of(vec![named("Alerts")]), "lowercase SQL identifier"),
        (of(vec![named("")]), "lowercase SQL identifier"),
        (
            of(vec![named(DEAD_LETTER_OUTPUT)]),
            "reserved for dead letters",
        ),
        (of(vec![named("alerts"), named("alerts")]), "is repeated"),
        (of(many.collect()), "at most 16 named outputs"),
        (of(vec![mutable]), "append-only schema"),
        (of(vec![without_time]), "event-time column 'at'"),
        (taken_column, "has the name of a dead-letter column"),
    ] {
        let error = binding.to_manifest_json().unwrap_err();
        assert!(error.to_string().contains(reason), "{reason}: {error}");
    }
}

async fn triage_database() -> Arc<LaminarDB> {
    let db = LaminarDB::open().unwrap();
    db.execute(
        "CREATE SOURCE events (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
         ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)",
    )
    .await
    .unwrap();
    register_triage(&db, "activity", "events").await.unwrap();
    db
}

pub(crate) async fn register_triage(
    db: &LaminarDB,
    output: &str,
    input: &str,
) -> Result<(), DbError> {
    let handler = Arc::new(Triage);
    db.register_native_process_function(output, input, triage_descriptor(), handler)
        .await
}

pub(super) async fn subscribe(db: &LaminarDB, stream: &str) -> SubscriptionPortal {
    db.open_subscription(stream, None, SubscribeStart::Tail)
        .await
        .unwrap()
}

pub(super) fn stream_names(db: &LaminarDB) -> Vec<String> {
    let mut names = Vec::from_iter(db.streams().into_iter().map(|stream| stream.name));
    names.sort();
    names
}

#[tokio::test]
async fn each_output_is_a_stream_that_sql_reads() {
    let db = triage_database().await;
    let outputs = ["activity", "activity_alerts", "activity_dead_letter"];
    assert_eq!(stream_names(&db), outputs);
    assert_eq!(db.process_functions()[0].side_output_names, outputs[1..]);
    db.execute(
        "CREATE STREAM large AS SELECT account, amount FROM activity_alerts WHERE amount >= 200",
    )
    .await
    .unwrap();
    db.execute(
        "CREATE MATERIALIZED VIEW refused AS SELECT account, COUNT(*) AS refusals \
         FROM activity_dead_letter GROUP BY account",
    )
    .await
    .unwrap();
    db.start().await.unwrap();
    let mut activity = subscribe(&db, "activity").await;
    let mut alerts = subscribe(&db, "activity_alerts").await;
    let mut dead_letters = subscribe(&db, "activity_dead_letter").await;
    let mut large = subscribe(&db, "large").await;
    let rows = [
        ("a", 100, 100_000),
        ("b", -1, 100_000),
        ("a", 250, 100_000),
        ("b", 5, 100_000),
    ];
    let source = db.source_untyped("events").unwrap();
    source.push_arrow(input_batch(&rows)).unwrap();

    assert_eq!(
        totals(&received_rows(&mut activity, 3).await),
        [100, 350, 5]
    );
    let amounts = |batches: Vec<RecordBatch>| {
        let columns = batches.iter().map(|batch| batch["amount"].as_primitive());
        columns
            .flat_map(|column: &Int64Array| column.values().to_vec())
            .collect::<Vec<_>>()
    };
    assert_eq!(amounts(received_rows(&mut alerts, 2).await), [100, 250]);
    assert_eq!(amounts(received_rows(&mut large, 1).await), [250]);
    assert_eq!(
        letters(&received_rows(&mut dead_letters, 1).await),
        [Letter::refused_row("b", -1, 100_000)]
    );
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_late_row_is_a_dead_letter_and_applies_once_it_is_sent_with_a_new_time() {
    let db = triage_database().await;
    db.execute("CREATE STREAM all_events AS SELECT account, amount, ts FROM events")
        .await
        .unwrap();
    db.start().await.unwrap();
    let mut activity = subscribe(&db, "activity").await;
    let mut dead_letters = subscribe(&db, "activity_dead_letter").await;
    let mut all_events = subscribe(&db, "all_events").await;
    let source = db.source_untyped("events").unwrap();
    source
        .push_arrow(input_batch(&[("a", 1, 5_000_000)]))
        .unwrap();
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [1]);

    // The whole batch is late, so it reaches no other reader of the source.
    source
        .push_arrow(input_batch(&[("a", 2, 4_000_000), ("b", 3, 1_000)]))
        .unwrap();
    let late = letters(&received_rows(&mut dead_letters, 2).await);
    let expected = [
        Letter::late_row("a", 2, 4_000_000),
        Letter::late_row("b", 3, 1_000),
    ];
    assert_eq!(late, expected);

    let resent = late.iter().map(|letter| {
        let amount = letter.amount.unwrap();
        (letter.account.as_str(), amount, 6_000_000)
    });
    source
        .push_arrow(input_batch(&Vec::from_iter(resent)))
        .unwrap();
    assert_eq!(totals(&received_rows(&mut activity, 2).await), [3, 3]);
    let forwarded = received_rows(&mut all_events, 3).await;
    let forwarded = forwarded.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(forwarded, 3);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_failed_row_can_be_repaired_and_sent_again() {
    let db = triage_database().await;
    db.start().await.unwrap();
    let mut activity = subscribe(&db, "activity").await;
    let mut dead_letters = subscribe(&db, "activity_dead_letter").await;
    let source = db.source_untyped("events").unwrap();
    source
        .push_arrow(input_batch(&[("a", 40, 1_000_000), ("a", -2, 1_000_000)]))
        .unwrap();
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [40]);
    let failed = letters(&received_rows(&mut dead_letters, 1).await).remove(0);
    let repaired = (failed.account.as_str(), -failed.amount.unwrap(), 2_000_000);
    source.push_arrow(input_batch(&[repaired])).unwrap();
    assert_eq!(totals(&received_rows(&mut activity, 1).await), [42]);
    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_outputs_of_a_function_are_dropped_together() {
    let db = triage_database().await;
    for named in ["activity_alerts", "activity_dead_letter"] {
        let error = db
            .execute(&format!("DROP STREAM {named}"))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("drop 'activity' instead"),
            "{error}"
        );
    }
    db.execute("CREATE STREAM copied AS SELECT account FROM activity_alerts")
        .await
        .unwrap();
    let error = db.execute("DROP STREAM activity").await.unwrap_err();
    assert!(
        error.to_string().contains("depended on by copied;"),
        "{error}"
    );
    assert_eq!(stream_names(&db).len(), 4);
    db.execute("DROP STREAM activity CASCADE").await.unwrap();
    assert!(stream_names(&db).is_empty());
    assert!(db.process_functions().is_empty());

    register_triage(&db, "activity", "events").await.unwrap();
    db.execute("DROP STREAM activity").await.unwrap();
    assert!(stream_names(&db).is_empty());

    // Every name is free again, also for a function without side outputs.
    db.register_native_process_function(
        "activity",
        "events",
        descriptor(),
        Arc::new(AccountActivity),
    )
    .await
    .unwrap();
    db.execute("CREATE STREAM activity_alerts AS SELECT account FROM activity")
        .await
        .unwrap();
}

#[tokio::test]
async fn a_function_whose_output_name_is_taken_registers_nothing() {
    let db = LaminarDB::open().unwrap();
    for name in ["events", "activity_dead_letter"] {
        db.execute(&format!(
            "CREATE SOURCE {name} (account VARCHAR NOT NULL, amount BIGINT NOT NULL, \
             ts TIMESTAMP NOT NULL, WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)"
        ))
        .await
        .unwrap();
    }
    register_triage(&db, "activity", "events")
        .await
        .unwrap_err();
    assert!(db.process_functions().is_empty());
    assert!(stream_names(&db).is_empty());
    db.execute("DROP SOURCE activity_dead_letter")
        .await
        .unwrap();
    register_triage(&db, "activity", "events").await.unwrap();
    assert_eq!(stream_names(&db).len(), 3);
}
