//! State columns that a later version of a function adds.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use arrow_schema::{DataType, Field, Schema};
use laminar_connectors::connector::{DeliveryGuarantee, SourceConsistency};

use super::replay_tests::{binding, database, Probe};
use super::tests::{input_batch, received_rows};
use super::{
    ActivationRows, NativeProcessFunction, ProcessCall, ProcessChanges, ProcessFunctionDescriptor,
    MANIFEST_VERSION,
};
use crate::subscription::SubscribeStart;
use crate::DbError;

/// Keeps the total of a key, and in every added column the number of rows since that column was
/// added. The output has the total followed by one digit for each of those counts.
struct Counts;

impl NativeProcessFunction for Counts {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        let ProcessCall::Rows(call) = call else {
            return Ok(ProcessChanges::default());
        };
        let amounts = call.rows.column(1).as_primitive::<Int64Type>();
        let keys = call.rows.column(0).as_string::<i32>();
        let times = call
            .rows
            .column(2)
            .as_primitive::<TimestampMicrosecondType>();
        let stored = |column: &ArrayRef, key: u32| {
            let values = column.as_primitive::<Int64Type>();
            values.iter().nth(key as usize).flatten().unwrap_or(0)
        };
        let mut state_of_key = HashMap::<u32, Vec<i64>>::new();
        let (mut output, mut states) = (Vec::new(), Vec::new());
        for (row, &key) in call.key_indices.iter().enumerate() {
            let columns = call.state.columns().iter();
            let state = state_of_key
                .entry(key)
                .or_insert_with(|| columns.map(|column| stored(column, key)).collect());
            state[0] += amounts.value(row);
            state[1..].iter_mut().for_each(|count| *count += 1);
            let digits = state.iter().copied();
            let total_and_counts = digits.reduce(|number, count| number * 10 + count).unwrap();
            output.push((keys.value(row), total_and_counts, times.value(row)));
            states.push(state.clone());
        }
        let columns = (0..call.state.num_columns())
            .map(|column| {
                let values = states.iter().map(|state| state[column]);
                Arc::new(Int64Array::from_iter_values(values)) as ArrayRef
            })
            .collect();
        let states = RecordBatch::try_new(call.state.schema(), columns).unwrap();
        let every_row = || (0..).take(call.rows.num_rows()).collect::<Vec<_>>();
        Ok(ProcessChanges {
            output: Some(ActivationRows::new(input_batch(&output), every_row())),
            state: Some(ActivationRows::new(states, every_row())),
            ..ProcessChanges::default()
        })
    }
}

fn with_added_columns(names: &[&str]) -> ProcessFunctionDescriptor {
    let first = binding();
    let mut columns = first.state_schema.fields().to_vec();
    let count = |name: &&str| Arc::new(Field::new(*name, DataType::Int64, true));
    columns.extend(names.iter().map(count));
    ProcessFunctionDescriptor {
        state_schema: Arc::new(Schema::new(columns)),
        added_state_columns: names.iter().map(ToString::to_string).collect(),
        ..first
    }
}

/// Runs one version of the function over the next batch, and checkpoints.
async fn run(
    path: &std::path::Path,
    probe: &Arc<Probe>,
    version: ProcessFunctionDescriptor,
    batches: u64,
    rows: usize,
) -> Result<Vec<i64>, DbError> {
    let db = database(path, probe, DeliveryGuarantee::AtLeastOnce).await;
    db.register_native_process_function("activity", "events", version, Arc::new(Counts))
        .await
        .unwrap();
    let mut portal = db
        .open_subscription("activity", None, SubscribeStart::Tail)
        .await
        .unwrap();
    let started = db.start().await;
    if let Err(error) = started {
        let _ = db.shutdown().await;
        return Err(error);
    }
    probe.available.store(batches, Ordering::Release);
    let received = received_rows(&mut portal, rows).await;
    let outputs = received
        .iter()
        .flat_map(|batch| batch.column(1).as_primitive::<Int64Type>().values().iter());
    let outputs = outputs.copied().collect();
    assert!(db.checkpoint().await.unwrap().success);
    db.shutdown().await.unwrap();
    Ok(outputs)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn versions_that_add_state_columns_continue_the_committed_state() {
    let directory = tempfile::tempdir().unwrap();
    let batches = vec![
        input_batch(&[("a", 60, 100_000), ("b", 5, 100_000)]),
        input_batch(&[("a", 50, 100_050)]),
        input_batch(&[("a", 1, 100_100), ("b", 1, 100_100)]),
    ];
    let probe = Arc::new(Probe::with_batches(SourceConsistency::Replayable, batches));
    let run = |version, batches, rows| run(directory.path(), &probe, version, batches, rows);

    assert_eq!(run(binding(), 1, 2).await.unwrap(), [60, 5]);
    let second = with_added_columns(&["rows_v2"]);
    assert_eq!(run(second.clone(), 2, 1).await.unwrap(), [1101]);
    // The state of "b" has not changed since the first version saved it.
    let third = with_added_columns(&["rows_v2", "rows_v3"]);
    assert_eq!(run(third, 3, 2).await.unwrap(), [11121, 611]);

    let error = run(second, 3, 0).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("holds the state column 'rows_v3' of type Int64"),
        "{error}"
    );
}

#[test]
fn an_added_state_column_is_outside_the_state_contract_and_in_the_manifest() {
    let added = with_added_columns(&["rows_v2"]);
    assert_eq!(
        added.state_contract_sha256().unwrap(),
        binding().state_contract_sha256().unwrap()
    );
    assert_eq!(added.manifest_version(), MANIFEST_VERSION);
    let bytes = added.to_manifest_json().unwrap();
    let restored = ProcessFunctionDescriptor::from_manifest_json(&bytes).unwrap();
    assert_eq!(restored.state_schema, added.state_schema);
    assert_eq!(restored.added_state_columns, ["rows_v2"]);
    assert_eq!(restored.to_manifest_json().unwrap(), bytes);
}

#[test]
fn added_state_columns_are_the_last_of_the_state() {
    let columns = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
    for added in [
        columns(&["rows_v3", "rows_v2"]),
        columns(&["rows_v2"]),
        columns(&["other"]),
        columns(&["running_total", "rows_v2", "rows_v3"]),
        columns(&["more", "running_total", "rows_v2", "rows_v3"]),
    ] {
        let version = ProcessFunctionDescriptor {
            added_state_columns: added.clone(),
            ..with_added_columns(&["rows_v2", "rows_v3"])
        };
        let error = version.to_manifest_json().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("the last columns of state_schema"),
            "{added:?}: {error}"
        );
    }
}
