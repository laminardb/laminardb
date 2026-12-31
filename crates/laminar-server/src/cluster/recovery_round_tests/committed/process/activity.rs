use super::*;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};

pub(in super::super) type ActivityRow = (String, String, i64, bool, i64);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in super::super) struct Callback {
    pub key: String,
    pub timestamp: i64,
    pub timer: bool,
    pub state: Option<i64>,
}

pub(in super::super) fn descriptor() -> ProcessFunctionDescriptor {
    let timestamp = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None);
    ProcessFunctionDescriptor {
        runtime: ProcessRuntime::NativeRust,
        function_id: "cluster_activity_v1".into(),
        pipeline_state_id: "cluster_activity_state_v1".into(),
        implementation_digest: "c".repeat(64),
        input_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
            Field::new("ts", timestamp.clone(), false),
        ])),
        output_schema: Arc::new(Schema::new(vec![
            Field::new("account", DataType::Utf8, false),
            Field::new("kind", DataType::Utf8, false),
            Field::new("total", DataType::Int64, false),
            Field::new("crossed", DataType::Boolean, false),
            Field::new("ts", timestamp, false),
        ])),
        key_columns: vec!["account".into()],
        event_time_column: "ts".into(),
        output_event_time_column: "ts".into(),
        state_schema: Arc::new(Schema::new(vec![Field::new(
            "total",
            DataType::Int64,
            true,
        )])),
        added_state_columns: Vec::new(),
        timer_names: vec!["inactive".into()],
        processing_time_timer_names: Vec::new(),
        state_ttl: None,
        limits: ProcessFunctionLimits {
            max_keys: 8,
            max_timers: 8,
            max_state_bytes: 1024 * 1024,
            ..ProcessFunctionLimits::default()
        },
        record_error_policy: laminar_db::process_function::RecordErrorPolicy::Fail,
        late_row_policy: laminar_db::process_function::LateRowPolicy::Drop,
        named_outputs: Vec::new(),
    }
}

pub(in super::super) struct Activity(pub Arc<ReplayProbe>);

impl Activity {
    fn record(&self, call: &ProcessCall) {
        let mut callbacks = self.0.callbacks.lock();
        match call {
            ProcessCall::Rows(call) => {
                let mut totals = totals(&call.state);
                let accounts = call.rows["account"].as_string::<i32>();
                let amounts = call.rows["amount"].as_primitive::<Int64Type>();
                let times = call.rows["ts"].as_primitive::<TimestampMicrosecondType>();
                for (row, &account) in call.key_indices.iter().enumerate() {
                    let total = &mut totals[account as usize];
                    callbacks.push(Callback {
                        key: accounts.value(row).into(),
                        timestamp: times.value(row),
                        timer: false,
                        state: *total,
                    });
                    *total = Some(total.unwrap_or(0) + amounts.value(row));
                }
            }
            ProcessCall::Timers(call) => {
                for (timer, state) in totals(&call.state).into_iter().enumerate() {
                    callbacks.push(Callback {
                        key: call.keys.value(timer).into(),
                        timestamp: call.times.value(timer),
                        timer: true,
                        state,
                    });
                }
            }
        }
        assert!(callbacks.len() <= 64);
    }
}

fn totals(state: &RecordBatch) -> Vec<Option<i64>> {
    state["total"].as_primitive::<Int64Type>().iter().collect()
}

fn output(columns: Vec<ArrayRef>) -> Option<ActivationRows> {
    let rows = RecordBatch::try_new(descriptor().output_schema, columns).unwrap();
    Some(ActivationRows::one_each(rows))
}

impl NativeProcessFunction for Activity {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, laminar_db::DbError> {
        self.record(call);
        let call = match call {
            ProcessCall::Rows(call) => call,
            ProcessCall::Timers(call) => {
                let timer_count = call.keys.len();
                return Ok(ProcessChanges {
                    output: output(vec![
                        Arc::new(call.keys.clone()),
                        Arc::new(StringArray::from(vec!["inactive"; timer_count])),
                        Arc::clone(&call.state["total"]),
                        Arc::new(BooleanArray::from(vec![false; timer_count])),
                        Arc::new(call.times.clone()),
                    ]),
                    ..ProcessChanges::default()
                });
            }
        };
        let amounts = call.rows["amount"].as_primitive::<Int64Type>();
        let times = call.rows["ts"].as_primitive::<TimestampMicrosecondType>();
        let mut totals = totals(&call.state);
        let mut changes = ProcessChanges::default();
        let (mut new_totals, mut crossed) = (Vec::new(), Vec::new());
        for (row, &account) in (0_u32..).zip(&call.key_indices) {
            let before = totals[account as usize].unwrap_or(0);
            let total = before + amounts.value(row as usize);
            totals[account as usize] = Some(total);
            new_totals.push(total);
            crossed.push(before < 100 && total >= 100);
            changes.timers.push(TimerChange {
                activation: row,
                name: "inactive".into(),
                operation: TimerOperation::Set {
                    at_us: times.value(row as usize) + 10_000,
                },
            });
        }
        let new_totals: ArrayRef = Arc::new(Int64Array::from(new_totals));
        changes.output = output(vec![
            Arc::clone(&call.rows["account"]),
            Arc::new(StringArray::from(vec!["running"; crossed.len()])),
            Arc::clone(&new_totals),
            Arc::new(BooleanArray::from(crossed)),
            Arc::clone(&call.rows["ts"]),
        ]);
        let state = RecordBatch::try_new(call.state.schema(), vec![new_totals]).unwrap();
        changes.state = Some(ActivationRows::one_each(state));
        Ok(changes)
    }
}

pub(super) fn rows(batch: &RecordBatch) -> Result<Vec<ActivityRow>, ConnectorError> {
    let string = |index| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| ConnectorError::SchemaMismatch("fixture string type".into()))
    };
    let accounts = string(0)?;
    let kinds = string(1)?;
    let totals = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| ConnectorError::SchemaMismatch("fixture total type".into()))?;
    let crossed = batch
        .column(3)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| ConnectorError::SchemaMismatch("fixture threshold type".into()))?;
    let times = batch
        .column(4)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| ConnectorError::SchemaMismatch("fixture timestamp type".into()))?;
    Ok((0..batch.num_rows())
        .map(|row| {
            (
                accounts.value(row).into(),
                kinds.value(row).into(),
                totals.value(row),
                crossed.value(row),
                times.value(row),
            )
        })
        .collect())
}
