//! Test handlers that see one activation at a time, over rows of a key, an amount and a time.

use arrow::array::{Array, AsArray, Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use std::sync::Arc;

use super::{
    ActivationRows, NamedOutputRows, NativeProcessFunction, ProcessCall, ProcessChanges,
    RecordError, TimerChange, TimerOperation,
};
use crate::error::DbError;

/// One row or one timer, with the state that the key's earlier activations left.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Activation {
    pub(crate) key: String,
    pub(crate) event_time_us: i64,
    /// The amount of a row, or `None` for a timer.
    pub(crate) amount: Option<i64>,
    pub(crate) state: Option<i64>,
    pub(crate) timer: Option<FiredTimer>,
    pub(crate) processing_time_us: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FiredTimer {
    pub(crate) name: String,
    /// The time that it was set to, on its own clock.
    pub(crate) at_us: i64,
}

/// What a handler proposes for one activation.
#[derive(Default)]
pub(crate) struct Proposal {
    pub(crate) output: Vec<RecordBatch>,
    pub(crate) named_output: Vec<(&'static str, RecordBatch)>,
    /// The new state, where `Some(None)` clears it.
    #[allow(clippy::option_option)]
    pub(crate) state: Option<Option<i64>>,
    pub(crate) timers: Vec<(&'static str, TimerOperation)>,
    pub(crate) error: Option<&'static str>,
}

pub(crate) trait EachActivation: Send + Sync + 'static {
    fn activate(&self, activation: &Activation) -> Result<Proposal, DbError>;
}

/// The activations of a call, whose state is that before the call.
pub(crate) fn activations(call: &ProcessCall) -> Vec<Activation> {
    let state_of = |state: &RecordBatch, key: usize| {
        let totals = state.column(0).as_primitive::<Int64Type>();
        totals.iter().nth(key).flatten()
    };
    match call {
        ProcessCall::Rows(call) => {
            let keys = call.rows.column(0).as_string::<i32>();
            let amounts = call.rows.column(1).as_primitive::<Int64Type>();
            let times = call
                .rows
                .column(2)
                .as_primitive::<TimestampMicrosecondType>();
            (0..call.rows.num_rows())
                .map(|row| Activation {
                    key: keys.value(row).to_owned(),
                    event_time_us: times.value(row),
                    amount: Some(amounts.value(row)),
                    state: state_of(&call.state, call.key_indices[row] as usize),
                    timer: None,
                    processing_time_us: call.processing_time_us,
                })
                .collect()
        }
        ProcessCall::Timers(call) => {
            let event_times = call.event_times();
            (0..call.keys.len())
                .map(|timer| Activation {
                    key: call.keys.value(timer).to_owned(),
                    event_time_us: event_times.value(timer),
                    amount: None,
                    state: state_of(&call.state, timer),
                    timer: Some(FiredTimer {
                        name: call.names.value(timer).to_owned(),
                        at_us: call.times.value(timer),
                    }),
                    processing_time_us: call.processing_time_us,
                })
                .collect()
        }
    }
}

impl<H: EachActivation> NativeProcessFunction for H {
    fn invoke(&self, call: &ProcessCall) -> Result<ProcessChanges, DbError> {
        let mut state_by_key = std::collections::HashMap::new();
        let mut changes = ProcessChanges::default();
        let (mut output, mut output_of) = (Vec::new(), Vec::new());
        let mut named_output = std::collections::BTreeMap::<_, (Vec<_>, Vec<_>)>::new();
        let (mut states, mut states_of) = (Vec::new(), Vec::new());
        for (index, mut activation) in (0..).zip(activations(call)) {
            if let Some(state) = state_by_key.get(&activation.key) {
                activation.state = *state;
            }
            let proposal = self.activate(&activation)?;
            for batch in proposal.output {
                output_of.extend(std::iter::repeat_n(index, batch.num_rows()));
                output.push(batch);
            }
            for (name, batch) in proposal.named_output {
                let (rows, rows_of) = named_output.entry(name).or_default();
                rows_of.extend(std::iter::repeat_n(index, batch.num_rows()));
                rows.push(batch);
            }
            if let Some(state) = proposal.state {
                states.push(state);
                states_of.push(index);
                state_by_key.insert(activation.key, state);
            }
            let timers = proposal.timers.into_iter();
            changes
                .timers
                .extend(timers.map(|(name, operation)| TimerChange {
                    activation: index,
                    name: name.into(),
                    operation,
                }));
            changes
                .errors
                .extend(proposal.error.map(|message| RecordError {
                    activation: index,
                    message: message.into(),
                }));
        }
        if let Some(first) = output.first() {
            let rows = concat_batches(&first.schema(), &output).unwrap();
            changes.output = Some(ActivationRows::new(rows, output_of));
        }
        for (name, (rows, rows_of)) in named_output {
            let rows = concat_batches(&rows[0].schema(), &rows).unwrap();
            changes.named_outputs.push(NamedOutputRows {
                name: name.into(),
                rows: ActivationRows::new(rows, rows_of),
            });
        }
        let state = match call {
            ProcessCall::Rows(call) => &call.state,
            ProcessCall::Timers(call) => &call.state,
        };
        let states: Vec<_> = vec![Arc::new(Int64Array::from(states)) as _];
        let states = RecordBatch::try_new(state.schema(), states).unwrap();
        changes.state = Some(ActivationRows::new(states, states_of));
        Ok(changes)
    }
}
