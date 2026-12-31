//! The columnar contract of one handler call.

use arrow::array::{RecordBatch, StringArray, TimestampMicrosecondArray};

use crate::error::DbError;

/// Input of one handler call. An *activation* is one input row or one timer that fired, named by its
/// position in the call.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)] // One value for each call, which handlers borrow.
pub enum ProcessCall {
    /// Input rows.
    Rows(KeyedRows),
    /// Timers that fired.
    Timers(DueTimers),
}

/// Input rows of many keys, and of one key more than once. The rows of a key are in arrival order.
#[derive(Clone, Debug)]
pub struct KeyedRows {
    /// Rows with the descriptor's input schema.
    pub rows: RecordBatch,
    /// For each input row, the row of its key in `state`.
    pub key_indices: Vec<u32>,
    /// The state of each key before the call, with the columns of the descriptor's state schema. All
    /// columns are null for a key without state.
    pub state: RecordBatch,
    /// The host's wall clock in UTC microseconds, for a function with processing-time timers. A
    /// replay has another one.
    pub processing_time_us: Option<i64>,
}

/// Timers of one clock that fired, at most one of each key. Row `i` of `state` belongs to timer `i`.
#[derive(Clone, Debug)]
pub struct DueTimers {
    /// Key of each timer.
    pub keys: StringArray,
    /// Declared name of each timer.
    pub names: StringArray,
    /// UTC time that each timer was set to, on its own clock.
    pub times: TimestampMicrosecondArray,
    /// The state of each key before the call, as in [`KeyedRows::state`].
    pub state: RecordBatch,
    /// As in [`KeyedRows::processing_time_us`].
    pub processing_time_us: Option<i64>,
    /// The watermark if these are processing-time timers, and `None` for event-time timers.
    pub watermark_us: Option<i64>,
}

impl DueTimers {
    /// The event time of each timer, which its output may not precede: its own time, or the watermark
    /// for a processing-time timer.
    #[must_use]
    pub fn event_times(&self) -> TimestampMicrosecondArray {
        match self.watermark_us {
            Some(watermark_us) => vec![watermark_us; self.times.len()].into(),
            None => self.times.clone(),
        }
    }
}

/// What a handler proposes for one call. The engine applies all of it, or nothing when any part is
/// invalid. Every list is in ascending order of activations.
#[derive(Clone, Debug, Default)]
pub struct ProcessChanges {
    /// Rows with the descriptor's output schema. A row may not be older than its activation.
    pub output: Option<ActivationRows>,
    /// Rows for the descriptor's named outputs, at most one entry for each. The rules of `output`
    /// hold for them too.
    pub named_outputs: Vec<NamedOutputRows>,
    /// The new state of an activation's key, at most one row for each activation. It replaces every
    /// state column; a row of nulls clears the state. The handler carries the state from one row of
    /// a key to the next itself, so only the last row of a key counts.
    pub state: Option<ActivationRows>,
    /// Timers to set or cancel. They belong to the activation's key.
    pub timers: Vec<TimerChange>,
    /// Activations that the handler could not process, which the function's
    /// [`RecordErrorPolicy`](super::RecordErrorPolicy) decides on. Nothing else may be proposed for
    /// them.
    pub errors: Vec<RecordError>,
}

/// Rows for one of the descriptor's named outputs.
#[derive(Clone, Debug)]
pub struct NamedOutputRows {
    /// Name of the output.
    pub name: String,
    /// Rows with the output's schema.
    pub rows: ActivationRows,
}

/// Rows that belong to activations of one call.
#[derive(Clone, Debug)]
pub struct ActivationRows {
    /// The rows, with the schema of an output or of the state.
    pub rows: RecordBatch,
    /// The activation of each row, in ascending order. `None` when row `i` belongs to activation `i`.
    pub activations: Option<Vec<u32>>,
}

impl ActivationRows {
    /// One row for each activation, in order.
    #[must_use]
    pub fn one_each(rows: RecordBatch) -> Self {
        Self {
            rows,
            activations: None,
        }
    }

    /// Any number of rows for each activation: row `i` belongs to `activations[i]`.
    #[must_use]
    pub fn new(rows: RecordBatch, activations: Vec<u32>) -> Self {
        Self {
            rows,
            activations: Some(activations),
        }
    }

    pub(super) fn activation_of(&self, row: usize) -> usize {
        self.activations
            .as_ref()
            .map_or(row, |activations| activations[row] as usize)
    }
}

impl ProcessChanges {
    /// Check every position that a handler returned, so that the engine can index with them.
    pub(super) fn check_activations(&self, activation_count: usize) -> Result<(), DbError> {
        let main = self.output.iter().map(|rows| ("output", rows, true));
        let named = self.named_outputs.iter();
        let named = named.map(|output| (output.name.as_str(), &output.rows, true));
        let state = self.state.iter().map(|rows| ("state", rows, false));
        for (what, rows, is_repeatable) in main.chain(named).chain(state) {
            let row_count = rows.rows.num_rows();
            let activations = rows.activations.as_ref();
            let expected_count = activations.map_or(activation_count, Vec::len);
            if expected_count != row_count {
                return Err(DbError::InvalidOperation(format!(
                    "process function returned {row_count} {what} rows for {expected_count} \
                     activations"
                )));
            }
            let activations = activations.into_iter().flatten().copied();
            check_positions(what, activations, activation_count, is_repeatable)?;
        }
        let timers = self.timers.iter().map(|change| change.activation);
        check_positions("timers", timers, activation_count, true)?;
        let errors = self.errors.iter().map(|error| error.activation);
        check_positions("record errors", errors, activation_count, false)
    }
}

fn check_positions(
    what: &str,
    activations: impl Iterator<Item = u32>,
    activation_count: usize,
    is_repeatable: bool,
) -> Result<(), DbError> {
    let mut lowest = 0;
    for activation in activations {
        if u64::from(activation) < lowest || activation as usize >= activation_count {
            return Err(DbError::InvalidOperation(format!(
                "process function returned {what} for activation {activation}, which is out of \
                 order, repeated or not one of the call's {activation_count}"
            )));
        }
        lowest = u64::from(activation) + u64::from(!is_repeatable);
    }
    Ok(())
}

/// A change to one timer of an activation's key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimerChange {
    /// The activation that proposes the change.
    pub activation: u32,
    /// Declared timer name.
    pub name: String,
    /// What to do with the timer.
    pub operation: TimerOperation,
}

/// What to do with a named timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerOperation {
    /// Set or replace the timer. A timer that fired may set one of its own clock only to a time later
    /// than its own. Any other event time behind the watermark becomes the watermark.
    Set {
        /// UTC firing time in microseconds, on the timer's clock.
        at_us: i64,
    },
    /// Cancel the timer, if it is set.
    Cancel,
}

/// An activation that the handler could not process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordError {
    /// The activation that failed.
    pub activation: u32,
    /// Why it failed.
    pub message: String,
}
