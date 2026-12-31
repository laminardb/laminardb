//! The output that takes the records which a function did not apply.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, RecordBatch, StringArray, UInt32Array,
};
use arrow::compute::{concat_batches, take, take_record_batch};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;

use super::{canonical_fields, ProcessCall, ProcessFunctionDescriptor, RecordError};
use crate::error::DbError;
use crate::operator::capability::{OperatorCapability, OperatorImplementation};
use crate::operator_graph::{GraphOperator, OperatorCheckpoint};

/// Name of the output that takes the records of
/// [`RecordErrorPolicy::DeadLetter`](super::RecordErrorPolicy::DeadLetter) and
/// [`LateRowPolicy::DeadLetter`](super::LateRowPolicy::DeadLetter).
///
/// Its rows have the input columns, of which only the key and the event time are never null, and
/// - `dead_letter_reason`: `late_row`, `row_error` or `timer_error`;
/// - `dead_letter_error`: the handler's message, or null for a late row;
/// - `dead_letter_timer`: the name of the timer, or null for a row.
///
/// A timer has its key and, as the event time, the time that it was set to, or the watermark for a
/// processing-time timer. The rows are not in event-time order.
pub const DEAD_LETTER_OUTPUT: &str = "dead_letter";

const REASON: &str = "dead_letter_reason";
const ERROR: &str = "dead_letter_error";
const TIMER: &str = "dead_letter_timer";
const LETTER_COLUMNS: [&str; 3] = [REASON, ERROR, TIMER];
/// A handler may put a whole record into its message.
const MAX_MESSAGE_BYTES: usize = 512;

pub(super) fn schema(descriptor: &ProcessFunctionDescriptor) -> SchemaRef {
    let is_required = |field: &Field| {
        *field.name() == descriptor.event_time_column
            || descriptor.key_columns.contains(field.name())
    };
    let input = descriptor.input_schema.fields().iter();
    let mut fields = input
        .map(|field| {
            let is_nullable = !is_required(field);
            Arc::new(field.as_ref().clone().with_nullable(is_nullable))
        })
        .collect::<Vec<_>>();
    fields.extend([
        Arc::new(Field::new(REASON, DataType::Utf8, false)),
        Arc::new(Field::new(ERROR, DataType::Utf8, true)),
        Arc::new(Field::new(TIMER, DataType::Utf8, true)),
    ]);
    Arc::new(Schema::new(fields))
}

pub(super) fn validate(descriptor: &ProcessFunctionDescriptor) -> Result<(), DbError> {
    let has_column = |name: &&str| descriptor.input_schema.index_of(name).is_ok();
    if let Some(name) = LETTER_COLUMNS.into_iter().find(has_column) {
        return Err(DbError::InvalidOperation(format!(
            "input column '{name}' has the name of a dead-letter column"
        )));
    }
    canonical_fields(&schema(descriptor)).map(|_| ())
}

/// The message of a record error, cut to a bounded length.
pub(super) fn bounded_message(error: &RecordError) -> &str {
    &error.message[..error.message.floor_char_boundary(MAX_MESSAGE_BYTES)]
}

/// Makes the dead letters of one function.
pub(crate) struct DeadLetters {
    schema: SchemaRef,
    key_index: usize,
    time_index: usize,
}

impl DeadLetters {
    pub(crate) fn of_function(descriptor: &ProcessFunctionDescriptor) -> Result<Self, DbError> {
        let index_of = |name: &str| {
            let index = descriptor.input_schema.index_of(name);
            index.map_err(|error| letter_error(&error))
        };
        let [key] = &descriptor.key_columns[..] else {
            return Err(DbError::InvalidOperation(
                "dead letters require one key column".into(),
            ));
        };
        Ok(Self {
            schema: schema(descriptor),
            key_index: index_of(key)?,
            time_index: index_of(&descriptor.event_time_column)?,
        })
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(super) fn of_late_rows(&self, rows: &RecordBatch) -> Result<RecordBatch, DbError> {
        let count = rows.num_rows();
        let columns = rows.columns().to_vec();
        self.letters(
            columns,
            "late_row",
            StringArray::new_null(count),
            StringArray::new_null(count),
        )
    }

    /// The records of a call that its handler reported errors for, whose activations were checked.
    pub(super) fn of_errors(
        &self,
        call: &ProcessCall,
        errors: &[RecordError],
    ) -> Result<RecordBatch, DbError> {
        let failed = UInt32Array::from_iter_values(errors.iter().map(|error| error.activation));
        let messages = StringArray::from_iter_values(errors.iter().map(bounded_message));
        match call {
            ProcessCall::Rows(call) => {
                let rows = take_record_batch(&call.rows, &failed).map_err(|e| letter_error(&e))?;
                self.letters(
                    rows.columns().to_vec(),
                    "row_error",
                    messages,
                    StringArray::new_null(errors.len()),
                )
            }
            ProcessCall::Timers(call) => {
                let take = |column: &dyn Array| {
                    take(column, &failed, None).map_err(|error| letter_error(&error))
                };
                let columns = self.timer_columns(&take(&call.keys)?, &take(&call.event_times())?);
                self.letters(
                    columns,
                    "timer_error",
                    messages,
                    take(&call.names)?.as_string().clone(),
                )
            }
        }
    }

    /// The input columns of timers, which only have a key and a time.
    fn timer_columns(&self, keys: &ArrayRef, times: &ArrayRef) -> Vec<ArrayRef> {
        let input = &self.schema.fields()[..self.schema.fields().len() - LETTER_COLUMNS.len()];
        input
            .iter()
            .enumerate()
            .map(|(index, field)| match index {
                _ if index == self.key_index => Arc::clone(keys),
                _ if index == self.time_index => Arc::clone(times),
                _ => new_null_array(field.data_type(), keys.len()),
            })
            .collect()
    }

    fn letters(
        &self,
        mut columns: Vec<ArrayRef>,
        reason: &str,
        messages: StringArray,
        timers: StringArray,
    ) -> Result<RecordBatch, DbError> {
        columns.extend([
            Arc::new(StringArray::new_repeated(reason, messages.len())) as ArrayRef,
            Arc::new(messages),
            Arc::new(timers),
        ]);
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|e| letter_error(&e))
    }
}

fn letter_error(error: &ArrowError) -> DbError {
    DbError::PipelineTerminal(format!("process function dead letters: {error}"))
}

/// Publishes the dead letters that the function writes, and those of the rows that its source finds
/// late, which never reach the function.
pub(crate) struct DeadLetterOperator {
    letters: DeadLetters,
}

impl DeadLetterOperator {
    /// The input port of rows that the source found late.
    pub(crate) const LATE_ROWS_PORT: u8 = 1;

    pub(crate) fn new(letters: DeadLetters) -> Self {
        Self { letters }
    }
}

#[async_trait]
impl GraphOperator for DeadLetterOperator {
    fn cluster_capability(&self) -> OperatorCapability {
        OperatorCapability::fixed(OperatorImplementation::DeadLetter)
    }

    async fn process(
        &mut self,
        inputs: &[Vec<RecordBatch>],
        _watermarks: &[i64],
    ) -> Result<Vec<RecordBatch>, DbError> {
        let [letters, late_rows] = inputs else {
            return Err(DbError::InvalidOperation(
                "dead letters require the function's output and its source's late rows".into(),
            ));
        };
        let mut letters = letters.clone();
        let late = late_rows.iter().map(|rows| self.letters.of_late_rows(rows));
        let late = late.collect::<Result<Vec<_>, _>>()?;
        if !late.is_empty() {
            // A sink may wait for its broker per batch, and each source batch can have late rows.
            let merged = concat_batches(self.letters.schema(), &late);
            letters.push(merged.map_err(|error| letter_error(&error))?);
        }
        Ok(letters)
    }

    fn checkpoint(&mut self) -> Result<Option<OperatorCheckpoint>, DbError> {
        Ok(None)
    }
}
