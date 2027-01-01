//! State and timers of the keys that an operator holds.

use std::sync::Arc;

use arrow::array::{new_null_array, RecordBatch};
use arrow::row::{RowConverter, RowParser, Rows, SortField};
use arrow_schema::{ArrowError, SchemaRef};
use rustc_hash::FxHashMap;

use super::expiry::KeyExpiry;
use super::timers::KeyTimers;
use super::waiting_rows::VnodeWaitingRows;
use crate::error::DbError;

/// Map entries of a key, and its share of the columns that a checkpoint frame holds.
pub(super) const KEY_CHARGE: usize = 96;
pub(super) const TIMER_CHARGE: usize = 96;
/// The entry of a key in the index of a function whose state expires.
pub(super) const EXPIRY_CHARGE: usize = 64;

/// Everything that the engine keeps for one key.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct KeyState {
    /// The state columns in Arrow's row format, or empty for a key without state.
    pub(super) value: Vec<u8>,
    pub(super) timers: KeyTimers,
    /// Set when the function's state expires, unless no row or watermark has said yet from when.
    pub(super) expiry: Option<KeyExpiry>,
}

impl KeyState {
    pub(super) fn is_empty(&self) -> bool {
        self.value.is_empty() && self.timers.is_empty()
    }

    pub(super) fn replace_value(&mut self, value: &[u8]) {
        if self.value.len() == value.len() {
            self.value.copy_from_slice(value);
        } else {
            // A new allocation, because the state budget counts lengths and not capacities.
            self.value = value.to_vec();
        }
    }
}

/// What the operator keeps for the keys of one vnode.
#[derive(Debug, Default)]
pub(super) struct VnodeKeys {
    pub(super) state: FxHashMap<Vec<u8>, KeyState>,
    pub(super) waiting: VnodeWaitingRows,
    /// The watermark that the keys had reached before a move after which their node continues from a
    /// lower one.
    pub(super) watermark_us: Option<i64>,
}

impl VnodeKeys {
    pub(super) fn is_empty(&self) -> bool {
        self.state.is_empty() && self.waiting.is_empty()
    }
}

/// Converts between columns and the rows that the operator keeps for each key, which are in Arrow's
/// row format.
pub(super) struct RowCodec {
    schema: SchemaRef,
    converter: RowConverter,
    parser: RowParser,
    null_row: Vec<u8>,
}

impl RowCodec {
    pub(super) fn new(schema: SchemaRef) -> Result<Self, DbError> {
        let unsupported =
            |error: ArrowError| DbError::Unsupported(format!("process schema: {error}"));
        let fields = schema
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields).map_err(unsupported)?;
        let nulls = schema
            .fields()
            .iter()
            .map(|field| new_null_array(field.data_type(), 1))
            .collect::<Vec<_>>();
        let null_row = converter
            .convert_columns(&nulls)
            .map_err(unsupported)?
            .row(0)
            .data()
            .to_vec();
        Ok(Self {
            schema,
            parser: converter.parser(),
            converter,
            null_row,
        })
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// One row for each value; nulls for an empty one.
    pub(super) fn columns<'a>(
        &self,
        values: impl Iterator<Item = &'a [u8]>,
    ) -> Result<RecordBatch, ArrowError> {
        let rows = values.map(|value| {
            self.parser.parse(if value.is_empty() {
                &self.null_row
            } else {
                value
            })
        });
        let columns = self.converter.convert_rows(rows)?;
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }

    pub(super) fn encode(&self, rows: &RecordBatch) -> Result<Rows, ArrowError> {
        self.converter.convert_columns(rows.columns())
    }

    /// The value to keep for an encoded row of state: empty when every column is null.
    pub(super) fn value<'a>(&self, row: &'a [u8]) -> &'a [u8] {
        if row == self.null_row {
            &[]
        } else {
            row
        }
    }
}

/// What a key counts against the state budget.
pub(super) fn charged_bytes(key: &[u8], value: &[u8], timers: &KeyTimers, expires: bool) -> usize {
    if value.is_empty() && timers.is_empty() {
        return 0;
    }
    let expiry = if expires {
        EXPIRY_CHARGE + key.len()
    } else {
        0
    };
    KEY_CHARGE
        + key.len()
        + value.len()
        + expiry
        + timers
            .keys()
            .map(|name| TIMER_CHARGE + name.len())
            .sum::<usize>()
}
