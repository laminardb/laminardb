//! Checkpoint encoding of one vnode's keyed state.

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, Int64Array, ListArray, RecordBatch, StringArray,
    StringBuilder, StructArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{ArrowNativeType, Int64Type};
use arrow::row::Rows;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use laminar_core::serialization::{
    deserialize_batch_stream, serialize_batches_stream_bounded, BoundedBytesWriter,
};
use laminar_core::state::PartitionKeyCodecV1;

use super::keyed_state::{KeyState, RowCodec, VnodeKeys, KEY_CHARGE};
use super::timers::{KeyTimers, SetTimer, TimerClock};
use super::waiting_rows::{VnodeWaitingRows, WaitingRow};
use super::NO_STATE;
use crate::error::DbError;
use crate::process_function::schema::null_row_bytes;
use crate::process_function::{OPTIONAL_PARTS_CODEC_VERSION, STATE_CODEC_VERSION};

/// What a frame can hold besides its keys: the envelope, the Arrow schema with up to 64 KiB of names
/// from the manifest, and the padding of up to 256 state columns and as many input columns.
const FRAME_OVERHEAD_BYTES: usize = 512 * 1_024;

/// Arrow addresses the text of one column with signed 32-bit offsets.
const MAX_COLUMN_TEXT_BYTES: usize = i32::MAX as usize;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct VnodeFrame {
    codec: u32,
    vnode: u32,
    /// One Arrow IPC batch in encoded-key order, or empty when the vnode has neither keys nor a watermark
    /// above the operator's.
    keys_ipc: Vec<u8>,
}

/// What a frame holds.
#[derive(Default)]
pub(super) struct DecodedKeys {
    /// Every key in frame order, also one that has only waiting rows.
    pub(super) keys: Vec<DecodedKey>,
    pub(super) waiting: VnodeWaitingRows,
    /// The watermark of the keys, if it was above the operator's.
    pub(super) watermark_us: Option<i64>,
}

pub(super) struct DecodedKey {
    pub(super) key: Vec<u8>,
    pub(super) state: KeyState,
    /// Event time of the key's latest row, if the function's state expired when it was saved.
    pub(super) latest_row_us: Option<i64>,
}

const WAITING_ROWS: &str = "waiting_rows";
const LATEST_ROW: &str = "latest_row_us";
const PROCESSING_TIME_TIMERS: &str = "processing_time_timers";
/// Metadata of the Arrow schema, because a vnode without keys can have one too.
const KEY_WATERMARK: &str = "watermark_us";

static TIMER_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("at_us", DataType::Int64, false),
    ])
});

fn timer_item() -> Arc<Field> {
    Arc::new(Field::new(
        "timer",
        DataType::Struct(TIMER_FIELDS.clone()),
        false,
    ))
}

fn waiting_row_fields(input_schema: &Schema) -> Fields {
    let columns = DataType::Struct(input_schema.fields().clone());
    Fields::from(vec![
        Field::new("behind_us", DataType::Int64, false),
        Field::new("columns", columns, false),
    ])
}

fn waiting_row_item(input_schema: &Schema) -> Arc<Field> {
    let row = DataType::Struct(waiting_row_fields(input_schema));
    Arc::new(Field::new("waiting_row", row, false))
}

/// Columns of every frame: a key, its state columns as one struct, and its event-time timers.
pub(super) fn frame_schema(state_schema: &Schema) -> SchemaRef {
    let state = DataType::Struct(state_schema.fields().clone());
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("state", state, false),
        Field::new("timers", DataType::List(timer_item()), false),
    ]))
}

/// Converts between the keys of one vnode and the bytes of its frame.
pub(super) struct VnodeFrameCodec<'a> {
    pub(super) keys: &'a PartitionKeyCodecV1,
    pub(super) state: &'a RowCodec,
    pub(super) input: &'a RowCodec,
    pub(super) schema: &'a SchemaRef,
    /// The operator's watermark. A frame holds that of its keys only above it.
    pub(super) watermark_us: i64,
    /// Whether the function has a `state_ttl`, so that a frame holds the latest row of each key.
    pub(super) state_expires: bool,
    pub(super) has_processing_timers: bool,
}

impl VnodeFrameCodec<'_> {
    pub(super) fn encode(
        &self,
        vnode: u32,
        keys: &VnodeKeys,
        max_bytes: usize,
    ) -> Result<Vec<u8>, DbError> {
        let budget_error = |error: &dyn std::fmt::Display| {
            DbError::Checkpoint(format!("process vnode capture budget exceeded: {error}"))
        };
        let mut frame = VnodeFrame {
            codec: STATE_CODEC_VERSION,
            vnode,
            keys_ipc: Vec::new(),
        };
        let keys_ahead_us = keys.watermark_us.filter(|us| *us > self.watermark_us);
        if !keys.is_empty() || keys_ahead_us.is_some() {
            let mut batch = self
                .keys_batch(keys)
                .map_err(|error| DbError::Checkpoint(format!("process vnode: {error}")))?;
            if let Some(us) = keys_ahead_us {
                let metadata = batch.schema_metadata_mut();
                metadata.insert(KEY_WATERMARK.into(), us.to_string());
            }
            if batch.num_columns() > self.schema.fields().len() || keys_ahead_us.is_some() {
                frame.codec = OPTIONAL_PARTS_CODEC_VERSION;
            }
            frame.keys_ipc =
                serialize_batches_stream_bounded(batch.schema_ref(), [&batch], max_bytes)
                    .map_err(|error| budget_error(&error))?;
        }
        let writer = rkyv::ser::writer::IoWriter::new(BoundedBytesWriter::new(max_bytes));
        rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&frame, writer)
            .map(|writer| writer.into_inner().into_vec())
            .map_err(|error| budget_error(&error))
    }

    /// The columns of a frame that has these optional ones.
    fn schema_with<'n>(
        &self,
        optional: impl IntoIterator<Item = &'n str>,
    ) -> Result<SchemaRef, ArrowError> {
        let mut fields = self.schema.fields().to_vec();
        for name in optional {
            let field = match name {
                WAITING_ROWS => {
                    let rows = DataType::List(waiting_row_item(self.input.schema()));
                    Field::new(name, rows, false)
                }
                LATEST_ROW => Field::new(name, DataType::Int64, true),
                PROCESSING_TIME_TIMERS => Field::new(name, DataType::List(timer_item()), false),
                _ => {
                    return Err(ArrowError::SchemaError(format!(
                        "the frame has the unknown column '{name}'"
                    )))
                }
            };
            fields.push(Arc::new(field));
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    fn keys_batch(&self, keys: &VnodeKeys) -> Result<RecordBatch, ArrowError> {
        let VnodeKeys { state, waiting, .. } = keys;
        let mut entries = state.iter().collect::<Vec<_>>();
        let without_state = waiting.keys().filter(|key| !state.contains_key(*key));
        entries.extend(without_state.map(|key| (key, &NO_STATE)));
        entries.sort_unstable_by(|left, right| left.0.cmp(right.0));

        // An encoded key is never shorter than its text.
        column_bytes(entries.iter().map(|(key, _)| key.len()))?;
        column_bytes(entries.iter().map(|(_, state)| state.value.len()))?;
        let mut columns = self
            .keys
            .decode_columns(entries.iter().map(|(key, _)| key.as_slice()))?;
        let state = self
            .state
            .columns(entries.iter().map(|(_, state)| state.value.as_slice()))?;
        columns.push(Arc::new(StructArray::from(state)));
        let timers = entries.iter().map(|(_, state)| &state.timers);
        columns.push(Arc::new(timers_column(
            timers.clone(),
            TimerClock::EventTime,
        )?));

        let mut optional = Vec::new();
        if !waiting.is_empty() {
            let waiting = entries.iter().map(|(key, _)| waiting.get(*key));
            let waiting = waiting.collect::<Vec<_>>();
            optional.push(WAITING_ROWS);
            columns.push(Arc::new(self.waiting_rows_column(&waiting)?));
        }
        if self.state_expires {
            let latest_rows = entries
                .iter()
                .map(|(_, state)| state.expiry.map(|expiry| expiry.latest_row_us));
            optional.push(LATEST_ROW);
            columns.push(Arc::new(latest_rows.collect::<Int64Array>()));
        }
        if self.has_processing_timers {
            optional.push(PROCESSING_TIME_TIMERS);
            columns.push(Arc::new(timers_column(timers, TimerClock::ProcessingTime)?));
        }
        if optional.is_empty() {
            return RecordBatch::try_new(Arc::clone(self.schema), columns);
        }
        RecordBatch::try_new(self.schema_with(optional)?, columns)
    }

    fn waiting_rows_column(
        &self,
        keys: &[Option<&VecDeque<WaitingRow>>],
    ) -> Result<ListArray, ArrowError> {
        let rows = keys.iter().copied().flatten().flatten();
        column_bytes(rows.clone().map(|row| row.columns.len()))?;
        let behind_us = Int64Array::from_iter_values(rows.clone().map(|row| row.behind_us));
        let columns = self.input.columns(rows.map(|row| row.columns.as_slice()))?;
        let rows = StructArray::try_new(
            waiting_row_fields(self.input.schema()),
            vec![Arc::new(behind_us), Arc::new(StructArray::from(columns))],
            None,
        )?;
        ListArray::try_new(
            waiting_row_item(self.input.schema()),
            OffsetBuffer::from_lengths(keys.iter().map(|rows| rows.map_or(0, VecDeque::len))),
            Arc::new(rows),
            None,
        )
    }

    /// `max_bytes` is the state budget that the keys and their waiting rows still have to fit in.
    pub(super) fn decode(
        &self,
        vnode: u32,
        bytes: &[u8],
        max_bytes: usize,
    ) -> Result<DecodedKeys, DbError> {
        // Keys and rows are charged more than their encoding, but for the nulls in a key's state.
        let nulls = (max_bytes / KEY_CHARGE).saturating_mul(null_row_bytes(self.state.schema()));
        let max_bytes = max_bytes
            .saturating_add(nulls)
            .saturating_add(FRAME_OVERHEAD_BYTES);
        if bytes.len() > max_bytes {
            return Err(DbError::Checkpoint(
                "process vnode frame exceeds state budget".into(),
            ));
        }
        let decode_error = |error: &dyn std::fmt::Display| {
            DbError::Checkpoint(format!("decode process vnode: {error}"))
        };
        let frame = crate::operator::with_aligned_checkpoint_bytes(bytes, |bytes| {
            rkyv::from_bytes::<VnodeFrame, rkyv::rancor::Error>(bytes)
                .map_err(|error| decode_error(&error))
        })?;
        if !matches!(
            frame.codec,
            STATE_CODEC_VERSION | OPTIONAL_PARTS_CODEC_VERSION
        ) {
            let codec = frame.codec;
            return Err(decode_error(&format!("unknown state codec {codec}")));
        }
        if frame.vnode != vnode {
            return Err(decode_error(&format!(
                "the frame is of vnode {}",
                frame.vnode
            )));
        }
        if frame.keys_ipc.is_empty() {
            return Ok(DecodedKeys::default());
        }
        let mut batch =
            deserialize_batch_stream(&frame.keys_ipc).map_err(|error| decode_error(&error))?;
        let watermark_us = batch.schema_metadata_mut().remove(KEY_WATERMARK);
        let watermark_us = watermark_us
            .map(|us| us.parse::<i64>())
            .transpose()
            .map_err(|error| decode_error(&error))?;
        let schema = if frame.codec == STATE_CODEC_VERSION {
            Arc::clone(self.schema)
        } else {
            let names = batch.schema_ref().fields().iter().map(|field| field.name());
            let optional = names.skip(self.schema.fields().len());
            self.schema_with(optional.map(String::as_str))
                .map_err(|error| decode_error(&error))?
        };
        let batch = if *batch.schema_ref() == schema {
            batch
        } else {
            self.with_added_state_columns(&batch, schema)
                .map_err(|error| decode_error(&error))?
        };
        Ok(DecodedKeys {
            watermark_us,
            ..self.keys_from_batch(&batch)?
        })
    }

    /// The keys of a frame from before a state column was added, with nulls in that column.
    fn with_added_state_columns(
        &self,
        batch: &RecordBatch,
        schema: SchemaRef,
    ) -> Result<RecordBatch, ArrowError> {
        let declared = self.state.schema().fields();
        let state = batch
            .column_by_name("state")
            .and_then(|column| column.as_struct_opt())
            .ok_or_else(|| ArrowError::SchemaError("the frame has no state columns".into()))?;
        let mut stored = state.fields().iter().enumerate();
        let misplaced = stored.find(|(index, column)| declared.get(*index) != Some(*column));
        if let Some((_, column)) = misplaced {
            return Err(ArrowError::SchemaError(format!(
                "the checkpoint holds the state column '{}' of type {}, which this version of the \
                 function does not have in that place; a new version can add columns at the end, \
                 but not remove, change or move them",
                column.name(),
                column.data_type()
            )));
        }
        let added = declared[state.num_columns()..]
            .iter()
            .map(|field| new_null_array(field.data_type(), batch.num_rows()));
        let state = state.columns().iter().cloned().chain(added).collect();
        let mut columns = batch.columns().to_vec();
        columns[1] = Arc::new(StructArray::try_new(declared.clone(), state, None)?);
        RecordBatch::try_new(schema, columns)
    }

    fn keys_from_batch(&self, batch: &RecordBatch) -> Result<DecodedKeys, DbError> {
        let encode_error = |error: ArrowError| {
            DbError::Checkpoint(format!("encode restored process state: {error}"))
        };
        let keys = self
            .keys
            .encode_columns(&batch.columns()[..1])
            .map_err(encode_error)?;
        let values = self
            .state
            .encode(&RecordBatch::from(batch.column(1).as_struct()))
            .map_err(encode_error)?;
        let by_event_time = StoredTimers::new(TimerClock::EventTime, batch.column(2));
        let by_processing_time = batch
            .column_by_name(PROCESSING_TIME_TIMERS)
            .map(|column| StoredTimers::new(TimerClock::ProcessingTime, column));
        let latest_rows = batch.column_by_name(LATEST_ROW);
        let latest_rows = latest_rows.map(AsArray::as_primitive::<Int64Type>);
        let mut decoded = Vec::with_capacity(batch.num_rows());
        for (row, (key, value)) in keys.iter().zip(&values).enumerate() {
            let mut timers = KeyTimers::new();
            for stored in std::iter::once(&by_event_time).chain(&by_processing_time) {
                stored.add_to(&mut timers, row)?;
            }
            decoded.push(DecodedKey {
                key: key.data().to_vec(),
                state: KeyState {
                    value: self.state.value(value.data()).to_vec(),
                    timers,
                    expiry: None,
                },
                latest_row_us: latest_rows
                    .filter(|column| column.is_valid(row))
                    .map(|column| column.value(row)),
            });
        }
        let waiting = match batch.column_by_name(WAITING_ROWS) {
            Some(column) => self
                .waiting_rows(&keys, column.as_list())
                .map_err(encode_error)?,
            None => VnodeWaitingRows::new(),
        };
        Ok(DecodedKeys {
            keys: decoded,
            waiting,
            watermark_us: None,
        })
    }

    fn waiting_rows(
        &self,
        keys: &Rows,
        column: &ListArray,
    ) -> Result<VnodeWaitingRows, ArrowError> {
        let rows = column.values().as_struct();
        let behind_us = rows.column(0).as_primitive::<Int64Type>();
        let columns = self
            .input
            .encode(&RecordBatch::from(rows.column(1).as_struct()))?;
        let row = |index| WaitingRow {
            behind_us: behind_us.value(index),
            columns: columns.row(index).data().to_vec(),
        };
        Ok(keys
            .iter()
            .zip(column.value_offsets().windows(2))
            .filter(|(_, range)| range[0] != range[1])
            .map(|(key, range)| {
                let rows = (range[0].as_usize()..range[1].as_usize()).map(row);
                (key.data().to_vec(), rows.collect())
            })
            .collect())
    }
}

/// The bytes of a column whose values have these lengths.
fn column_bytes(lengths: impl Iterator<Item = usize>) -> Result<usize, ArrowError> {
    let bytes = lengths.sum();
    if bytes > MAX_COLUMN_TEXT_BYTES {
        return Err(ArrowError::InvalidArgumentError(
            "one vnode holds more than 2 GiB in a column".into(),
        ));
    }
    Ok(bytes)
}

/// The timers of each key that wait for `clock`.
fn timers_column<'a>(
    keys: impl ExactSizeIterator<Item = &'a KeyTimers> + Clone,
    clock: TimerClock,
) -> Result<ListArray, ArrowError> {
    let of_clock = |timers: &'a KeyTimers| timers.iter().filter(move |(_, set)| set.clock == clock);
    let names = keys.clone().flat_map(of_clock).map(|(name, _)| name.len());
    let mut names = StringBuilder::with_capacity(keys.len(), column_bytes(names)?);
    let mut firing_times = Vec::with_capacity(keys.len());
    let mut lengths = Vec::with_capacity(keys.len());
    for timers in keys {
        let of_earlier_keys = firing_times.len();
        for (name, set) in of_clock(timers) {
            names.append_value(name);
            firing_times.push(set.at_us);
        }
        lengths.push(firing_times.len() - of_earlier_keys);
    }
    let timers = StructArray::try_new(
        TIMER_FIELDS.clone(),
        vec![
            Arc::new(names.finish()),
            Arc::new(Int64Array::from(firing_times)),
        ],
        None,
    )?;
    ListArray::try_new(
        timer_item(),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(timers),
        None,
    )
}

/// The timers of one clock in a frame, by the row of their key.
struct StoredTimers<'a> {
    clock: TimerClock,
    offsets: &'a [i32],
    names: &'a StringArray,
    firing_times: &'a [i64],
}

impl<'a> StoredTimers<'a> {
    fn new(clock: TimerClock, column: &'a ArrayRef) -> Self {
        let column = column.as_list::<i32>();
        let timers = column.values().as_struct();
        Self {
            clock,
            offsets: column.value_offsets(),
            names: timers.column(0).as_string(),
            firing_times: timers.column(1).as_primitive::<Int64Type>().values(),
        }
    }

    fn add_to(&self, timers: &mut KeyTimers, row: usize) -> Result<(), DbError> {
        for timer in self.offsets[row].as_usize()..self.offsets[row + 1].as_usize() {
            let set = SetTimer {
                clock: self.clock,
                at_us: self.firing_times[timer],
            };
            let name = self.names.value(timer);
            if timers.insert(name.to_string(), set).is_some() {
                return Err(DbError::Checkpoint(format!(
                    "process vnode frame repeats timer '{name}' of one key"
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rustc_hash::FxHashMap;

    use super::super::expiry::KeyExpiry;
    use super::super::keyed_state::charged_bytes;
    use super::*;

    /// A frame of [`recorded_state`] in vnode 3 that 0.47.0 wrote.
    const FRAME_0_47_0: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/process_state/vnode-frame-0.47.0.bin"
    ));

    /// A codec for text keys.
    struct Fixture {
        keys: PartitionKeyCodecV1,
        state: RowCodec,
        input: RowCodec,
        schema: SchemaRef,
    }

    /// Key, state columns and timers.
    type KeyRow<'a> = (
        &'a str,
        (Option<i64>, Option<&'a str>),
        &'a [(&'a str, i64)],
    );

    impl Fixture {
        fn new() -> Self {
            Self::with_state_columns(vec![
                Field::new("total", DataType::Int64, true),
                Field::new("label", DataType::Utf8, true),
            ])
        }

        fn with_state_columns(columns: Vec<Field>) -> Self {
            let state_schema = Arc::new(Schema::new(columns));
            Self {
                keys: PartitionKeyCodecV1::try_new([DataType::Utf8]).unwrap(),
                schema: frame_schema(&state_schema),
                state: RowCodec::new(state_schema).unwrap(),
                input: RowCodec::new(Arc::new(Schema::new(vec![
                    Field::new("account", DataType::Utf8, false),
                    Field::new("amount", DataType::Int64, true),
                ])))
                .unwrap(),
            }
        }

        fn codec(&self) -> VnodeFrameCodec<'_> {
            VnodeFrameCodec {
                keys: &self.keys,
                state: &self.state,
                input: &self.input,
                schema: &self.schema,
                watermark_us: i64::MIN,
                state_expires: false,
                has_processing_timers: false,
            }
        }

        /// The next version of the function, with a column more.
        fn with_added_column(&self, column: Field) -> Self {
            let columns = self.state.schema().fields().iter();
            let columns = columns.map(|kept| kept.as_ref().clone());
            Self::with_state_columns(columns.chain([column]).collect())
        }

        fn waiting(&self, rows: &[(&str, &[(i64, Option<i64>)])]) -> VnodeWaitingRows {
            let row = |key: &str, behind_us, amount| {
                let columns: Vec<ArrayRef> = vec![
                    Arc::new(StringArray::from(vec![key])),
                    Arc::new(Int64Array::from(vec![amount])),
                ];
                let row = RecordBatch::try_new(Arc::clone(self.input.schema()), columns).unwrap();
                WaitingRow {
                    behind_us,
                    columns: self.input.encode(&row).unwrap().row(0).data().to_vec(),
                }
            };
            rows.iter()
                .map(|&(key, rows)| {
                    let rows = rows
                        .iter()
                        .map(|&(behind, amount)| row(key, behind, amount));
                    (self.key(key), rows.collect())
                })
                .collect()
        }

        /// The state of keys whose columns are `(total, label)`, those of [`Self::new`].
        fn state(&self, rows: &[KeyRow]) -> FxHashMap<Vec<u8>, KeyState> {
            rows.iter()
                .map(|(key, (total, label), timers)| {
                    let columns: Vec<ArrayRef> = vec![
                        Arc::new(Int64Array::from(vec![*total])),
                        Arc::new(StringArray::from(vec![*label])),
                    ];
                    let value =
                        RecordBatch::try_new(Arc::clone(self.state.schema()), columns).unwrap();
                    let value = self.state.encode(&value).unwrap();
                    let timers = timers
                        .iter()
                        .map(|&(name, at_us)| (name.to_string(), event_timer(at_us)))
                        .collect();
                    let state = KeyState {
                        value: self.state.value(value.row(0).data()).to_vec(),
                        timers,
                        expiry: None,
                    };
                    (self.key(key), state)
                })
                .collect()
        }

        fn key(&self, key: &str) -> Vec<u8> {
            let key: ArrayRef = Arc::new(StringArray::from(vec![key]));
            let keys = self.keys.encode_columns(&[key]).unwrap();
            keys.row(0).data().to_vec()
        }
    }

    fn event_timer(at_us: i64) -> SetTimer {
        SetTimer {
            clock: TimerClock::EventTime,
            at_us,
        }
    }

    fn states(decoded: DecodedKeys) -> FxHashMap<Vec<u8>, KeyState> {
        let keys = decoded.keys.into_iter();
        keys.map(|restored| (restored.key, restored.state))
            .collect()
    }

    fn recorded_state(fixture: &Fixture) -> FxHashMap<Vec<u8>, KeyState> {
        fixture.state(&[
            ("", (Some(i64::MIN), Some("")), &[]),
            ("one null", (None, Some("label")), &[]),
            ("timers only", (None, None), &[("a", -1), ("b", i64::MAX)]),
            ("ключ", (Some(0), None), &[("a", 0)]),
        ])
    }

    fn without_waiting_rows(state: FxHashMap<Vec<u8>, KeyState>) -> VnodeKeys {
        VnodeKeys {
            state,
            ..VnodeKeys::default()
        }
    }

    fn assert_restored_under_its_own_budget(
        fixture: &Fixture,
        state: FxHashMap<Vec<u8>, KeyState>,
    ) {
        let keys = without_waiting_rows(state);
        let budget = keys
            .state
            .iter()
            .map(|(key, state)| charged_bytes(key, &state.value, &state.timers, false))
            .sum();
        let codec = fixture.codec();
        let frame = codec.encode(0, &keys, usize::MAX).unwrap();
        let restored = codec.decode(0, &frame, budget).unwrap();
        assert_eq!(restored.keys.len(), keys.state.len());
    }

    #[test]
    fn a_frame_restores_every_kind_of_state_and_timer() {
        let fixture = Fixture::new();
        let kept = without_waiting_rows(recorded_state(&fixture));
        let codec = fixture.codec();
        let frame = codec.encode(3, &kept, usize::MAX).unwrap();
        let keys = codec.decode(3, &frame, usize::MAX).unwrap();
        assert!(keys.keys.is_sorted_by_key(|restored| &restored.key));
        assert!(keys.waiting.is_empty());
        assert_eq!(states(keys), kept.state);
    }

    #[test]
    fn a_frame_without_waiting_rows_is_the_one_that_0_47_0_wrote() {
        let fixture = Fixture::new();
        let kept = without_waiting_rows(recorded_state(&fixture));
        let codec = fixture.codec();
        let frame = codec.encode(3, &kept, usize::MAX).unwrap();
        // This also pins Arrow's encoding. When an upgrade of Arrow changes that, compare the
        // codec and the decoded batches instead.
        assert_eq!(frame, FRAME_0_47_0);
        let keys = codec.decode(3, FRAME_0_47_0, usize::MAX).unwrap();
        assert_eq!(states(keys), kept.state);
    }

    #[test]
    fn a_frame_restores_the_waiting_rows_of_each_key_in_order() {
        let fixture = Fixture::new();
        let state = fixture.state(&[
            ("b", (Some(1), None), &[("tick", 5)]),
            ("d", (Some(2), None), &[]),
        ]);
        let waiting = fixture.waiting(&[
            ("a", &[(1, Some(1))]),
            ("b", &[(5, Some(2)), (5, None), (6, Some(1))]),
            ("c", &[(i64::MIN, Some(0))]),
        ]);
        let kept = VnodeKeys {
            state,
            waiting,
            watermark_us: None,
        };
        let codec = fixture.codec();
        let frame = codec.encode(3, &kept, usize::MAX).unwrap();
        let keys = codec.decode(3, &frame, usize::MAX).unwrap();
        let names = ["a", "b", "c", "d"].map(|key| fixture.key(key));
        assert!(keys.keys.iter().map(|restored| &restored.key).eq(&names));
        for DecodedKey { key, state, .. } in &keys.keys {
            assert_eq!(state, kept.state.get(key).unwrap_or(&NO_STATE));
        }
        assert_eq!(keys.waiting, kept.waiting);
    }

    #[test]
    fn a_frame_has_only_the_optional_columns_that_it_needs() {
        let fixture = Fixture::new();
        let stored = |frame: &[u8]| {
            let frame = rkyv::from_bytes::<VnodeFrame, rkyv::rancor::Error>(frame).unwrap();
            let batch = deserialize_batch_stream(&frame.keys_ipc).unwrap();
            let schema = batch.schema();
            let names = schema.fields().iter().skip(3).map(|field| field.name());
            (frame.codec, names.cloned().collect::<Vec<_>>())
        };
        for optional in 0..8 {
            let [waits, expires, has_processing_timers] = [1, 2, 4].map(|bit| optional & bit != 0);
            let mut state = recorded_state(&fixture);
            let of_key = state.get_mut(&fixture.key("timers only")).unwrap();
            of_key.expiry = expires.then(|| KeyExpiry::new(-3, 10));
            if has_processing_timers {
                let clock = TimerClock::ProcessingTime;
                let timer = SetTimer { clock, at_us: 9 };
                of_key.timers.insert("aa".into(), timer);
            }
            let waiting = if waits {
                fixture.waiting(&[("no state", &[(5, None)])])
            } else {
                VnodeWaitingRows::new()
            };
            let kept = VnodeKeys {
                state,
                waiting,
                watermark_us: None,
            };
            let codec = VnodeFrameCodec {
                state_expires: expires,
                has_processing_timers,
                ..fixture.codec()
            };
            let frame = codec.encode(3, &kept, usize::MAX).unwrap();
            let columns = [
                (waits, "waiting_rows"),
                (expires, "latest_row_us"),
                (has_processing_timers, "processing_time_timers"),
            ];
            let columns = columns.iter().filter(|column| column.0);
            let columns = Vec::from_iter(columns.map(|column| column.1.to_string()));
            assert_eq!(stored(&frame), (4 + u32::from(optional != 0), columns));

            let keys = codec.decode(3, &frame, usize::MAX).unwrap();
            assert_eq!(keys.waiting, kept.waiting);
            for DecodedKey {
                key,
                state,
                latest_row_us,
            } in &keys.keys
            {
                let kept = kept.state.get(key).unwrap_or(&NO_STATE);
                assert_eq!((&state.value, &state.timers), (&kept.value, &kept.timers));
                let kept_row_us = kept.expiry.map(|expiry| expiry.latest_row_us);
                assert_eq!(*latest_row_us, kept_row_us);
            }
        }
    }

    #[test]
    fn a_frame_has_the_watermark_of_its_keys_only_above_that_of_the_operator() {
        let fixture = Fixture::new();
        for state in [FxHashMap::default(), recorded_state(&fixture)] {
            let kept = VnodeKeys {
                watermark_us: Some(5),
                ..without_waiting_rows(state)
            };
            let codec_at = |watermark_us| VnodeFrameCodec {
                watermark_us,
                ..fixture.codec()
            };
            for (operator_us, saved) in [(4, Some(5)), (5, None)] {
                let codec = codec_at(operator_us);
                let frame = codec.encode(3, &kept, usize::MAX).unwrap();
                let keys = codec.decode(3, &frame, usize::MAX).unwrap();
                assert_eq!(keys.watermark_us, saved);
                assert_eq!(states(keys), kept.state);
            }
        }
    }

    #[test]
    fn a_column_added_after_a_frame_was_written_is_null_in_it() {
        let fixture = Fixture::new();
        let waiting = fixture.waiting(&[("a", &[(1, Some(1))]), ("ключ", &[(0, None)])]);
        let state = recorded_state(&fixture);
        let stored = VnodeKeys {
            state,
            waiting,
            watermark_us: None,
        };
        let next = fixture.with_added_column(Field::new("risk", DataType::Decimal128(38, 9), true));
        let after = next.with_added_column(Field::new("note", DataType::Utf8, true));
        let frames = [
            FRAME_0_47_0.to_vec(),
            fixture.codec().encode(3, &stored, usize::MAX).unwrap(),
        ];
        for (frame, stored) in frames
            .iter()
            .zip([without_waiting_rows(recorded_state(&fixture)), stored])
        {
            for version in [&next, &after] {
                let keys = version.codec().decode(3, frame, usize::MAX).unwrap();
                assert_eq!(keys.waiting, stored.waiting);
                for DecodedKey { key, state, .. } in &keys.keys {
                    let kept = stored.state.get(key).unwrap_or(&NO_STATE);
                    assert_eq!(state.timers, kept.timers);
                    assert_eq!(state.is_empty(), kept.is_empty());
                    let columns = |codec: &RowCodec, value: &Vec<u8>| {
                        codec.columns(std::iter::once(value.as_slice())).unwrap()
                    };
                    let restored = columns(&version.state, &state.value);
                    let (first, added) = restored.columns().split_at(2);
                    assert_eq!(first, columns(&fixture.state, &kept.value).columns());
                    assert!(added.iter().all(|column| column.is_null(0)));
                }
            }
        }
    }

    #[test]
    fn a_frame_with_a_column_that_the_function_lacks_or_changed_is_refused() {
        let first = Fixture::new();
        let risk = |data_type| first.with_added_column(Field::new("risk", data_type, true));
        let next = risk(DataType::Int64);
        let state = next.key("a");
        let state = FxHashMap::from_iter([(
            state,
            KeyState {
                value: Vec::new(),
                timers: KeyTimers::from([("tick".into(), event_timer(1))]),
                expiry: None,
            },
        )]);
        let keys = without_waiting_rows(state);
        let frame = next.codec().encode(3, &keys, usize::MAX).unwrap();
        for other in [&first, &risk(DataType::Utf8)] {
            let error = other.codec().decode(3, &frame, usize::MAX).err().unwrap();
            assert!(
                error
                    .to_string()
                    .contains("holds the state column 'risk' of type Int64"),
                "{error}"
            );
        }
    }

    #[test]
    fn an_empty_vnode_takes_no_arrow_batch() {
        let fixture = Fixture::new();
        let codec = fixture.codec();
        let frame = codec.encode(0, &VnodeKeys::default(), usize::MAX);
        let frame = frame.unwrap();
        assert!(frame.len() <= 64, "{} bytes", frame.len());
        assert!(codec.decode(0, &frame, 0).unwrap().keys.is_empty());
    }

    #[test]
    fn a_frame_that_the_state_budget_allowed_is_restored_under_that_budget() {
        let fixture = Fixture::new();
        let keys = (0..2_000).map(|key| key.to_string()).collect::<Vec<_>>();
        let rows = keys
            .iter()
            .map(|key| (key.as_str(), (Some(1), None), [("tick", 1)].as_slice()))
            .collect::<Vec<_>>();
        assert_restored_under_its_own_budget(&fixture, fixture.state(&rows));

        let column =
            |index| Field::new(format!("price_{index}"), DataType::Decimal128(38, 9), true);
        let wide = Fixture::with_state_columns((0..64).map(column).collect());
        let only_timers = keys
            .iter()
            .map(|key| {
                let state = KeyState {
                    value: Vec::new(),
                    timers: KeyTimers::from([("tick".into(), event_timer(1))]),
                    expiry: None,
                };
                (wide.key(key), state)
            })
            .collect();
        assert_restored_under_its_own_budget(&wide, only_timers);
    }

    #[test]
    fn a_truncated_frame_or_one_of_another_vnode_or_schema_is_refused() {
        let fixture = Fixture::new();
        let codec = fixture.codec();
        let state = || fixture.state(&[("a", (Some(1), Some("b")), &[("tick", 5)])]);
        let renamed = frame_schema(&Schema::new(vec![
            Field::new("sum", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let other = VnodeFrameCodec {
            schema: &renamed,
            ..fixture.codec()
        };
        for waiting in [
            VnodeWaitingRows::new(),
            fixture.waiting(&[("a", &[(5, None)])]),
        ] {
            let state = state();
            let kept = VnodeKeys {
                state,
                waiting,
                watermark_us: None,
            };
            let frame = codec.encode(3, &kept, usize::MAX).unwrap();
            assert!(codec.decode(4, &frame, usize::MAX).is_err());
            for length in 0..frame.len() {
                assert!(codec.decode(3, &frame[..length], usize::MAX).is_err());
            }
            assert!(other.decode(3, &frame, usize::MAX).is_err());
        }
    }
}
