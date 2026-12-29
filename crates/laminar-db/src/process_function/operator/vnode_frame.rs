//! Checkpoint encoding of one vnode's keyed state.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    new_null_array, AsArray, Int64Array, Int64Builder, ListArray, RecordBatch, StringBuilder,
    StructArray,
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
use super::timers::KeyTimers;
use super::waiting_rows::{VnodeWaitingRows, WaitingRow};
use super::NO_STATE;
use crate::error::DbError;
use crate::process_function::schema::null_row_bytes;
use crate::process_function::{STATE_CODEC_VERSION, WAITING_ROWS_CODEC_VERSION};

/// What a frame can hold besides its keys: the envelope, the Arrow schema with up to 64 KiB of names
/// from the manifest, and the padding of up to 256 state columns and as many input columns.
const FRAME_OVERHEAD_BYTES: usize = 512 * 1_024;

/// Arrow addresses the text of one column with signed 32-bit offsets.
const MAX_COLUMN_TEXT_BYTES: usize = i32::MAX as usize;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct VnodeFrame {
    codec: u32,
    vnode: u32,
    /// One Arrow IPC batch in encoded-key order, or empty when the vnode has no key.
    keys_ipc: Vec<u8>,
}

/// What a frame holds.
pub(super) struct DecodedKeys {
    /// Every key in frame order, also one that has only waiting rows.
    pub(super) state: Vec<(Vec<u8>, KeyState)>,
    pub(super) waiting: VnodeWaitingRows,
}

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

/// Columns of a frame: a key, its state columns as one struct, and its timers.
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
    /// How many of the state's columns every frame has; the others were added later.
    pub(super) first_state_columns: usize,
    pub(super) input: &'a RowCodec,
    pub(super) schema: &'a SchemaRef,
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
        let keys_ipc = if keys.is_empty() {
            Vec::new()
        } else {
            let batch = self
                .keys_batch(keys)
                .map_err(|error| DbError::Checkpoint(format!("process vnode: {error}")))?;
            serialize_batches_stream_bounded(batch.schema_ref(), [&batch], max_bytes)
                .map_err(|error| budget_error(&error))?
        };
        let frame = VnodeFrame {
            codec: if keys.waiting.is_empty() {
                STATE_CODEC_VERSION
            } else {
                WAITING_ROWS_CODEC_VERSION
            },
            vnode,
            keys_ipc,
        };
        let writer = rkyv::ser::writer::IoWriter::new(BoundedBytesWriter::new(max_bytes));
        rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&frame, writer)
            .map(|writer| writer.into_inner().into_vec())
            .map_err(|error| budget_error(&error))
    }

    fn schema_with_waiting_rows(&self) -> SchemaRef {
        let mut fields = self.schema.fields().to_vec();
        let rows = DataType::List(waiting_row_item(self.input.schema()));
        fields.push(Arc::new(Field::new("waiting_rows", rows, false)));
        Arc::new(Schema::new(fields))
    }

    fn keys_batch(&self, keys: &VnodeKeys) -> Result<RecordBatch, ArrowError> {
        let VnodeKeys { state, waiting } = keys;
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
        columns.push(Arc::new(timers_column(timers)?));
        if waiting.is_empty() {
            return RecordBatch::try_new(Arc::clone(self.schema), columns);
        }
        let waiting = entries.iter().map(|(key, _)| waiting.get(*key));
        let waiting = waiting.collect::<Vec<_>>();
        columns.push(Arc::new(self.waiting_rows_column(&waiting)?));
        RecordBatch::try_new(self.schema_with_waiting_rows(), columns)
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
        let schema = match frame.codec {
            STATE_CODEC_VERSION => Arc::clone(self.schema),
            WAITING_ROWS_CODEC_VERSION => self.schema_with_waiting_rows(),
            codec => return Err(decode_error(&format!("unknown state codec {codec}"))),
        };
        if frame.vnode != vnode {
            return Err(decode_error(&format!(
                "the frame is of vnode {}",
                frame.vnode
            )));
        }
        if frame.keys_ipc.is_empty() {
            return Ok(DecodedKeys {
                state: Vec::new(),
                waiting: VnodeWaitingRows::new(),
            });
        }
        let batch =
            deserialize_batch_stream(&frame.keys_ipc).map_err(|error| decode_error(&error))?;
        if *batch.schema_ref() == schema {
            return self.keys_from_batch(&batch);
        }
        let batch = self
            .with_added_state_columns(&batch, schema)
            .map_err(|error| decode_error(&error))?;
        self.keys_from_batch(&batch)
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
        if let Some(column) = state
            .fields()
            .iter()
            .find(|column| !declared.iter().any(|field| field == *column))
        {
            return Err(ArrowError::SchemaError(format!(
                "the checkpoint holds the state column '{}' of type {}, which this version of the \
                 function does not have; a new version can add columns, but not remove or change \
                 them",
                column.name(),
                column.data_type()
            )));
        }
        let stored = state.num_columns();
        if stored < self.first_state_columns || state.fields()[..] != declared[..stored] {
            return Err(ArrowError::SchemaError(
                "the frame lacks a state column that was not added later".into(),
            ));
        }
        let added = declared[stored..]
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
        let timers = batch.column(2).as_list::<i32>();
        let timer_entries = timers.values().as_struct();
        let state = keys
            .iter()
            .zip(&values)
            .zip(timers.value_offsets().windows(2))
            .map(|((key, value), range)| {
                let state = KeyState {
                    value: self.state.value(value.data()).to_vec(),
                    timers: key_timers(timer_entries, range[0].as_usize()..range[1].as_usize())?,
                };
                Ok((key.data().to_vec(), state))
            })
            .collect::<Result<_, DbError>>()?;
        let waiting = match batch.columns().get(3) {
            Some(column) => self
                .waiting_rows(&keys, column.as_list())
                .map_err(encode_error)?,
            None => VnodeWaitingRows::new(),
        };
        Ok(DecodedKeys { state, waiting })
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

fn timers_column<'a>(
    keys: impl Iterator<Item = &'a KeyTimers> + Clone,
) -> Result<ListArray, ArrowError> {
    let name_bytes = column_bytes(keys.clone().flat_map(BTreeMap::keys).map(String::len))?;
    let timer_count = keys.clone().map(BTreeMap::len).sum();
    let mut names = StringBuilder::with_capacity(timer_count, name_bytes);
    let mut firing_times = Int64Builder::with_capacity(timer_count);
    for (name, at_us) in keys.clone().flatten() {
        names.append_value(name);
        firing_times.append_value(*at_us);
    }
    let timers = StructArray::try_new(
        TIMER_FIELDS.clone(),
        vec![Arc::new(names.finish()), Arc::new(firing_times.finish())],
        None,
    )?;
    ListArray::try_new(
        timer_item(),
        OffsetBuffer::from_lengths(keys.map(BTreeMap::len)),
        Arc::new(timers),
        None,
    )
}

fn key_timers(entries: &StructArray, range: Range<usize>) -> Result<KeyTimers, DbError> {
    let names = entries.column(0).as_string::<i32>();
    let firing_times = entries.column(1).as_primitive::<Int64Type>();
    let timer_count = range.len();
    let timers = range
        .map(|entry| (names.value(entry).to_string(), firing_times.value(entry)))
        .collect::<KeyTimers>();
    if timers.len() != timer_count {
        return Err(DbError::Checkpoint(
            "process vnode frame repeats a timer of one key".into(),
        ));
    }
    Ok(timers)
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, StringArray};
    use rustc_hash::FxHashMap;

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
        first_state_columns: usize,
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
                first_state_columns: state_schema.fields().len(),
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
                first_state_columns: self.first_state_columns,
                input: &self.input,
                schema: &self.schema,
            }
        }

        /// The next version of the function, with a column more.
        fn with_added_column(&self, column: Field) -> Self {
            let mut columns = self.state.schema().fields().to_vec();
            columns.push(Arc::new(column));
            Self {
                first_state_columns: self.first_state_columns,
                ..Self::with_state_columns(columns.iter().map(|c| c.as_ref().clone()).collect())
            }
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
                        .map(|&(name, at_us)| (name.to_string(), at_us))
                        .collect();
                    let state = KeyState {
                        value: self.state.value(value.row(0).data()).to_vec(),
                        timers,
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
            .map(|(key, state)| charged_bytes(key, &state.value, &state.timers))
            .sum();
        let codec = fixture.codec();
        let frame = codec.encode(0, &keys, usize::MAX).unwrap();
        let restored = codec.decode(0, &frame, budget).unwrap();
        assert_eq!(restored.state.len(), keys.state.len());
    }

    #[test]
    fn a_frame_restores_every_kind_of_state_and_timer() {
        let fixture = Fixture::new();
        let kept = without_waiting_rows(recorded_state(&fixture));
        let codec = fixture.codec();
        let frame = codec.encode(3, &kept, usize::MAX).unwrap();
        let keys = codec.decode(3, &frame, usize::MAX).unwrap();
        assert!(keys.state.is_sorted_by(|left, right| left.0 < right.0));
        assert!(keys.waiting.is_empty());
        assert_eq!(FxHashMap::from_iter(keys.state), kept.state);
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
        assert_eq!(FxHashMap::from_iter(keys.state), kept.state);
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
        let kept = VnodeKeys { state, waiting };
        let codec = fixture.codec();
        let frame = codec.encode(3, &kept, usize::MAX).unwrap();
        let keys = codec.decode(3, &frame, usize::MAX).unwrap();
        let names = ["a", "b", "c", "d"].map(|key| fixture.key(key));
        assert!(keys.state.iter().map(|(key, _)| key).eq(&names));
        for (key, state) in &keys.state {
            assert_eq!(state, kept.state.get(key).unwrap_or(&NO_STATE));
        }
        assert_eq!(keys.waiting, kept.waiting);
    }

    #[test]
    fn a_column_added_after_a_frame_was_written_is_null_in_it() {
        let fixture = Fixture::new();
        let waiting = fixture.waiting(&[("a", &[(1, Some(1))]), ("ключ", &[(0, None)])]);
        let state = recorded_state(&fixture);
        let stored = VnodeKeys { state, waiting };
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
                for (key, state) in &keys.state {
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
                timers: KeyTimers::from([("tick".into(), 1)]),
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
        let never_without_risk = Fixture {
            first_state_columns: 3,
            ..risk(DataType::Int64)
        };
        let codec = never_without_risk.codec();
        let error = codec.decode(3, FRAME_0_47_0, usize::MAX).err().unwrap();
        assert!(error.to_string().contains("was not added later"), "{error}");
    }

    #[test]
    fn an_empty_vnode_takes_no_arrow_batch() {
        let fixture = Fixture::new();
        let codec = fixture.codec();
        let frame = codec.encode(0, &VnodeKeys::default(), usize::MAX);
        let frame = frame.unwrap();
        assert!(frame.len() <= 64, "{} bytes", frame.len());
        assert!(codec.decode(0, &frame, 0).unwrap().state.is_empty());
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
                    timers: KeyTimers::from([("tick".into(), 1)]),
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
            let kept = VnodeKeys { state, waiting };
            let frame = codec.encode(3, &kept, usize::MAX).unwrap();
            assert!(codec.decode(4, &frame, usize::MAX).is_err());
            for length in 0..frame.len() {
                assert!(codec.decode(3, &frame[..length], usize::MAX).is_err());
            }
            assert!(other.decode(3, &frame, usize::MAX).is_err());
        }
    }
}
