//! Checkpoint encoding of one vnode's keyed state.

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    ArrayRef, AsArray, Int64Builder, ListArray, RecordBatch, StringBuilder, StructArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{ArrowNativeType, Int64Type};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use laminar_core::serialization::{
    deserialize_batch_stream, serialize_batches_stream_bounded, BoundedBytesWriter,
};
use laminar_core::state::PartitionKeyCodecV1;
use rustc_hash::FxHashMap;

use super::keyed_state::{KeyState, StateCodec, KEY_CHARGE};
use super::timers::KeyTimers;
use crate::error::DbError;
use crate::process_function::schema::null_row_bytes;
use crate::process_function::STATE_CODEC_VERSION;

/// What a frame can hold besides its keys: the envelope, the Arrow schema with up to 64 KiB of names
/// from the manifest, and the padding of up to 256 state columns.
const FRAME_OVERHEAD_BYTES: usize = 256 * 1_024;

/// Arrow addresses the text of one column with signed 32-bit offsets.
const MAX_COLUMN_TEXT_BYTES: usize = i32::MAX as usize;

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct VnodeFrame {
    codec: u32,
    vnode: u32,
    /// One Arrow IPC batch in encoded-key order, or empty when the vnode has no key.
    keys_ipc: Vec<u8>,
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
    pub(super) state: &'a StateCodec,
    pub(super) schema: &'a SchemaRef,
}

impl VnodeFrameCodec<'_> {
    pub(super) fn encode(
        &self,
        vnode: u32,
        state: &FxHashMap<Vec<u8>, KeyState>,
        max_bytes: usize,
    ) -> Result<Vec<u8>, DbError> {
        let budget_error = |error: &dyn std::fmt::Display| {
            DbError::Checkpoint(format!("process vnode capture budget exceeded: {error}"))
        };
        let keys_ipc = if state.is_empty() {
            Vec::new()
        } else {
            let keys = self.keys_batch(state)?;
            serialize_batches_stream_bounded(self.schema, [&keys], max_bytes)
                .map_err(|error| budget_error(&error))?
        };
        let frame = VnodeFrame {
            codec: STATE_CODEC_VERSION,
            vnode,
            keys_ipc,
        };
        let writer = rkyv::ser::writer::IoWriter::new(BoundedBytesWriter::new(max_bytes));
        rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&frame, writer)
            .map(|writer| writer.into_inner().into_vec())
            .map_err(|error| budget_error(&error))
    }

    fn keys_batch(&self, state: &FxHashMap<Vec<u8>, KeyState>) -> Result<RecordBatch, DbError> {
        let mut entries = state.iter().collect::<Vec<_>>();
        entries.sort_unstable_by(|left, right| left.0.cmp(right.0));

        // An encoded key is never shorter than its text.
        let key_bytes = entries.iter().map(|(key, _)| key.len()).sum::<usize>();
        let value_bytes = entries.iter().map(|(_, state)| state.value.len()).sum();
        let timer_count = entries.iter().map(|(_, state)| state.timers.len()).sum();
        let timer_name_bytes = entries
            .iter()
            .flat_map(|(_, state)| state.timers.keys())
            .map(String::len)
            .sum();
        if key_bytes.max(value_bytes).max(timer_name_bytes) > MAX_COLUMN_TEXT_BYTES {
            return Err(DbError::Checkpoint(
                "process vnode holds more than 2 GiB of key, state or timer data".into(),
            ));
        }
        let mut timer_names = StringBuilder::with_capacity(timer_count, timer_name_bytes);
        let mut timer_times = Int64Builder::with_capacity(timer_count);
        for (name, at_us) in entries.iter().flat_map(|(_, state)| &state.timers) {
            timer_names.append_value(name);
            timer_times.append_value(*at_us);
        }
        let mut columns = || -> Result<Vec<ArrayRef>, ArrowError> {
            let mut columns = self
                .keys
                .decode_columns(entries.iter().map(|(key, _)| key.as_slice()))?;
            let state = self
                .state
                .columns(entries.iter().map(|(_, state)| state.value.as_slice()))?;
            let timers = StructArray::try_new(
                TIMER_FIELDS.clone(),
                vec![
                    Arc::new(timer_names.finish()),
                    Arc::new(timer_times.finish()),
                ],
                None,
            )?;
            columns.push(Arc::new(StructArray::from(state)));
            columns.push(Arc::new(ListArray::try_new(
                timer_item(),
                OffsetBuffer::from_lengths(entries.iter().map(|(_, state)| state.timers.len())),
                Arc::new(timers),
                None,
            )?));
            Ok(columns)
        };
        columns()
            .and_then(|columns| RecordBatch::try_new(Arc::clone(self.schema), columns))
            .map_err(|error| DbError::Checkpoint(format!("process vnode: {error}")))
    }

    /// Returns the state by encoded key, in frame order. `max_state_bytes` is the state budget that
    /// the frame's keys still have to fit in.
    pub(super) fn decode(
        &self,
        vnode: u32,
        bytes: &[u8],
        max_state_bytes: usize,
    ) -> Result<Vec<(Vec<u8>, KeyState)>, DbError> {
        // A key is charged more than its encoding, but for the nulls in its state columns.
        let nulls =
            (max_state_bytes / KEY_CHARGE).saturating_mul(null_row_bytes(self.state.schema()));
        let max_bytes = max_state_bytes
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
        if frame.codec != STATE_CODEC_VERSION || frame.vnode != vnode {
            return Err(DbError::Checkpoint(
                "process vnode codec or identity mismatch".into(),
            ));
        }
        if frame.keys_ipc.is_empty() {
            return Ok(Vec::new());
        }
        let batch =
            deserialize_batch_stream(&frame.keys_ipc).map_err(|error| decode_error(&error))?;
        if batch.schema_ref() != self.schema {
            return Err(decode_error(&"unexpected key columns"));
        }
        self.keys_from_batch(&batch)
    }

    fn keys_from_batch(&self, batch: &RecordBatch) -> Result<Vec<(Vec<u8>, KeyState)>, DbError> {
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
        let entries = timers.values().as_struct();
        keys.iter()
            .zip(&values)
            .zip(timers.value_offsets().windows(2))
            .map(|((key, value), range)| {
                let state = KeyState {
                    value: self.state.value(value.data()).to_vec(),
                    timers: key_timers(entries, range[0].as_usize()..range[1].as_usize())?,
                };
                Ok((key.data().to_vec(), state))
            })
            .collect()
    }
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
    use arrow::array::{Int64Array, StringArray};

    use super::*;

    /// A codec for text keys.
    struct Fixture {
        keys: PartitionKeyCodecV1,
        state: StateCodec,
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
                state: StateCodec::new(state_schema).unwrap(),
            }
        }

        fn codec(&self) -> VnodeFrameCodec<'_> {
            VnodeFrameCodec {
                keys: &self.keys,
                state: &self.state,
                schema: &self.schema,
            }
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

    fn assert_restored_under_its_own_budget(
        fixture: &Fixture,
        state: &FxHashMap<Vec<u8>, KeyState>,
    ) {
        let budget = state
            .iter()
            .map(|(key, state)| {
                super::super::keyed_state::charged_bytes(key, &state.value, &state.timers)
            })
            .sum();
        let frame = fixture.codec().encode(0, state, usize::MAX).unwrap();
        let restored = fixture.codec().decode(0, &frame, budget).unwrap();
        assert_eq!(restored.len(), state.len());
    }

    #[test]
    fn a_frame_restores_every_kind_of_state_and_timer() {
        let fixture = Fixture::new();
        let state = fixture.state(&[
            ("", (Some(i64::MIN), Some("")), &[]),
            ("one null", (None, Some("label")), &[]),
            ("timers only", (None, None), &[("a", -1), ("b", i64::MAX)]),
            ("ключ", (Some(0), None), &[("a", 0)]),
        ]);
        let frame = fixture.codec().encode(3, &state, usize::MAX).unwrap();
        let keys = fixture.codec().decode(3, &frame, usize::MAX).unwrap();
        assert!(keys.is_sorted_by(|left, right| left.0 < right.0));
        assert_eq!(keys.into_iter().collect::<FxHashMap<_, _>>(), state);
    }

    #[test]
    fn an_empty_vnode_takes_no_arrow_batch() {
        let fixture = Fixture::new();
        let codec = fixture.codec();
        let frame = codec.encode(0, &FxHashMap::default(), usize::MAX).unwrap();
        assert!(frame.len() <= 64, "{} bytes", frame.len());
        assert!(codec.decode(0, &frame, 0).unwrap().is_empty());
    }

    #[test]
    fn a_frame_that_the_state_budget_allowed_is_restored_under_that_budget() {
        let fixture = Fixture::new();
        let keys = (0..2_000).map(|key| key.to_string()).collect::<Vec<_>>();
        let rows = keys
            .iter()
            .map(|key| (key.as_str(), (Some(1), None), [("tick", 1)].as_slice()))
            .collect::<Vec<_>>();
        assert_restored_under_its_own_budget(&fixture, &fixture.state(&rows));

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
        assert_restored_under_its_own_budget(&wide, &only_timers);
    }

    #[test]
    fn a_truncated_frame_or_one_of_another_vnode_or_schema_is_refused() {
        let fixture = Fixture::new();
        let codec = fixture.codec();
        let state = fixture.state(&[("a", (Some(1), Some("b")), &[("tick", 5)])]);
        let frame = codec.encode(3, &state, usize::MAX).unwrap();
        assert!(codec.decode(4, &frame, usize::MAX).is_err());
        for length in 0..frame.len() {
            assert!(codec.decode(3, &frame[..length], usize::MAX).is_err());
        }
        let renamed = frame_schema(&Schema::new(vec![
            Field::new("sum", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let other = VnodeFrameCodec {
            schema: &renamed,
            ..codec
        };
        assert!(other.decode(3, &frame, usize::MAX).is_err());
    }
}
