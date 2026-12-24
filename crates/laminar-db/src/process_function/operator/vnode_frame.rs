//! Checkpoint encoding of one vnode's keyed state.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use arrow::array::{
    Array, AsArray, BooleanBuilder, Int64Builder, ListArray, RecordBatch, StringBuilder,
    StructArray, UInt64Builder,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{Int64Type, UInt64Type};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use laminar_core::serialization::{
    deserialize_batch_stream, serialize_batches_stream_bounded, BoundedBytesWriter,
};
use laminar_core::state::PartitionKeyCodecV1;
use rustc_hash::FxHashMap;

use super::timers::RegisteredTimer;
use super::KeyState;
use crate::error::DbError;
use crate::process_function::{ValueState, STATE_CODEC_VERSION};

/// What a frame holds besides its keys: the envelope, the Arrow schema and the buffer padding.
const FRAME_OVERHEAD_BYTES: usize = 4 * 1_024;
/// Arrow addresses the text of one column with signed 32-bit offsets.
const MAX_COLUMN_TEXT_BYTES: usize = i32::MAX as usize;

/// The layout is the same with and without the `cluster` feature.
#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct VnodeFrame {
    codec: u32,
    vnode: u32,
    activation_sequence: Option<u64>,
    /// One Arrow IPC batch in encoded-key order, or empty when the vnode has no key.
    keys_ipc: Vec<u8>,
}

/// One vnode's state as a frame holds it.
pub(super) struct VnodeImage {
    pub(super) activation_sequence: Option<u64>,
    /// State by encoded key, in frame order.
    pub(super) keys: Vec<(Vec<u8>, KeyState)>,
}

static TIMER_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("at_us", DataType::Int64, false),
        Field::new("generation", DataType::UInt64, false),
    ])
});

static KEYS_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("has_value", DataType::Boolean, false),
        Field::new("value", DataType::Int64, true),
        Field::new("timers", DataType::List(timer_item()), false),
    ]))
});

fn timer_item() -> Arc<Field> {
    Arc::new(Field::new(
        "timer",
        DataType::Struct(TIMER_FIELDS.clone()),
        false,
    ))
}

pub(super) fn encode(
    vnode: u32,
    activation_sequence: Option<u64>,
    state: &FxHashMap<Vec<u8>, KeyState>,
    max_bytes: usize,
) -> Result<Vec<u8>, DbError> {
    let budget_error = |error: &dyn std::fmt::Display| {
        DbError::Checkpoint(format!("process vnode capture budget exceeded: {error}"))
    };
    let keys_ipc = if state.is_empty() {
        Vec::new()
    } else {
        serialize_batches_stream_bounded(&KEYS_SCHEMA, [&keys_batch(state)?], max_bytes)
            .map_err(|error| budget_error(&error))?
    };
    let frame = VnodeFrame {
        codec: STATE_CODEC_VERSION,
        vnode,
        activation_sequence,
        keys_ipc,
    };
    let writer = rkyv::ser::writer::IoWriter::new(BoundedBytesWriter::new(max_bytes));
    rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&frame, writer)
        .map(|writer| writer.into_inner().into_vec())
        .map_err(|error| budget_error(&error))
}

fn keys_batch(state: &FxHashMap<Vec<u8>, KeyState>) -> Result<RecordBatch, DbError> {
    let mut entries = state.iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|left, right| left.0.cmp(right.0));

    let key_bytes = entries.iter().map(|(_, state)| state.key_text.len()).sum();
    let timer_count = entries.iter().map(|(_, state)| state.timers.len()).sum();
    let timer_name_bytes = entries
        .iter()
        .flat_map(|(_, state)| state.timers.keys())
        .map(String::len)
        .sum();
    if usize::max(key_bytes, timer_name_bytes) > MAX_COLUMN_TEXT_BYTES {
        return Err(DbError::Checkpoint(
            "process vnode holds more than 2 GiB of key or timer text".into(),
        ));
    }
    let mut keys = StringBuilder::with_capacity(entries.len(), key_bytes);
    let mut has_value = BooleanBuilder::with_capacity(entries.len());
    let mut values = Int64Builder::with_capacity(entries.len());
    let mut timer_names = StringBuilder::with_capacity(timer_count, timer_name_bytes);
    let mut timer_times = Int64Builder::with_capacity(timer_count);
    let mut timer_generations = UInt64Builder::with_capacity(timer_count);
    for (_, state) in &entries {
        keys.append_value(&state.key_text);
        has_value.append_value(state.value != ValueState::Absent);
        values.append_option(match state.value {
            ValueState::Value(value) => Some(value),
            ValueState::Absent | ValueState::Null => None,
        });
        for (name, timer) in &state.timers {
            timer_names.append_value(name);
            timer_times.append_value(timer.at_us);
            timer_generations.append_value(timer.generation);
        }
    }
    let encode_error =
        |error: arrow_schema::ArrowError| DbError::Checkpoint(format!("process vnode: {error}"));
    let timers = StructArray::try_new(
        TIMER_FIELDS.clone(),
        vec![
            Arc::new(timer_names.finish()),
            Arc::new(timer_times.finish()),
            Arc::new(timer_generations.finish()),
        ],
        None,
    )
    .map_err(encode_error)?;
    let timers = ListArray::try_new(
        timer_item(),
        OffsetBuffer::from_lengths(entries.iter().map(|(_, state)| state.timers.len())),
        Arc::new(timers),
        None,
    )
    .map_err(encode_error)?;
    RecordBatch::try_new(
        Arc::clone(&KEYS_SCHEMA),
        vec![
            Arc::new(keys.finish()),
            Arc::new(has_value.finish()),
            Arc::new(values.finish()),
            Arc::new(timers),
        ],
    )
    .map_err(encode_error)
}

/// `max_state_bytes` is the state budget that the frame's keys still have to fit in.
pub(super) fn decode(
    vnode: u32,
    key_codec: &PartitionKeyCodecV1,
    bytes: &[u8],
    max_state_bytes: usize,
) -> Result<VnodeImage, DbError> {
    // Every key and timer is charged more than its encoding.
    if bytes.len() > max_state_bytes.saturating_add(FRAME_OVERHEAD_BYTES) {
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
    let keys = if frame.keys_ipc.is_empty() {
        Vec::new()
    } else {
        let batch =
            deserialize_batch_stream(&frame.keys_ipc).map_err(|error| decode_error(&error))?;
        if batch.schema_ref() != &*KEYS_SCHEMA {
            return Err(decode_error(&"unexpected key columns"));
        }
        keys_from_batch(key_codec, &batch)?
    };
    Ok(VnodeImage {
        activation_sequence: frame.activation_sequence,
        keys,
    })
}

fn keys_from_batch(
    key_codec: &PartitionKeyCodecV1,
    batch: &RecordBatch,
) -> Result<Vec<(Vec<u8>, KeyState)>, DbError> {
    let encoded_keys = key_codec
        .encode_columns(&batch.columns()[..1])
        .map_err(|error| DbError::Checkpoint(format!("encode restored process key: {error}")))?;
    let key_texts = batch.column(0).as_string::<i32>();
    let has_value = batch.column(1).as_boolean();
    let values = batch.column(2).as_primitive::<Int64Type>();
    let timers = batch.column(3).as_list::<i32>();
    (0..batch.num_rows())
        .map(|row| {
            let value = match (has_value.value(row), values.is_valid(row)) {
                (false, false) => ValueState::Absent,
                (true, false) => ValueState::Null,
                (true, true) => ValueState::Value(values.value(row)),
                (false, true) => {
                    return Err(DbError::Checkpoint(
                        "process vnode holds the value of an absent state".into(),
                    ))
                }
            };
            let state = KeyState {
                key_text: key_texts.value(row).to_string(),
                value,
                timers: timers_from_list(timers.value(row).as_struct())?,
            };
            Ok((encoded_keys.row(row).data().to_vec(), state))
        })
        .collect()
}

fn timers_from_list(timers: &StructArray) -> Result<BTreeMap<String, RegisteredTimer>, DbError> {
    let names = timers.column(0).as_string::<i32>();
    let firing_times = timers.column(1).as_primitive::<Int64Type>();
    let generations = timers.column(2).as_primitive::<UInt64Type>();
    let registered = (0..timers.len())
        .map(|index| {
            let timer = RegisteredTimer {
                at_us: firing_times.value(index),
                generation: generations.value(index),
            };
            (names.value(index).to_string(), timer)
        })
        .collect::<BTreeMap<_, _>>();
    if registered.len() != timers.len() {
        return Err(DbError::Checkpoint(
            "process vnode frame repeats a timer of one key".into(),
        ));
    }
    Ok(registered)
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, StringArray};

    use super::*;

    fn key_codec() -> PartitionKeyCodecV1 {
        PartitionKeyCodecV1::try_new([DataType::Utf8]).unwrap()
    }

    fn state(rows: &[(&str, ValueState, &[(&str, i64, u64)])]) -> FxHashMap<Vec<u8>, KeyState> {
        rows.iter()
            .map(|(key_text, value, timers)| {
                let column: ArrayRef = Arc::new(StringArray::from(vec![*key_text]));
                let key = key_codec().encode_columns(&[column]).unwrap();
                let timers = timers
                    .iter()
                    .map(|&(name, at_us, generation)| {
                        (name.to_string(), RegisteredTimer { at_us, generation })
                    })
                    .collect();
                let state = KeyState {
                    key_text: (*key_text).to_string(),
                    value: *value,
                    timers,
                };
                (key.row(0).data().to_vec(), state)
            })
            .collect()
    }

    #[test]
    fn a_frame_restores_every_kind_of_value_and_timer() {
        let state = state(&[
            ("", ValueState::Value(i64::MIN), &[]),
            ("null", ValueState::Null, &[]),
            (
                "timers only",
                ValueState::Absent,
                &[("a", -1, 7), ("b", i64::MAX, u64::MAX)],
            ),
            ("ключ", ValueState::Value(0), &[("a", 0, 8)]),
        ]);
        let frame = encode(3, Some(9), &state, usize::MAX).unwrap();
        let image = decode(3, &key_codec(), &frame, usize::MAX).unwrap();
        assert_eq!(image.activation_sequence, Some(9));
        assert!(image.keys.is_sorted_by(|left, right| left.0 < right.0));
        assert_eq!(image.keys.into_iter().collect::<FxHashMap<_, _>>(), state);
    }

    #[test]
    fn an_empty_vnode_takes_no_arrow_batch() {
        let frame = encode(0, None, &FxHashMap::default(), usize::MAX).unwrap();
        assert!(frame.len() <= 64, "{} bytes", frame.len());
        let image = decode(0, &key_codec(), &frame, 0).unwrap();
        assert!(image.keys.is_empty());
        assert_eq!(image.activation_sequence, None);
    }

    #[test]
    fn a_truncated_frame_or_one_of_another_vnode_is_refused() {
        let state = state(&[("a", ValueState::Value(1), &[("tick", 5, 1)])]);
        let frame = encode(3, None, &state, usize::MAX).unwrap();
        assert!(decode(4, &key_codec(), &frame, usize::MAX).is_err());
        for length in 0..frame.len() {
            assert!(decode(3, &key_codec(), &frame[..length], usize::MAX).is_err());
        }
    }
}
