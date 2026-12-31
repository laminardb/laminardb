//! Arrow IPC and protocol messages of worker calls.

use std::sync::{Arc, LazyLock};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::TimestampMicrosecondType;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use laminar_core::serialization::{deserialize_batch_stream, serialize_batch_stream};

use super::wire;
use crate::error::DbError;
use crate::process_function::{
    ActivationRows, DueTimers, KeyedRows, NamedOutputRows, ProcessCall, ProcessChanges,
    ProcessFunctionDescriptor, RecordError, TimerChange, TimerOperation,
};

static TIMER_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    let at = DataType::Timestamp(TimeUnit::Microsecond, None);
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("at", at, false),
    ]))
});

pub(super) fn encode_call(
    call: &ProcessCall,
    manifest_sha256: [u8; 32],
) -> Result<wire::Call, DbError> {
    let (activations, state, processing_time_us, watermark_us) = match call {
        ProcessCall::Rows(call) => {
            let rows = wire::KeyedRows {
                input_ipc: encode_batch(&call.rows)?,
                key_indices: call.key_indices.clone(),
            };
            (
                wire::call::Activations::Rows(rows),
                &call.state,
                call.processing_time_us,
                None,
            )
        }
        ProcessCall::Timers(call) => {
            let columns = vec![
                Arc::new(call.keys.clone()) as _,
                Arc::new(call.names.clone()) as _,
                Arc::new(call.times.clone()) as _,
            ];
            let timers = RecordBatch::try_new(Arc::clone(&TIMER_SCHEMA), columns)
                .map_err(|error| ipc_error("encode", &error))?;
            (
                wire::call::Activations::TimersIpc(encode_batch(&timers)?),
                &call.state,
                call.processing_time_us,
                call.watermark_us,
            )
        }
    };
    Ok(wire::Call {
        manifest_sha256: manifest_sha256.to_vec(),
        state_ipc: encode_batch(state)?,
        activations: Some(activations),
        processing_time_us,
        watermark_us,
    })
}

pub(super) fn decode_call(
    call: wire::Call,
    descriptor: &ProcessFunctionDescriptor,
) -> Result<ProcessCall, DbError> {
    let state = decode_batch_of(&descriptor.state_schema, &call.state_ipc)?;
    match call.activations {
        Some(wire::call::Activations::Rows(rows)) => {
            let input = decode_batch_of(&descriptor.input_schema, &rows.input_ipc)?;
            let is_keyed = rows.key_indices.len() == input.num_rows()
                && rows
                    .key_indices
                    .iter()
                    .all(|&key| (key as usize) < state.num_rows());
            if !is_keyed {
                return Err(invalid("a row of the call has no key"));
            }
            Ok(ProcessCall::Rows(KeyedRows {
                rows: input,
                key_indices: rows.key_indices,
                state,
                processing_time_us: call.processing_time_us,
            }))
        }
        Some(wire::call::Activations::TimersIpc(ipc)) => {
            let timers = decode_batch_of(&TIMER_SCHEMA, &ipc)?;
            if timers.num_rows() != state.num_rows() {
                return Err(invalid("a timer of the call has no state row"));
            }
            Ok(ProcessCall::Timers(DueTimers {
                keys: timers.column(0).as_string().clone(),
                names: timers.column(1).as_string().clone(),
                times: timers
                    .column(2)
                    .as_primitive::<TimestampMicrosecondType>()
                    .clone(),
                state,
                processing_time_us: call.processing_time_us,
                watermark_us: call.watermark_us,
            }))
        }
        None => Err(invalid("the call has neither rows nor timers")),
    }
}

pub(super) fn encode_changes(changes: ProcessChanges) -> Result<wire::Changes, DbError> {
    let encode_rows = |rows: ActivationRows| {
        Ok::<_, DbError>(wire::ActivationRows {
            arrow_ipc: encode_batch(&rows.rows)?,
            activations: rows
                .activations
                .map(|positions| wire::Activations { positions }),
        })
    };
    Ok(wire::Changes {
        output: changes.output.map(encode_rows).transpose()?,
        named_outputs: changes
            .named_outputs
            .into_iter()
            .map(|output| {
                Ok(wire::NamedOutput {
                    name: output.name,
                    rows: Some(encode_rows(output.rows)?),
                })
            })
            .collect::<Result<_, DbError>>()?,
        state: changes.state.map(encode_rows).transpose()?,
        timers: changes
            .timers
            .into_iter()
            .map(|change| wire::TimerChange {
                activation: change.activation,
                name: change.name,
                at_us: match change.operation {
                    TimerOperation::Set { at_us } => Some(at_us),
                    TimerOperation::Cancel => None,
                },
            })
            .collect(),
        errors: changes
            .errors
            .into_iter()
            .map(|error| wire::RecordError {
                activation: error.activation,
                message: error.message,
            })
            .collect(),
    })
}

/// Decode what a worker proposes. The operator validates it like that of a native handler.
pub(super) fn decode_changes(changes: wire::Changes) -> Result<ProcessChanges, DbError> {
    let decode_rows = |rows: wire::ActivationRows| {
        Ok::<_, DbError>(ActivationRows {
            rows: decode_batch(&rows.arrow_ipc)?,
            activations: rows.activations.map(|activations| activations.positions),
        })
    };
    Ok(ProcessChanges {
        output: changes.output.map(decode_rows).transpose()?,
        named_outputs: changes
            .named_outputs
            .into_iter()
            .map(|output| {
                let rows = output
                    .rows
                    .ok_or_else(|| invalid("a named output has no rows"))?;
                Ok(NamedOutputRows {
                    name: output.name,
                    rows: decode_rows(rows)?,
                })
            })
            .collect::<Result<_, DbError>>()?,
        state: changes.state.map(decode_rows).transpose()?,
        timers: changes
            .timers
            .into_iter()
            .map(|change| TimerChange {
                activation: change.activation,
                name: change.name,
                operation: change.at_us.map_or(TimerOperation::Cancel, |at_us| {
                    TimerOperation::Set { at_us }
                }),
            })
            .collect(),
        errors: changes
            .errors
            .into_iter()
            .map(|error| RecordError {
                activation: error.activation,
                message: error.message,
            })
            .collect(),
    })
}

pub(super) fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>, DbError> {
    serialize_batch_stream(batch).map_err(|error| ipc_error("encode", &error))
}

pub(super) fn decode_batch(bytes: &[u8]) -> Result<RecordBatch, DbError> {
    preflight_ipc(bytes)?;
    deserialize_batch_stream(bytes).map_err(|error| ipc_error("decode", &error))
}

fn decode_batch_of(schema: &SchemaRef, bytes: &[u8]) -> Result<RecordBatch, DbError> {
    let batch = decode_batch(bytes)?;
    if batch.schema_ref() != schema {
        return Err(invalid("a batch has another schema than the manifest"));
    }
    Ok(batch)
}

// The reader allocates from IPC metadata. Check before giving it untrusted bytes that the stream
// holds one batch, whose body lies inside the bounded frame and is not compressed.
fn preflight_ipc(bytes: &[u8]) -> Result<(), DbError> {
    let mut offset = 0usize;
    let mut message_count = 0usize;
    loop {
        let prefix = bytes
            .get(offset..offset.saturating_add(4))
            .ok_or_else(|| DbError::InvalidOperation("truncated process IPC prefix".into()))?;
        offset += 4;
        let mut metadata_len = u32::from_le_bytes(
            prefix
                .try_into()
                .map_err(|_| DbError::InvalidOperation("invalid process IPC prefix".into()))?,
        );
        if metadata_len == u32::MAX {
            let length = bytes.get(offset..offset.saturating_add(4)).ok_or_else(|| {
                DbError::InvalidOperation("truncated process IPC continuation".into())
            })?;
            offset += 4;
            metadata_len = u32::from_le_bytes(length.try_into().map_err(|_| {
                DbError::InvalidOperation("invalid process IPC continuation".into())
            })?);
        }
        if metadata_len == 0 {
            if offset != bytes.len() || message_count != 2 {
                return Err(DbError::InvalidOperation(
                    "noncanonical process IPC ending".into(),
                ));
            }
            return Ok(());
        }
        let metadata_end = offset
            .checked_add(metadata_len as usize)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| DbError::InvalidOperation("truncated process IPC metadata".into()))?;
        let message =
            arrow_ipc::root_as_message(&bytes[offset..metadata_end]).map_err(|error| {
                DbError::InvalidOperation(format!("invalid process IPC metadata: {error}"))
            })?;
        offset = metadata_end;
        let body_len = usize::try_from(message.bodyLength())
            .map_err(|_| DbError::InvalidOperation("invalid process IPC body length".into()))?;
        offset = offset
            .checked_add(body_len)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(|| DbError::InvalidOperation("truncated process IPC body".into()))?;
        match (message_count, message.header_type()) {
            (0, arrow_ipc::MessageHeader::Schema) if body_len == 0 => {}
            (1, arrow_ipc::MessageHeader::RecordBatch) => {
                let batch = message.header_as_record_batch().ok_or_else(|| {
                    DbError::InvalidOperation("missing process IPC record batch header".into())
                })?;
                if batch.compression().is_some() {
                    return Err(DbError::InvalidOperation(
                        "compressed process IPC is unsupported".into(),
                    ));
                }
            }
            _ => {
                return Err(DbError::InvalidOperation(
                    "unexpected process IPC message".into(),
                ))
            }
        }
        message_count += 1;
    }
}

fn ipc_error(action: &str, error: &ArrowError) -> DbError {
    DbError::InvalidOperation(format!("{action} process worker batch: {error}"))
}

fn invalid(problem: &str) -> DbError {
    DbError::InvalidOperation(format!("process worker protocol: {problem}"))
}
