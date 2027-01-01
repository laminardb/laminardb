//! Outputs of a process function besides its main one.

use arrow_schema::SchemaRef;
use laminar_core::checkpoint::canonical_json_sha256;
use serde::Serialize;

use super::dead_letter::{self, DEAD_LETTER_OUTPUT};
use super::{
    canonical_fields, CanonicalField, LateRowPolicy, ProcessFunctionDescriptor,
    ProcessFunctionRegistration, RecordErrorPolicy,
};
use crate::error::DbError;

/// Each output is a stream of its own, which the graph visits in every cycle.
const MAX_NAMED_OUTPUTS: usize = 16;
const MAX_STREAM_NAME_BYTES: usize = 128;

/// An output that a handler can write besides the main one. It is published as the stream
/// `<main output>_<name>`, which sinks, views and queries read like any other.
#[derive(Clone, Debug)]
pub struct NamedOutput {
    /// Lowercase SQL identifier, different from [`DEAD_LETTER_OUTPUT`].
    pub name: String,
    /// Exact append-only schema.
    pub schema: SchemaRef,
    /// UTC microsecond timestamp column; a row may not precede its activation.
    pub event_time_column: String,
}

/// A stream that a process function publishes.
pub(crate) struct OutputStream {
    pub(crate) name: String,
    pub(crate) schema: SchemaRef,
    /// `None` for the dead letters, which are not in event-time order.
    pub(crate) event_time_column: Option<String>,
}

impl OutputStream {
    pub(crate) fn is_dead_letter(&self) -> bool {
        self.event_time_column.is_none()
    }

    /// Digest of what a side output is bound to by the pipeline identity and by the catalog of a
    /// cluster. The state contract binds the main output.
    pub(crate) fn contract_sha256(&self) -> Result<String, DbError> {
        #[derive(Serialize)]
        struct SideOutputContract<'a> {
            schema: Vec<CanonicalField>,
            event_time_column: Option<&'a str>,
        }
        let contract = SideOutputContract {
            schema: canonical_fields(&self.schema)?,
            event_time_column: self.event_time_column.as_deref(),
        };
        canonical_json_sha256(&contract)
            .map_err(|error| DbError::InvalidOperation(format!("encode process output: {error}")))
    }
}

impl ProcessFunctionDescriptor {
    pub(crate) fn writes_dead_letters(&self) -> bool {
        self.record_error_policy == RecordErrorPolicy::DeadLetter
            || self.late_row_policy == LateRowPolicy::DeadLetter
    }

    /// The streams of a function besides its main one: the named outputs, then the dead letters.
    pub(crate) fn side_outputs<'a>(
        &'a self,
        main_output: &'a str,
    ) -> impl Iterator<Item = OutputStream> + 'a {
        let named = self.named_outputs.iter().map(move |output| OutputStream {
            name: format!("{main_output}_{}", output.name),
            schema: SchemaRef::clone(&output.schema),
            event_time_column: Some(output.event_time_column.clone()),
        });
        let dead_letters = self.writes_dead_letters().then(|| OutputStream {
            name: format!("{main_output}_{DEAD_LETTER_OUTPUT}"),
            schema: dead_letter::schema(self),
            event_time_column: None,
        });
        named.chain(dead_letters)
    }
}

impl ProcessFunctionRegistration {
    pub(crate) fn side_outputs(&self) -> impl Iterator<Item = OutputStream> + '_ {
        self.descriptor.side_outputs(&self.output_name)
    }

    /// Every stream of the function, the main output first.
    pub(crate) fn output_streams(&self) -> impl Iterator<Item = OutputStream> + '_ {
        let main = OutputStream {
            name: self.output_name.clone(),
            schema: SchemaRef::clone(&self.descriptor.output_schema),
            event_time_column: Some(self.descriptor.output_event_time_column.clone()),
        };
        std::iter::once(main).chain(self.side_outputs())
    }

    pub(crate) fn output_names(&self) -> impl Iterator<Item = String> + '_ {
        self.output_streams().map(|output| output.name)
    }
}

pub(super) fn validate_names(descriptor: &ProcessFunctionDescriptor) -> Result<(), DbError> {
    let outputs = &descriptor.named_outputs;
    if outputs.len() > MAX_NAMED_OUTPUTS {
        return Err(DbError::InvalidOperation(format!(
            "a process function can have at most {MAX_NAMED_OUTPUTS} named outputs"
        )));
    }
    for (index, output) in outputs.iter().enumerate() {
        let name = &output.name;
        if !is_stream_name(name)
            || name == DEAD_LETTER_OUTPUT
            || outputs[..index].iter().any(|earlier| earlier.name == *name)
        {
            return Err(DbError::InvalidOperation(format!(
                "process output name '{name}' is not a lowercase SQL identifier, is repeated, or \
                 is reserved for dead letters"
            )));
        }
    }
    Ok(())
}

pub(super) fn is_stream_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= MAX_STREAM_NAME_BYTES
        && matches!(bytes.next(), Some(b'a'..=b'z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}
