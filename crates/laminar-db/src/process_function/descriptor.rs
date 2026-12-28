#[cfg(feature = "cluster")]
use std::collections::BTreeMap;

use laminar_core::checkpoint::canonical_json_sha256;
use laminar_core::state::PARTITIONING_ABI_VERSION;
use serde::{Deserialize, Serialize};

use super::schema::{schema_from_canonical_fields, CanonicalField};
use super::{
    canonical_fields, ProcessFunctionDescriptor, ProcessFunctionLimits, ProcessRuntime,
    RecordErrorPolicy, STATE_CODEC_VERSION,
};
use crate::error::DbError;

/// Version of the canonical manifest that [`ProcessFunctionDescriptor::to_manifest_json`] writes.
pub const MANIFEST_VERSION: u32 = 2;
pub(crate) const MAX_MANIFEST_BYTES: usize = 64 * 1024;
/// Version of the worker protocol in `proto/process_worker.proto`.
const PROTOCOL_VERSION: u32 = 2;

/// Read first, so a manifest of another version is refused for its version, not for its fields.
#[derive(Deserialize)]
struct ManifestVersion {
    version: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    protocol_version: u32,
    runtime: String,
    function_id: String,
    pipeline_state_id: String,
    implementation_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    handler_function: Option<String>,
    input_schema: Vec<CanonicalField>,
    output_schema: Vec<CanonicalField>,
    key_columns: Vec<String>,
    partitioning_abi: u16,
    event_time_column: String,
    output_event_time_column: String,
    record_error_policy: RecordErrorPolicy,
    state_schema: Vec<CanonicalField>,
    timer_names: Vec<String>,
    limits: ProcessFunctionLimits,
}

/// What stored state depends on. A new version of a function that changes nothing here continues
/// the state of the previous one.
#[derive(Serialize)]
struct StateContract<'a> {
    function_id: &'a str,
    pipeline_state_id: &'a str,
    input_schema: Vec<CanonicalField>,
    output_schema: Vec<CanonicalField>,
    key_columns: &'a [String],
    partitioning_abi: u16,
    event_time_column: &'a str,
    output_event_time_column: &'a str,
    state_schema: Vec<CanonicalField>,
    state_codec_version: u32,
}

impl Manifest {
    fn from_descriptor(descriptor: &ProcessFunctionDescriptor) -> Result<Self, DbError> {
        let (runtime, handler_function) = match &descriptor.runtime {
            ProcessRuntime::NativeRust => ("trusted_native_rust", None),
            ProcessRuntime::RemoteRust => ("remote_rust", None),
            ProcessRuntime::RemotePython { handler_function } => {
                ("remote_python", Some(handler_function.clone()))
            }
        };
        Ok(Self {
            version: MANIFEST_VERSION,
            protocol_version: PROTOCOL_VERSION,
            runtime: runtime.into(),
            function_id: descriptor.function_id.clone(),
            pipeline_state_id: descriptor.pipeline_state_id.clone(),
            implementation_digest: descriptor.implementation_digest.clone(),
            handler_function,
            input_schema: canonical_fields(&descriptor.input_schema)?,
            output_schema: canonical_fields(&descriptor.output_schema)?,
            key_columns: descriptor.key_columns.clone(),
            partitioning_abi: PARTITIONING_ABI_VERSION,
            event_time_column: descriptor.event_time_column.clone(),
            output_event_time_column: descriptor.output_event_time_column.clone(),
            record_error_policy: descriptor.record_error_policy,
            state_schema: canonical_fields(&descriptor.state_schema)?,
            timer_names: descriptor.timer_names.clone(),
            limits: descriptor.limits,
        })
    }

    fn into_descriptor(self) -> Result<ProcessFunctionDescriptor, DbError> {
        if self.protocol_version != PROTOCOL_VERSION
            || self.partitioning_abi != PARTITIONING_ABI_VERSION
        {
            return Err(DbError::Unsupported(
                "unsupported process function manifest contract".into(),
            ));
        }
        let runtime = match (self.runtime.as_str(), self.handler_function) {
            ("trusted_native_rust", None) => ProcessRuntime::NativeRust,
            ("remote_rust", None) => ProcessRuntime::RemoteRust,
            ("remote_python", Some(handler_function)) => {
                ProcessRuntime::RemotePython { handler_function }
            }
            ("trusted_native_rust" | "remote_rust" | "remote_python", _) => {
                return Err(DbError::InvalidOperation(
                    "a remote_python process manifest must name its handler_function, and no \
                     other runtime may"
                        .into(),
                ))
            }
            _ => {
                return Err(DbError::Unsupported(
                    "unsupported process function runtime".into(),
                ))
            }
        };
        let descriptor = ProcessFunctionDescriptor {
            runtime,
            function_id: self.function_id,
            pipeline_state_id: self.pipeline_state_id,
            implementation_digest: self.implementation_digest,
            input_schema: schema_from_canonical_fields(self.input_schema)?,
            output_schema: schema_from_canonical_fields(self.output_schema)?,
            key_columns: self.key_columns,
            event_time_column: self.event_time_column,
            output_event_time_column: self.output_event_time_column,
            state_schema: schema_from_canonical_fields(self.state_schema)?,
            timer_names: self.timer_names,
            limits: self.limits,
            record_error_policy: self.record_error_policy,
        };
        super::operator::validate_descriptor(&descriptor)?;
        Ok(descriptor)
    }
}

impl ProcessFunctionDescriptor {
    /// Encode the validated function contract as canonical UTF-8 JSON, the form that packages and
    /// workers exchange.
    ///
    /// # Errors
    /// Rejects unsupported schemas or invalid descriptor fields.
    pub fn to_manifest_json(&self) -> Result<Vec<u8>, DbError> {
        super::operator::validate_descriptor(self)?;
        let bytes = serde_json::to_vec(&Manifest::from_descriptor(self)?).map_err(|error| {
            DbError::InvalidOperation(format!("encode process manifest: {error}"))
        })?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(DbError::InvalidOperation(
                "process manifest exceeds 64 KiB".into(),
            ));
        }
        Ok(bytes)
    }

    /// Decode and validate a function manifest. Unknown fields and unsupported semantics
    /// fail closed; the caller must separately bind the implementation digest to trusted code.
    ///
    /// # Errors
    /// Rejects malformed, oversized or incompatible manifests.
    pub fn from_manifest_json(bytes: &[u8]) -> Result<Self, DbError> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(DbError::InvalidOperation(
                "process manifest exceeds 64 KiB".into(),
            ));
        }
        let decode_error = |error: serde_json::Error| {
            DbError::InvalidOperation(format!("decode process manifest: {error}"))
        };
        let ManifestVersion { version } = serde_json::from_slice(bytes).map_err(decode_error)?;
        if version != MANIFEST_VERSION {
            return Err(DbError::Unsupported(format!(
                "process manifest version {version} is not supported; this release reads version \
                 {MANIFEST_VERSION}"
            )));
        }
        serde_json::from_slice::<Manifest>(bytes)
            .map_err(decode_error)?
            .into_descriptor()
    }

    pub(crate) fn state_contract_sha256(&self) -> Result<String, DbError> {
        canonical_json_sha256(&StateContract {
            function_id: &self.function_id,
            pipeline_state_id: &self.pipeline_state_id,
            input_schema: canonical_fields(&self.input_schema)?,
            output_schema: canonical_fields(&self.output_schema)?,
            key_columns: &self.key_columns,
            partitioning_abi: PARTITIONING_ABI_VERSION,
            event_time_column: &self.event_time_column,
            output_event_time_column: &self.output_event_time_column,
            state_schema: canonical_fields(&self.state_schema)?,
            state_codec_version: STATE_CODEC_VERSION,
        })
        .map_err(|error| {
            DbError::InvalidOperation(format!("encode process state contract: {error}"))
        })
    }
}

/// Digest of the manifests of a deployment's process functions, by output name, and of the state
/// format. The nodes of a cluster compare it, because they must all run the same handlers with the
/// same limits and read the state that any of them wrote.
///
/// # Errors
/// Rejects a descriptor that has no valid manifest.
#[cfg(feature = "cluster")]
pub fn manifests_sha256<'a>(
    functions: impl IntoIterator<Item = (&'a str, &'a ProcessFunctionDescriptor)>,
) -> Result<String, DbError> {
    let manifests = functions
        .into_iter()
        .map(|(output_name, descriptor)| Ok((output_name, Manifest::from_descriptor(descriptor)?)))
        .collect::<Result<BTreeMap<_, _>, DbError>>()?;
    canonical_json_sha256(&(super::WAITING_ROWS_CODEC_VERSION, manifests))
        .map_err(|error| DbError::InvalidOperation(format!("encode process manifests: {error}")))
}
