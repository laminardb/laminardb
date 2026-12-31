#[cfg(feature = "cluster")]
use std::collections::BTreeMap;
use std::time::Duration;

use laminar_core::checkpoint::canonical_json_sha256;
use laminar_core::state::PARTITIONING_ABI_VERSION;
use serde::{Deserialize, Serialize};

use super::schema::{schema_from_canonical_fields, CanonicalField};
use super::{
    canonical_fields, LateRowPolicy, NamedOutput, ProcessFunctionDescriptor, ProcessFunctionLimits,
    ProcessRuntime, RecordErrorPolicy, STATE_CODEC_VERSION,
};
use crate::error::DbError;

/// Latest version of the canonical manifest, which a function has that uses more than release 0.47
/// knows: named outputs, dead letters, added state columns, processing-time timers or a state TTL.
pub const MANIFEST_VERSION: u32 = 3;
/// The version of every other function, which the workers of release 0.47 can read.
const OLDEST_MANIFEST_VERSION: u32 = 2;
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    named_outputs: Vec<NamedOutputContract>,
    record_error_policy: RecordErrorPolicy,
    #[serde(default, skip_serializing_if = "drops_late_rows")]
    late_row_policy: LateRowPolicy,
    state_schema: Vec<CanonicalField>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    added_state_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    state_ttl_us: Option<u64>,
    timer_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    processing_time_timer_names: Vec<String>,
    limits: ProcessFunctionLimits,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // Serde's signature.
fn drops_late_rows(policy: &LateRowPolicy) -> bool {
    *policy == LateRowPolicy::Drop
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NamedOutputContract {
    name: String,
    schema: Vec<CanonicalField>,
    event_time_column: String,
}

impl NamedOutputContract {
    fn from_output(output: &NamedOutput) -> Result<Self, DbError> {
        Ok(Self {
            name: output.name.clone(),
            schema: canonical_fields(&output.schema)?,
            event_time_column: output.event_time_column.clone(),
        })
    }

    fn into_output(self) -> Result<NamedOutput, DbError> {
        Ok(NamedOutput {
            name: self.name,
            schema: schema_from_canonical_fields(self.schema)?,
            event_time_column: self.event_time_column,
        })
    }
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
    /// Without the added columns, which a stored frame may lack.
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
            version: descriptor.manifest_version(),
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
            named_outputs: descriptor
                .named_outputs
                .iter()
                .map(NamedOutputContract::from_output)
                .collect::<Result<_, _>>()?,
            record_error_policy: descriptor.record_error_policy,
            late_row_policy: descriptor.late_row_policy,
            state_schema: canonical_fields(&descriptor.state_schema)?,
            added_state_columns: descriptor.added_state_columns.clone(),
            state_ttl_us: descriptor.state_ttl_us()?.map(i64::unsigned_abs),
            timer_names: descriptor.timer_names.clone(),
            processing_time_timer_names: descriptor.processing_time_timer_names.clone(),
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
            added_state_columns: self.added_state_columns,
            state_ttl: self.state_ttl_us.map(Duration::from_micros),
            timer_names: self.timer_names,
            processing_time_timer_names: self.processing_time_timer_names,
            limits: self.limits,
            named_outputs: self
                .named_outputs
                .into_iter()
                .map(NamedOutputContract::into_output)
                .collect::<Result<_, _>>()?,
            record_error_policy: self.record_error_policy,
            late_row_policy: self.late_row_policy,
        };
        if self.version != descriptor.manifest_version() {
            return Err(DbError::InvalidOperation(format!(
                "a process manifest has version {MANIFEST_VERSION} exactly when its function has \
                 named outputs, dead letters, added state columns, processing-time timers or a \
                 state TTL"
            )));
        }
        super::operator::validate_descriptor(&descriptor)?;
        Ok(descriptor)
    }
}

impl ProcessFunctionDescriptor {
    /// Version of the manifest that [`Self::to_manifest_json`] writes.
    #[must_use]
    pub fn manifest_version(&self) -> u32 {
        if self.named_outputs.is_empty()
            && !self.writes_dead_letters()
            && self.added_state_columns.is_empty()
            && self.processing_time_timer_names.is_empty()
            && self.state_ttl.is_none()
        {
            OLDEST_MANIFEST_VERSION
        } else {
            MANIFEST_VERSION
        }
    }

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
        if !(OLDEST_MANIFEST_VERSION..=MANIFEST_VERSION).contains(&version) {
            return Err(DbError::Unsupported(format!(
                "process manifest version {version} is not supported; this release reads versions \
                 {OLDEST_MANIFEST_VERSION} and {MANIFEST_VERSION}"
            )));
        }
        serde_json::from_slice::<Manifest>(bytes)
            .map_err(decode_error)?
            .into_descriptor()
    }

    /// The state TTL in the unit of event times.
    pub(super) fn state_ttl_us(&self) -> Result<Option<i64>, DbError> {
        let Some(ttl) = self.state_ttl else {
            return Ok(None);
        };
        match i64::try_from(ttl.as_micros()) {
            Ok(ttl_us) if ttl_us > 0 => Ok(Some(ttl_us)),
            _ => Err(DbError::InvalidOperation(
                "the state_ttl of a process function must be at least a microsecond and fit into \
                 64 bits of them"
                    .into(),
            )),
        }
    }

    /// How many columns of the state every stored frame has.
    pub(super) fn first_state_columns(&self) -> usize {
        let columns = self.state_schema.fields().len();
        columns.saturating_sub(self.added_state_columns.len())
    }

    pub(crate) fn state_contract_sha256(&self) -> Result<String, DbError> {
        let mut state_schema = canonical_fields(&self.state_schema)?;
        state_schema.truncate(self.first_state_columns());
        canonical_json_sha256(&StateContract {
            function_id: &self.function_id,
            pipeline_state_id: &self.pipeline_state_id,
            input_schema: canonical_fields(&self.input_schema)?,
            output_schema: canonical_fields(&self.output_schema)?,
            key_columns: &self.key_columns,
            partitioning_abi: PARTITIONING_ABI_VERSION,
            event_time_column: &self.event_time_column,
            output_event_time_column: &self.output_event_time_column,
            state_schema,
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
    canonical_json_sha256(&(super::OPTIONAL_COLUMNS_CODEC_VERSION, manifests))
        .map_err(|error| DbError::InvalidOperation(format!("encode process manifests: {error}")))
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};

    use crate::process_function::tests::descriptor;

    /// Workers compare the manifest's digest, and checkpoints and catalogs hold the state contract's.
    #[test]
    fn a_function_with_one_output_keeps_the_digests_of_release_0_47() {
        let manifest = Sha256::digest(descriptor().to_manifest_json().unwrap());
        assert_eq!(
            format!("{manifest:x}"),
            "8a976a0ed8f332a55e37664ff6bcd20989e20c91781e11a07cc61200b7a80d31"
        );
        assert_eq!(
            descriptor().state_contract_sha256().unwrap(),
            "dfdc7f3cd80b828ef75fc31612b8657bc6fe3191a57cdf5c0549b3ab57643f92"
        );
    }
}
