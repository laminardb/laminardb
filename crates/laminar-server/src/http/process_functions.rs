//! Read-only inspection of startup-bound process functions.

use std::sync::Arc;

use axum::extract::State;
use axum::Json;
use serde::Serialize;

use laminar_db::process_function::{ProcessRuntime, MANIFEST_VERSION};

use super::state::AppState;

#[derive(Serialize)]
pub(super) struct ProcessFunctionResponse {
    output: String,
    source: String,
    function_id: String,
    pipeline_state_id: String,
    descriptor_version: u32,
    implementation_digest: String,
    runtime: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    handler_function: Option<String>,
}

pub(super) async fn list_process_functions(
    State(state): State<Arc<AppState>>,
) -> Json<Vec<ProcessFunctionResponse>> {
    let functions = state
        .db
        .process_functions()
        .into_iter()
        .map(|binding| {
            let (runtime, handler_function) = match binding.descriptor.runtime {
                ProcessRuntime::NativeRust => ("native_rust", None),
                ProcessRuntime::RemoteRust => ("remote_rust", None),
                ProcessRuntime::RemotePython { handler_function } => {
                    ("remote_python", Some(handler_function))
                }
            };
            ProcessFunctionResponse {
                output: binding.output_name,
                source: binding.source_name,
                function_id: binding.descriptor.function_id,
                pipeline_state_id: binding.descriptor.pipeline_state_id,
                descriptor_version: MANIFEST_VERSION,
                implementation_digest: binding.descriptor.implementation_digest,
                runtime,
                handler_function,
            }
        })
        .collect();
    Json(functions)
}
