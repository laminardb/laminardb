//! Instance operations endpoints: health, readiness, Prometheus metrics, hot reload.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use serde::Serialize;
use tracing::warn;

use crate::reload::{self, ReloadStatus};

use super::error_response;
use super::state::AppState;

/// Health check response.
#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    pipeline_state: &'static str,
}

pub(super) async fn health_check(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let pipeline_state = state.db.pipeline_state();
    let status = if pipeline_state == "Stopped" {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    };

    (
        status,
        Json(HealthResponse {
            status: if status == StatusCode::OK {
                "healthy"
            } else {
                "unhealthy"
            },
            version: env!("CARGO_PKG_VERSION"),
            pipeline_state,
        }),
    )
}

pub(super) async fn readiness_check(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    if let Some(reason) = state.serving_rejection() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, reason).into_response();
    }
    let pipeline_state = state.db.pipeline_state();
    if state.pipeline_is_ready() {
        (
            StatusCode::OK,
            Json(HealthResponse {
                status: "ready",
                version: env!("CARGO_PKG_VERSION"),
                pipeline_state,
            }),
        )
            .into_response()
    } else {
        // Generic on the unauthenticated probe — the fault reason (which may echo
        // SQL/connector config) is exposed only on the authed status endpoint.
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("pipeline is {pipeline_state}, not Running"),
        )
        .into_response()
    }
}

pub(super) async fn prometheus_metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Update uptime gauge on each scrape — cheap, and always fresh.
    #[allow(clippy::cast_possible_wrap)]
    state
        .server_metrics
        .uptime_seconds
        .set(state.db.uptime().as_secs() as i64);

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        crate::metrics::render(&state.registry),
    )
}

pub(super) async fn handle_reload(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let guard = match state.reload_guard.try_acquire() {
        Some(g) => g,
        None => {
            return error_response(StatusCode::CONFLICT, "a reload is already in progress")
                .into_response();
        }
    };

    // Load and validate the new config
    let new_config = match crate::config::load_config(&state.config_path) {
        Ok(c) => c,
        Err(e) => {
            warn!("Reload failed: config error: {e}");
            return error_response(StatusCode::BAD_REQUEST, e.to_string()).into_response();
        }
    };

    // Diff against current config
    // Tight guard scope so the `!Send` parking_lot guard doesn't cross
    // the next `.await`.
    let diff = {
        let current = state.current_config.read();
        reload::diff_configs(&current, &new_config)
    };

    if diff.is_empty() && diff.warnings.is_empty() {
        return Json(reload::ReloadResult {
            success: true,
            applied: vec![],
            failed: vec![],
            warnings: vec!["no changes detected".to_string()],
            topology_migration: None,
        })
        .into_response();
    }

    // A client that disconnects must not leave the reload half done.
    let reload = tokio::spawn(async move {
        let _guard = guard;
        let reload = reload::apply_config_reload(
            &state.db,
            &state.current_config,
            new_config,
            &diff,
            #[cfg(feature = "process-remote")]
            state.process_workers.as_deref(),
        )
        .await;
        state.server_metrics.reload_total.inc();
        reload.log("Configuration reload");
        reload
    });
    let reload = match reload.await {
        Ok(reload) => reload,
        Err(error) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("the reload ended early: {error}"),
            )
            .into_response();
        }
    };
    let status = match reload.status {
        ReloadStatus::Applied => StatusCode::OK,
        ReloadStatus::PartiallyApplied => StatusCode::MULTI_STATUS,
        ReloadStatus::Refused => StatusCode::CONFLICT,
        ReloadStatus::NotStarted | ReloadStatus::Terminal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(reload.result)).into_response()
}
