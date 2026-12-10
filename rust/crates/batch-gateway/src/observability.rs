//! The observability listener: `/health`, `/ready` and `/metrics`.

use std::time::Duration;

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderValue, header},
    response::Response,
    routing::get,
};
use batch_gateway_core::api::response::ApiResponse;
use batch_gateway_postgres::{
    migrations::{self, SchemaCheckError, SchemaTables},
    pool::Database,
};

use crate::{
    http::{HEALTH_PATH, to_response},
    metrics::Metrics,
    shutdown::Shutdown,
};

/// Content type of the Prometheus text exposition.
const METRICS_CONTENT_TYPE: HeaderValue =
    HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8");

/// What the observability handlers read.
#[derive(Clone)]
pub struct ObservabilityState {
    /// Metrics to expose.
    pub metrics: Metrics,
    /// The metadata database.
    pub db: Database,
    /// The tables whose schema version readiness checks.
    pub tables: SchemaTables,
    /// Longest the readiness probe waits for Postgres.
    pub readiness_timeout: Duration,
    /// Readiness turns false once shutdown starts.
    pub shutdown: Shutdown,
}

/// The observability router.
pub fn router(state: ObservabilityState) -> Router {
    Router::new()
        .route(HEALTH_PATH, get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .fallback(not_found)
        .with_state(state)
}

/// Process liveness.
async fn health(State(state): State<ObservabilityState>) -> Response {
    to_response(
        ApiResponse::json(200, &serde_json::json!({"status": "ok"})),
        &state.metrics,
    )
}

/// Readiness: not shutting down, Postgres reachable and the schema at a
/// version this binary serves.
async fn ready(State(state): State<ObservabilityState>) -> Response {
    let (status, reason) = if state.shutdown.is_signalled() {
        (503, Some("shutting down".to_owned()))
    } else {
        match tokio::time::timeout(state.readiness_timeout, schemas_ready(&state)).await {
            Ok(Ok(())) => (200, None),
            Ok(Err(reason)) => (503, Some(reason)),
            Err(_elapsed) => (503, Some("postgres did not answer in time".to_owned())),
        }
    };
    let body = match &reason {
        None => serde_json::json!({"status": "ready"}),
        Some(reason) => serde_json::json!({"status": "not_ready", "reason": reason}),
    };
    to_response(ApiResponse::json(status, &body), &state.metrics)
}

/// Check the schema version in one query.
async fn schemas_ready(state: &ObservabilityState) -> Result<(), String> {
    match migrations::check(&state.db, &state.tables).await {
        Ok(_version) => Ok(()),
        Err(SchemaCheckError::Database(error)) => {
            tracing::warn!(error = %error, "readiness query failed");
            Err("postgres is unavailable".to_owned())
        }
        Err(error) => Err(error.to_string()),
    }
}

/// The Prometheus text exposition.
async fn metrics(State(state): State<ObservabilityState>) -> Response {
    match state.metrics.encode() {
        Ok(text) => {
            let mut response = Response::new(Body::from(text));
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, METRICS_CONTENT_TYPE);
            response
        }
        Err(error) => {
            tracing::error!(error = %error, "failed to encode metrics");
            to_response(ApiResponse::internal_error(), &state.metrics)
        }
    }
}

/// Any other path.
async fn not_found(State(state): State<ObservabilityState>, request: Request) -> Response {
    to_response(
        ApiResponse::unknown_route(request.method().as_str(), request.uri().path()),
        &state.metrics,
    )
}
