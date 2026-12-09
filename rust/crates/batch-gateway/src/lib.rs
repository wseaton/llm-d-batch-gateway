//! The `batch-gateway` binary's library: configuration, the axum adapter of
//! the API role, the observability listener, the gc role, metrics, tracing
//! and process lifecycle.

pub mod app;
pub mod config;
pub mod gc;
pub mod http;
pub mod listener;
pub mod metrics;
pub mod observability;
pub mod shutdown;
pub mod store;
pub mod telemetry;
