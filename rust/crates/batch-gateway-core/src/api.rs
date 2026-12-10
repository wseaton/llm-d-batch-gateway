//! Transport-neutral HTTP semantics of the nine Files and Batch operations.
//!
//! Every HTTP adapter (the standalone server, a proxy filter) matches the
//! request head with [`routes::match_route`], resolves the caller with
//! [`owner::Tenancy`], and calls one [`service::Api`] method per operation.
//! Each method returns an [`response::ApiResponse`] carrying the status,
//! headers and body to send, so adapters translate types and nothing else.

pub mod body;
pub mod metrics;
pub mod openapi;
pub mod owner;
pub mod query;
pub mod response;
pub mod routes;
pub mod service;
pub mod upload;
