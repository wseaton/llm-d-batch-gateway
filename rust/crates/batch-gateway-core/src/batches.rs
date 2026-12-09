//! The OpenAI Batch API: wire contracts, domain model, the catalog boundary,
//! and the service that validates and records batches.

pub mod catalog;
pub mod completion_window;
pub mod contracts;
pub mod endpoint;
pub mod headers;
pub mod mapping;
pub mod metadata;
pub mod model;
pub mod service;
