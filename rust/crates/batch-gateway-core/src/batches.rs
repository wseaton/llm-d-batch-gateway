//! The OpenAI Batch API: wire contracts, domain model, the catalog boundary,
//! the service that validates and records batches, and the ownership and
//! ledger boundaries of the batch worker.

pub mod catalog;
pub mod completion_window;
pub mod contracts;
pub mod endpoint;
pub mod headers;
pub mod ledger;
pub mod mapping;
pub mod metadata;
pub mod model;
pub mod ownership;
pub mod service;
pub mod signals;
