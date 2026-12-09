//! Configuration shared by the `batch-gateway` binary and the praxis
//! filters: the `api` limits, `tenancy`, `postgres`, `store`, `files`,
//! `batches` and `sealing` sections, secret overrides from the environment,
//! validation into typed settings, and the construction of the services
//! both adapters serve.
//!
//! An adapter embeds [`sections::SharedConfig`] with `#[serde(flatten)]` in
//! its document, which denies unknown fields, and reads that document with
//! [`sections::from_str`] so errors in the shared sections keep their
//! location. [`sections::ApiLimits`] is the adapter's `api` section, or is
//! flattened into it when the section has keys of its own.

pub mod seconds;
pub mod secrets;
pub mod sections;
pub mod services;
