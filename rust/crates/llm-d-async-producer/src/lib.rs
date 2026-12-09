//! Producer side of the llm-d-async dispatch protocol, wire-compatible with the Go worker v1.1.0
//! on its Redis sorted-set and Postgres transports, behind one [`producer::Producer`] trait.
//!
//! A caller submits [`wire::Request`]s, may cancel them by id, and collects
//! [`wire::ResultMessage`]s through leased deliveries it acknowledges once recorded.

mod base64;
pub mod clock;
pub mod producer;
pub mod redis_sortedset;
pub mod sql;
pub mod wire;
