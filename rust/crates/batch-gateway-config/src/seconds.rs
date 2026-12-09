//! Serde helper for durations written as whole seconds, used as
//! `#[serde(with = "batch_gateway_config::seconds")]`.

use std::time::Duration;

use serde::{Deserialize, Deserializer};

/// Read whole seconds.
///
/// # Errors
///
/// Returns the deserializer's error when the value is not an unsigned
/// integer.
pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    u64::deserialize(deserializer).map(Duration::from_secs)
}
