//! Filter configuration parsed from Envoy's `filter_config` bytes (YAML or JSON).

use std::time::Duration;

use batch_gateway_config::sections::{
    self, ApiLimits, ServiceSettings, SharedConfig, SharedConfigError,
};
use batch_gateway_core::{
    api::owner::Tenancy,
    sealing::{sealer::EnvelopeSealer, SealingConfigError},
};
use serde::Deserialize;

/// Request size and timeout limits enforced by the Envoy filter.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) request_timeout: Duration,
    pub(crate) max_json_body_bytes: usize,
    pub(crate) upload_body_limit: usize,
}

/// Raw YAML/JSON filter config schema (mirrors `praxis-batch-filters`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFilterConfig {
    #[serde(default)]
    api: ApiLimits,
    #[serde(flatten)]
    shared: SharedConfig,
}

/// Validated configuration of [`crate::filter::BatchGatewayFilterConfig`].
pub(crate) struct FilterConfig {
    pub(crate) settings: ServiceSettings,
    pub(crate) tenancy: Tenancy,
    pub(crate) sealer: EnvelopeSealer,
    pub(crate) limits: Limits,
}

/// Filter configuration error.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ConfigError {
    #[error("filter config is not valid UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("failed to parse filter config: {0}")]
    Parse(#[from] serde_yaml::Error),
    #[error("invalid shared config: {0}")]
    Shared(#[from] SharedConfigError),
    #[error("invalid sealing settings: {0}")]
    Sealing(#[from] SealingConfigError),
}

impl FilterConfig {
    /// Parse and validate YAML or JSON filter configuration.
    pub(crate) fn from_slice(bytes: &[u8]) -> Result<Self, ConfigError> {
        let text = std::str::from_utf8(bytes)?;
        let raw: RawFilterConfig = sections::from_str(text)?;
        let shared = raw.shared.validate(&raw.api)?;
        let tenancy = raw.shared.tenancy.validate(&shared.pass_through_headers)?;
        let sealer = shared.services.sealing.build()?;
        let limits = Limits {
            request_timeout: shared.limits.request_timeout,
            max_json_body_bytes: usize::try_from(shared.limits.max_json_body_bytes)
                .unwrap_or(usize::MAX),
            upload_body_limit: usize::try_from(shared.limits.upload_body_limit)
                .unwrap_or(usize::MAX),
        };
        Ok(Self {
            settings: shared.services,
            tenancy,
            sealer,
            limits,
        })
    }
}
