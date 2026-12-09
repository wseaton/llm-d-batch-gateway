//! Worker configuration as read from the configuration file, and its
//! validated form.

use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use batch_gateway_core::{
    files::{contracts::InvalidField, model::FileExpiration},
    secret::Secret,
};
use serde::Deserialize;

/// Worker configuration. Durations are in milliseconds.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    /// Batches one worker processes at a time.
    #[serde(default = "default_max_concurrent_batches")]
    pub max_concurrent_batches: u32,
    /// Pause between claim attempts while there is room for more batches.
    #[serde(default = "default_claim_interval_ms")]
    pub claim_interval_ms: u64,
    /// Lifetime of a batch lease from its last renewal.
    #[serde(default = "default_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    /// Pause between lease renewals; less than half the lease lifetime.
    #[serde(default = "default_lease_renew_interval_ms")]
    pub lease_renew_interval_ms: u64,
    /// Pause between progress checks of a batch waiting for results.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Pause before retrying a step that failed on a transient error.
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    /// Input file limits.
    #[serde(default)]
    pub ingest: IngestConfig,
    /// Dispatch settings.
    #[serde(default)]
    pub dispatch: DispatchConfig,
    /// Result collection settings.
    #[serde(default)]
    pub results: ResultsConfig,
    /// Output file settings.
    #[serde(default)]
    pub output: OutputConfig,
    /// Model to queue routing.
    pub routing: RoutingConfig,
    /// The llm-d-async transport.
    pub transport: TransportConfig,
}

/// Input file limits.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IngestConfig {
    /// Most request lines in one input file.
    pub max_lines: u64,
    /// Most bytes in one input line, without its line terminator.
    pub max_line_bytes: usize,
    /// Most validation errors recorded on a failed batch.
    pub max_recorded_errors: usize,
    /// Lines recorded per ledger insert.
    pub insert_chunk: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_lines: 50_000,
            max_line_bytes: 8 << 20,
            max_recorded_errors: 100,
            insert_chunk: 1_000,
        }
    }
}

/// Dispatch settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DispatchConfig {
    /// Lines submitted per round.
    pub chunk_size: u32,
    /// Tokens a line may be given before it fails with `dispatch_failed`.
    pub max_submit_attempts: u32,
}

impl Default for DispatchConfig {
    fn default() -> Self {
        Self {
            chunk_size: 500,
            max_submit_attempts: 5,
        }
    }
}

/// Result collection settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResultsConfig {
    /// Concurrent receive loops on the shared result route.
    pub collectors: u32,
    /// Most results leased per receive.
    pub receive_batch: u32,
    /// Longest wait of one receive for its first result.
    pub receive_wait_ms: u64,
    /// Response bodies larger than this go to the byte store.
    pub spill_threshold_bytes: usize,
    /// Byte-store prefix of spilled bodies.
    pub spill_prefix: String,
}

impl Default for ResultsConfig {
    fn default() -> Self {
        Self {
            collectors: 1,
            receive_batch: 100,
            receive_wait_ms: 1_000,
            spill_threshold_bytes: 256 << 10,
            spill_prefix: "batch-results".to_owned(),
        }
    }
}

/// Output file settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OutputConfig {
    /// Expiration of output and error files of batches that set none, in
    /// seconds.
    pub default_expires_after_seconds: u32,
    /// Ledger lines read per output page.
    pub page_size: u32,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            default_expires_after_seconds: 2_592_000,
            page_size: 1_000,
        }
    }
}

/// Model to queue routing.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutingConfig {
    /// Route of each model, by the `model` of the request body.
    #[serde(default)]
    pub models: BTreeMap<String, RouteConfig>,
    /// Route of lines whose model has no route of its own.
    #[serde(default)]
    pub default_route: Option<RouteConfig>,
    /// Send the batch tenant as the fairness ID of every request.
    #[serde(default = "default_true")]
    pub fairness_id_from_tenant: bool,
}

/// Where requests for a model go.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    /// llm-d-async request queue.
    pub queue: String,
    /// Inference objective sent with every request.
    #[serde(default)]
    pub inference_objective: Option<String>,
}

/// The llm-d-async transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TransportConfig {
    /// The Redis sorted-set transport.
    Redis(RedisTransportConfig),
    /// The Postgres transport.
    Sql(SqlTransportConfig),
}

/// The Redis sorted-set transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisTransportConfig {
    /// Redis URL with credentials.
    pub url: Secret,
    /// Result route every worker replica receives from.
    pub result_queue: String,
    /// Lease of a received result.
    #[serde(default = "default_result_lease_ms")]
    pub result_lease_ms: u64,
    /// Pause between checks of an empty result route.
    #[serde(default = "default_transport_poll_ms")]
    pub reclaim_interval_ms: u64,
    /// Timeout of one Redis round trip.
    #[serde(default = "default_response_timeout_ms")]
    pub response_timeout_ms: u64,
}

/// The Postgres transport.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlTransportConfig {
    /// Postgres URL with credentials.
    pub url: Secret,
    /// Result route every worker replica receives from.
    pub result_queue: String,
    /// Lease of a received result.
    #[serde(default = "default_result_lease_ms")]
    pub result_lease_ms: u64,
    /// Pause between checks of an empty result route.
    #[serde(default = "default_transport_poll_ms")]
    pub poll_interval_ms: u64,
    /// Most connections of each producer pool.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
}

const fn default_max_concurrent_batches() -> u32 {
    4
}

const fn default_claim_interval_ms() -> u64 {
    1_000
}

const fn default_lease_ttl_ms() -> u64 {
    60_000
}

const fn default_lease_renew_interval_ms() -> u64 {
    15_000
}

const fn default_poll_interval_ms() -> u64 {
    1_000
}

const fn default_retry_backoff_ms() -> u64 {
    1_000
}

const fn default_result_lease_ms() -> u64 {
    300_000
}

const fn default_transport_poll_ms() -> u64 {
    1_000
}

const fn default_response_timeout_ms() -> u64 {
    5_000
}

const fn default_max_connections() -> u32 {
    8
}

const fn default_true() -> bool {
    true
}

/// A configuration value is unusable.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// A value that must be positive is zero.
    #[error("{0} must be positive")]
    Zero(&'static str),
    /// Leases would lapse between renewals.
    #[error("lease_renew_interval_ms must be less than half of lease_ttl_ms")]
    RenewInterval,
    /// No model and no default route is configured.
    #[error("routing must configure at least one route")]
    NoRoutes,
    /// A route or the result route names an empty queue.
    #[error("queue names must not be empty")]
    EmptyQueue,
    /// The default output expiration is out of range.
    #[error("output.default_expires_after_seconds is invalid")]
    OutputExpiration(#[source] InvalidField),
    /// The spill prefix is empty or not a valid object path.
    #[error("results.spill_prefix must be a non-empty object path")]
    SpillPrefix,
}

/// Validated timing and limits.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    /// Batches processed at a time.
    pub(crate) max_concurrent_batches: NonZeroUsize,
    /// Pause between claims.
    pub(crate) claim_interval: Duration,
    /// Lease lifetime.
    pub(crate) lease_ttl: Duration,
    /// Pause between renewals.
    pub(crate) renew_interval: Duration,
    /// Pause between progress checks.
    pub(crate) poll_interval: Duration,
    /// Pause before retrying a failed step.
    pub(crate) retry_backoff: Duration,
    /// Input limits.
    pub(crate) ingest: IngestConfig,
    /// Lines per dispatch round.
    pub(crate) chunk_size: u32,
    /// Tokens per line.
    pub(crate) max_submit_attempts: u32,
    /// Receive loops.
    pub(crate) collectors: u32,
    /// Results per receive.
    pub(crate) receive_batch: NonZeroUsize,
    /// Receive wait.
    pub(crate) receive_wait: Duration,
    /// Spill threshold.
    pub(crate) spill_threshold: usize,
    /// Default output expiration.
    pub(crate) output_expiration: FileExpiration,
    /// Ledger lines per output page.
    pub(crate) page_size: u32,
}

/// `value` if it is positive.
fn positive<T: Default + PartialEq>(value: T, name: &'static str) -> Result<T, ConfigError> {
    if value == T::default() {
        Err(ConfigError::Zero(name))
    } else {
        Ok(value)
    }
}

impl WorkerConfig {
    /// Validate the timing and limits.
    pub(crate) fn settings(&self) -> Result<Settings, ConfigError> {
        let lease_ttl = Duration::from_millis(positive(self.lease_ttl_ms, "lease_ttl_ms")?);
        let renew_interval = Duration::from_millis(positive(
            self.lease_renew_interval_ms,
            "lease_renew_interval_ms",
        )?);
        if renew_interval.saturating_mul(2) >= lease_ttl {
            return Err(ConfigError::RenewInterval);
        }
        positive(self.ingest.max_lines, "ingest.max_lines")?;
        positive(self.ingest.max_line_bytes, "ingest.max_line_bytes")?;
        positive(
            self.ingest.max_recorded_errors,
            "ingest.max_recorded_errors",
        )?;
        positive(self.ingest.insert_chunk, "ingest.insert_chunk")?;
        positive(
            self.results.spill_threshold_bytes,
            "results.spill_threshold_bytes",
        )?;
        if self.routing.models.is_empty() && self.routing.default_route.is_none() {
            return Err(ConfigError::NoRoutes);
        }
        if self
            .routing
            .default_route
            .iter()
            .chain(self.routing.models.values())
            .any(|route| route.queue.is_empty())
        {
            return Err(ConfigError::EmptyQueue);
        }
        let non_zero = |value: u32, name: &'static str| {
            usize::try_from(positive(value, name)?)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or(ConfigError::Zero(name))
        };
        Ok(Settings {
            max_concurrent_batches: non_zero(
                self.max_concurrent_batches,
                "max_concurrent_batches",
            )?,
            claim_interval: Duration::from_millis(positive(
                self.claim_interval_ms,
                "claim_interval_ms",
            )?),
            lease_ttl,
            renew_interval,
            poll_interval: Duration::from_millis(positive(
                self.poll_interval_ms,
                "poll_interval_ms",
            )?),
            retry_backoff: Duration::from_millis(positive(
                self.retry_backoff_ms,
                "retry_backoff_ms",
            )?),
            ingest: self.ingest.clone(),
            chunk_size: positive(self.dispatch.chunk_size, "dispatch.chunk_size")?,
            max_submit_attempts: positive(
                self.dispatch.max_submit_attempts,
                "dispatch.max_submit_attempts",
            )?,
            collectors: positive(self.results.collectors, "results.collectors")?,
            receive_batch: non_zero(self.results.receive_batch, "results.receive_batch")?,
            receive_wait: Duration::from_millis(positive(
                self.results.receive_wait_ms,
                "results.receive_wait_ms",
            )?),
            spill_threshold: self.results.spill_threshold_bytes,
            output_expiration: FileExpiration::try_from(self.output.default_expires_after_seconds)
                .map_err(ConfigError::OutputExpiration)?,
            page_size: positive(self.output.page_size, "output.page_size")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::config::{ConfigError, TransportConfig, WorkerConfig};

    fn parse(yaml_json: serde_json::Value) -> Result<WorkerConfig, serde_json::Error> {
        serde_json::from_value(yaml_json)
    }

    fn minimal() -> serde_json::Value {
        serde_json::json!({
            "routing": {"models": {"m": {"queue": "q"}}},
            "transport": {"kind": "redis", "url": "redis://h/0", "result_queue": "r"},
        })
    }

    #[test]
    fn defaults_apply_and_validate() {
        let config = parse(minimal()).unwrap();
        let settings = config.settings().unwrap();
        assert_eq!(settings.max_concurrent_batches.get(), 4);
        assert_eq!(settings.lease_ttl, Duration::from_secs(60));
        assert_eq!(settings.renew_interval, Duration::from_secs(15));
        assert_eq!(settings.claim_interval, Duration::from_secs(1));
        assert_eq!(settings.poll_interval, Duration::from_secs(1));
        assert_eq!(settings.retry_backoff, Duration::from_secs(1));
        assert_eq!(settings.ingest.max_lines, 50_000);
        assert_eq!(settings.ingest.max_line_bytes, 8 << 20);
        assert_eq!(settings.ingest.max_recorded_errors, 100);
        assert_eq!(settings.chunk_size, 500);
        assert_eq!(settings.max_submit_attempts, 5);
        assert_eq!(settings.collectors, 1);
        assert_eq!(settings.receive_batch.get(), 100);
        assert_eq!(settings.spill_threshold, 256 << 10);
        assert_eq!(settings.output_expiration.seconds(), 2_592_000);
        assert!(config.routing.fairness_id_from_tenant);
        let TransportConfig::Redis(redis) = &config.transport else {
            panic!("redis transport");
        };
        assert_eq!(redis.result_lease_ms, 300_000);
        assert_eq!(redis.url.expose(), "redis://h/0");
        assert!(!format!("{config:?}").contains("redis://h/0"));
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let mut value = minimal();
        value["lease_ttl"] = 5.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["ingest"] = serde_json::json!({"max_lines": 1, "bogus": 1});
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["transport"]["bogus"] = 1.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["routing"]["models"]["m"]["bogus"] = 1.into();
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["transport"]["kind"] = "kafka".into();
        assert!(parse(value).is_err());
    }

    #[test]
    fn invalid_values_are_rejected() {
        let cases: [(&str, serde_json::Value, &str); 8] = [
            ("lease_ttl_ms", 0.into(), "lease_ttl_ms must be positive"),
            ("lease_renew_interval_ms", 30_000.into(), "less than half"),
            ("max_concurrent_batches", 0.into(), "max_concurrent_batches"),
            ("poll_interval_ms", 0.into(), "poll_interval_ms"),
            ("routing", serde_json::json!({}), "at least one route"),
            (
                "routing",
                serde_json::json!({"default_route": {"queue": ""}}),
                "queue names",
            ),
            (
                "output",
                serde_json::json!({"default_expires_after_seconds": 10}),
                "default_expires_after_seconds",
            ),
            (
                "dispatch",
                serde_json::json!({"chunk_size": 0}),
                "chunk_size",
            ),
        ];
        for (field, value, message) in cases {
            let mut config = minimal();
            config[field] = value;
            let error: ConfigError = parse(config).unwrap().settings().unwrap_err();
            assert!(error.to_string().contains(message), "{field}: {error}");
        }
    }

    #[test]
    fn sql_transport_parses() {
        let mut value = minimal();
        value["transport"] = serde_json::json!({
            "kind": "sql",
            "url": "postgres://u:p@h/db",
            "result_queue": "r",
            "max_connections": 2,
        });
        let config = parse(value).unwrap();
        let TransportConfig::Sql(sql) = &config.transport else {
            panic!("sql transport");
        };
        assert_eq!(sql.max_connections, 2);
        assert_eq!(sql.poll_interval_ms, 1_000);
    }
}
