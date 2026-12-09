//! The YAML configuration file: schema and defaults, secret overrides from
//! the environment, and validation into typed settings.
//!
//! Secrets can stay out of the file. Each variable below replaces one
//! secret setting; the `_FILE` form names a file whose content is the
//! secret, with one trailing newline removed. Setting both forms of one
//! variable is an error, and an override of a `store` secret requires the
//! matching `store` kind in the file.
//!
//! | Variable | Setting |
//! |---|---|
//! | `BATCH_GATEWAY_POSTGRES_URL` | `postgres.url` |
//! | `BATCH_GATEWAY_S3_SECRET_ACCESS_KEY` | `store.s3.secret_access_key` |
//! | `BATCH_GATEWAY_S3_SESSION_TOKEN` | `store.s3.session_token` |
//! | `BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` | `store.gcs.service_account_key` |

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use batch_gateway_core::{
    api::{
        owner::{Tenancy, TenancyError},
        service::{ApiSettings, ApiSettingsError},
    },
    batches::{
        completion_window::{CompletionWindowBounds, CompletionWindowBoundsError},
        endpoint::{EndpointAllowlist, EndpointError},
        service::default::BatchServiceConfig,
    },
    files::{
        contracts::InvalidField,
        model::FileExpiration,
        service::default::{FileServiceConfig, FileServiceConfigError, MIN_ABANDON_MARGIN},
        store::cloud::{CloudStoreError, GcsSettings, S3Settings},
    },
    sealing::SealingSettings,
};
use batch_gateway_postgres::{
    batches::schema::{DEFAULT_BATCHES_TABLE, batches_table},
    files::schema::{DEFAULT_FILES_TABLE, files_table},
    pool::PostgresSettings,
    schema::{SchemaError, TableName},
};
use serde::Deserialize;
use serde_yaml::{Mapping, Value};

/// A process role.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Serve the Files and Batch HTTP API.
    Api,
    /// Process batches.
    Worker,
    /// Run the garbage collection sweeps.
    Gc,
}

impl Role {
    /// The role name as written in the configuration.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Worker => "worker",
            Self::Gc => "gc",
        }
    }
}

/// The whole configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Roles this process runs; at least one.
    pub roles: BTreeSet<Role>,
    /// The API listener.
    #[serde(default)]
    pub api: ApiConfig,
    /// The health, readiness and metrics listener.
    #[serde(default)]
    pub observability: ObservabilityConfig,
    /// Owner resolution.
    #[serde(default)]
    pub tenancy: TenancyConfig,
    /// The metadata database.
    pub postgres: PostgresSettings,
    /// The byte store of file contents.
    #[serde(with = "serde_yaml::with::singleton_map")]
    pub store: StoreConfig,
    /// The Files API and file lifecycle.
    #[serde(default)]
    pub files: FilesConfig,
    /// The Batch API.
    #[serde(default)]
    pub batches: BatchesConfig,
    /// The garbage collection role.
    #[serde(default)]
    pub gc: GcConfig,
    /// Log output.
    #[serde(default)]
    pub logging: LoggingConfig,
    /// Trace export.
    #[serde(default)]
    pub tracing: TracingConfig,
    /// Encryption at rest of pass-through headers.
    #[serde(default)]
    pub sealing: SealingSettings,
}

/// Settings of the API listener.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ApiConfig {
    /// Listen address.
    pub listen: SocketAddr,
    /// Seconds a request other than an upload may take to produce its
    /// response head.
    #[serde(with = "seconds")]
    pub request_timeout: Duration,
    /// Seconds in-flight requests may take to finish after a shutdown
    /// signal.
    #[serde(with = "seconds")]
    pub shutdown_timeout: Duration,
    /// Largest accepted JSON request body in bytes.
    pub max_json_body_bytes: u64,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 8000)),
            request_timeout: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(30),
            max_json_body_bytes: 1024 * 1024,
        }
    }
}

/// Settings of the observability listener.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ObservabilityConfig {
    /// Listen address of `/health`, `/ready` and `/metrics`.
    pub listen: SocketAddr,
    /// Seconds the readiness probe waits for Postgres.
    #[serde(with = "seconds")]
    pub readiness_timeout: Duration,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([0, 0, 0, 0], 9090)),
            readiness_timeout: Duration::from_secs(2),
        }
    }
}

/// Owner resolution from a trusted header.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct TenancyConfig {
    /// Name of the header carrying the tenant, set by a trusted component
    /// in front of the gateway.
    pub header: String,
    /// Tenant of requests without the header; such requests are rejected
    /// with 401 when unset.
    pub default_tenant: Option<String>,
}

impl Default for TenancyConfig {
    fn default() -> Self {
        Self {
            header: "x-tenant-id".to_owned(),
            default_tenant: None,
        }
    }
}

/// Where file bytes are stored.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum StoreConfig {
    /// A local directory, for a single replica.
    Filesystem(FilesystemStoreConfig),
    /// An S3 or S3-compatible bucket.
    S3(S3Settings),
    /// A Google Cloud Storage bucket.
    Gcs(GcsSettings),
}

/// Settings of the local filesystem byte store.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FilesystemStoreConfig {
    /// Root directory, created if missing.
    pub root: PathBuf,
}

/// Settings of the Files API and file lifecycle. Durations are seconds.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct FilesConfig {
    /// Files table name.
    pub table: String,
    /// Largest uploaded file in bytes.
    pub max_file_bytes: u64,
    /// Bytes every tenant may store.
    pub tenant_quota_bytes: u64,
    /// Bytes an upload request may carry beyond the file: multipart
    /// framing and text fields.
    pub max_form_overhead_bytes: u64,
    /// Time allowed for one upload.
    #[serde(with = "seconds")]
    pub upload_timeout: Duration,
    /// Extra time for upload completion recovery and cleanup.
    #[serde(with = "seconds")]
    pub reconciliation_timeout: Duration,
    /// Age after which a pending upload is treated as abandoned.
    #[serde(with = "seconds")]
    pub abandon_after: Duration,
    /// Slack between the longest write and its abandonment; at least 5.
    #[serde(with = "seconds")]
    pub abandon_margin: Duration,
    /// Time allowed for writing a batch output or error file.
    #[serde(with = "seconds")]
    pub system_write_timeout: Duration,
    /// Lease a reaper holds on a cleanup row.
    #[serde(with = "seconds")]
    pub cleanup_lease: Duration,
    /// Rows each reaper step handles per pass.
    pub reap_batch_size: u32,
    /// Expiration in seconds of uploads without `expires_after`; when unset,
    /// `batch` uploads expire after thirty days and others never.
    pub default_expires_after: Option<u32>,
}

impl Default for FilesConfig {
    fn default() -> Self {
        let service = FileServiceConfig::default();
        Self {
            table: DEFAULT_FILES_TABLE.to_owned(),
            max_file_bytes: service.max_file_bytes,
            tenant_quota_bytes: 10 * 1024 * 1024 * 1024,
            max_form_overhead_bytes: 64 * 1024,
            upload_timeout: service.upload_timeout,
            reconciliation_timeout: service.reconciliation_timeout,
            abandon_after: service.abandon_after,
            abandon_margin: MIN_ABANDON_MARGIN,
            system_write_timeout: service.system_write_timeout,
            cleanup_lease: service.cleanup_lease,
            reap_batch_size: service.reap_batch_size,
            default_expires_after: None,
        }
    }
}

/// Settings of the Batch API.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct BatchesConfig {
    /// Batches table name.
    pub table: String,
    /// Endpoints batches may target beyond the OpenAI ones.
    pub extra_endpoints: Vec<String>,
    /// Shortest accepted `completion_window`, in seconds.
    #[serde(with = "seconds")]
    pub min_completion_window: Duration,
    /// Longest accepted `completion_window`, in seconds.
    #[serde(with = "seconds")]
    pub max_completion_window: Duration,
    /// Request headers captured at batch creation and forwarded on every
    /// request dispatched for the batch.
    pub pass_through_headers: Vec<String>,
}

impl Default for BatchesConfig {
    fn default() -> Self {
        Self {
            table: DEFAULT_BATCHES_TABLE.to_owned(),
            extra_endpoints: Vec::new(),
            min_completion_window: CompletionWindowBounds::DEFAULT_MIN,
            max_completion_window: CompletionWindowBounds::DEFAULT_MAX,
            pass_through_headers: Vec::new(),
        }
    }
}

/// Settings of the garbage collection role.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct GcConfig {
    /// Seconds between sweep passes.
    #[serde(with = "seconds")]
    pub interval: Duration,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(60),
        }
    }
}

/// Log line format.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// One JSON object per line.
    #[default]
    Json,
    /// Human-readable text.
    Text,
}

/// Log output settings.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct LoggingConfig {
    /// Line format.
    pub format: LogFormat,
    /// `tracing_subscriber` filter directive such as `info` or
    /// `batch_gateway=debug,info`; `RUST_LOG` replaces it when set.
    pub level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            format: LogFormat::Json,
            level: "info".to_owned(),
        }
    }
}

/// Trace export settings.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct TracingConfig {
    /// OTLP gRPC endpoint such as `http://collector:4317`; spans are not
    /// exported when unset.
    pub otlp_endpoint: Option<String>,
    /// `service.name` resource attribute of exported spans.
    pub service_name: String,
}

impl Default for TracingConfig {
    fn default() -> Self {
        Self {
            otlp_endpoint: None,
            service_name: "batch-gateway".to_owned(),
        }
    }
}

/// Values derived from a [`Config`] during validation.
#[derive(Clone, Debug)]
pub struct Validated {
    /// Owner resolution.
    pub tenancy: Tenancy,
    /// Files table.
    pub files_table: TableName,
    /// Batches table.
    pub batches_table: TableName,
    /// Files service limits.
    pub file_service: FileServiceConfig,
    /// Batch service limits.
    pub batch_service: BatchServiceConfig,
    /// HTTP semantics settings.
    pub api: ApiSettings,
    /// Largest accepted upload request body in bytes.
    pub upload_body_limit: u64,
}

/// The configuration could not be loaded or is invalid.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The file could not be read.
    #[error("read {path}")]
    Read {
        /// The configuration file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: std::io::Error,
    },
    /// The YAML does not match the schema.
    #[error("parse configuration")]
    Parse(#[source] serde_yaml::Error),
    /// Both forms of a secret override are set.
    #[error("both {variable} and {variable}_FILE are set")]
    AmbiguousSecret {
        /// The variable.
        variable: &'static str,
    },
    /// A secret file could not be read.
    #[error("read the file named by {variable}_FILE")]
    SecretFile {
        /// The variable.
        variable: &'static str,
        /// Why it could not be read.
        #[source]
        source: std::io::Error,
    },
    /// A secret override targets a section the file does not configure.
    #[error("{variable} is set but the configuration has no `{section}` section")]
    SecretTargetMissing {
        /// The variable.
        variable: &'static str,
        /// The missing section.
        section: String,
    },
    /// No role is configured.
    #[error("roles must name at least one of api, worker, gc")]
    NoRoles,
    /// The API and observability listeners share a fixed address.
    #[error("api.listen and observability.listen are both {0}")]
    ListenerConflict(SocketAddr),
    /// A duration that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroDuration(&'static str),
    /// A size that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroSize(&'static str),
    /// Invalid tenancy settings.
    #[error("invalid tenancy")]
    Tenancy(#[source] TenancyError),
    /// Invalid files table name.
    #[error("invalid files.table")]
    FilesTable(#[source] SchemaError),
    /// Invalid batches table name.
    #[error("invalid batches.table")]
    BatchesTable(#[source] SchemaError),
    /// Invalid file limits.
    #[error("invalid files settings")]
    Files(#[source] FileServiceConfigError),
    /// The tenant quota does not fit the catalog's usage column.
    #[error("files.tenant_quota_bytes {0} exceeds {max}", max = i64::MAX)]
    TenantQuotaTooLarge(u64),
    /// The default expiration is out of range.
    #[error("invalid files.default_expires_after")]
    DefaultExpiration(#[source] InvalidField),
    /// An extra endpoint is malformed.
    #[error("invalid batches.extra_endpoints")]
    ExtraEndpoint(#[source] EndpointError),
    /// The completion window bounds are inconsistent.
    #[error("invalid batches completion window bounds")]
    CompletionWindow(#[source] CompletionWindowBoundsError),
    /// The API settings are invalid.
    #[error("invalid API settings")]
    Api(#[source] ApiSettingsError),
    /// The cloud store settings are invalid.
    #[error("invalid store settings")]
    Store(#[source] CloudStoreError),
    /// The log filter does not parse.
    #[error("invalid logging.level `{level}`")]
    LogLevel {
        /// The directive.
        level: String,
        /// Why it does not parse.
        #[source]
        source: tracing_subscriber::filter::ParseError,
    },
}

/// One secret setting replaceable from the environment.
struct SecretOverride {
    /// The environment variable; `<variable>_FILE` names a file instead.
    variable: &'static str,
    /// Path of the setting from the document root.
    path: &'static [&'static str],
}

/// Every secret override, in the order they are applied.
const SECRET_OVERRIDES: [SecretOverride; 4] = [
    SecretOverride {
        variable: "BATCH_GATEWAY_POSTGRES_URL",
        path: &["postgres", "url"],
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_S3_SECRET_ACCESS_KEY",
        path: &["store", "s3", "secret_access_key"],
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_S3_SESSION_TOKEN",
        path: &["store", "s3", "session_token"],
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY",
        path: &["store", "gcs", "service_account_key"],
    },
];

impl Config {
    /// Read the file at `path` and apply the secret overrides found through
    /// `env`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the file cannot be read or parsed, or a
    /// secret override is invalid.
    pub fn load(path: &Path, env: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&text, env)
    }

    /// Parse a YAML document and apply the secret overrides found through
    /// `env`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] when the document does not match the schema or
    /// a secret override is invalid.
    pub fn parse(text: &str, env: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let mut document: Value = serde_yaml::from_str(text).map_err(ConfigError::Parse)?;
        if apply_secret_overrides(&mut document, &env)? {
            serde_yaml::from_value(document).map_err(ConfigError::Parse)
        } else {
            serde_yaml::from_str(text).map_err(ConfigError::Parse)
        }
    }

    /// Check every setting and derive the typed values the roles use.
    ///
    /// # Errors
    ///
    /// Returns the first invalid setting as a [`ConfigError`].
    pub fn validate(&self) -> Result<Validated, ConfigError> {
        if self.roles.is_empty() {
            return Err(ConfigError::NoRoles);
        }
        if self.api.listen == self.observability.listen && self.api.listen.port() != 0 {
            return Err(ConfigError::ListenerConflict(self.api.listen));
        }
        for (field, duration) in [
            ("api.request_timeout", self.api.request_timeout),
            ("api.shutdown_timeout", self.api.shutdown_timeout),
            (
                "observability.readiness_timeout",
                self.observability.readiness_timeout,
            ),
            ("gc.interval", self.gc.interval),
        ] {
            if duration.is_zero() {
                return Err(ConfigError::ZeroDuration(field));
            }
        }
        if self.api.max_json_body_bytes == 0 {
            return Err(ConfigError::ZeroSize("api.max_json_body_bytes"));
        }
        tracing_subscriber::EnvFilter::try_new(&self.logging.level).map_err(|source| {
            ConfigError::LogLevel {
                level: self.logging.level.clone(),
                source,
            }
        })?;
        match &self.store {
            StoreConfig::Filesystem(_) => {}
            StoreConfig::S3(settings) => settings.validate().map_err(ConfigError::Store)?,
            StoreConfig::Gcs(settings) => settings.validate().map_err(ConfigError::Store)?,
        }
        let tenancy = Tenancy::new(&self.tenancy.header, self.tenancy.default_tenant.as_deref())
            .map_err(ConfigError::Tenancy)?;
        let files_table = files_table(&self.files.table).map_err(ConfigError::FilesTable)?;
        let batches_table =
            batches_table(&self.batches.table).map_err(ConfigError::BatchesTable)?;
        let file_service = self.file_service();
        file_service.validate().map_err(ConfigError::Files)?;
        if i64::try_from(self.files.tenant_quota_bytes).is_err() {
            return Err(ConfigError::TenantQuotaTooLarge(
                self.files.tenant_quota_bytes,
            ));
        }
        let default_file_expiration = self
            .files
            .default_expires_after
            .map(FileExpiration::try_from)
            .transpose()
            .map_err(ConfigError::DefaultExpiration)?;
        let batch_service = BatchServiceConfig {
            endpoints: EndpointAllowlist::new(&self.batches.extra_endpoints)
                .map_err(ConfigError::ExtraEndpoint)?,
            completion_window: CompletionWindowBounds::new(
                self.batches.min_completion_window,
                self.batches.max_completion_window,
            )
            .map_err(ConfigError::CompletionWindow)?,
        };
        let api = ApiSettings {
            pass_through_headers: self.batches.pass_through_headers.clone(),
            default_file_expiration,
            upload_timeout: self.files.upload_timeout,
        };
        validate_api_settings(&api)?;
        Ok(Validated {
            tenancy,
            files_table,
            batches_table,
            file_service,
            batch_service,
            api,
            upload_body_limit: self
                .files
                .max_file_bytes
                .saturating_add(self.files.max_form_overhead_bytes),
        })
    }

    /// The Files service limits.
    fn file_service(&self) -> FileServiceConfig {
        FileServiceConfig {
            max_file_bytes: self.files.max_file_bytes,
            upload_timeout: self.files.upload_timeout,
            reconciliation_timeout: self.files.reconciliation_timeout,
            abandon_after: self.files.abandon_after,
            abandon_margin: self.files.abandon_margin,
            system_write_timeout: self.files.system_write_timeout,
            cleanup_lease: self.files.cleanup_lease,
            reap_batch_size: self.files.reap_batch_size,
        }
    }
}

/// Check the API settings the way [`batch_gateway_core::api::service::Api`]
/// does when it is built.
fn validate_api_settings(settings: &ApiSettings) -> Result<(), ConfigError> {
    if settings.upload_timeout.is_zero() {
        return Err(ConfigError::Api(ApiSettingsError::ZeroUploadTimeout));
    }
    let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
    match settings
        .pass_through_headers
        .iter()
        .find(|name| name.is_empty() || !name.chars().all(token))
    {
        Some(name) => Err(ConfigError::Api(ApiSettingsError::PassThroughHeader(
            name.clone(),
        ))),
        None => Ok(()),
    }
}

/// Replace secret settings from the environment. Returns whether any
/// override applied.
fn apply_secret_overrides(
    document: &mut Value,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<bool, ConfigError> {
    let mut applied = false;
    for secret in &SECRET_OVERRIDES {
        let Some(value) = secret_value(secret.variable, env)? else {
            continue;
        };
        set_path(document, secret, value)?;
        applied = true;
    }
    Ok(applied)
}

/// The value of `variable`, or the content of the file `<variable>_FILE`
/// names without one trailing newline.
fn secret_value(
    variable: &'static str,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, ConfigError> {
    let direct = env(variable);
    let file = env(&format!("{variable}_FILE"));
    match (direct, file) {
        (Some(_), Some(_)) => Err(ConfigError::AmbiguousSecret { variable }),
        (Some(value), None) => Ok(Some(value)),
        (None, Some(path)) => {
            let content = std::fs::read_to_string(&path)
                .map_err(|source| ConfigError::SecretFile { variable, source })?;
            let trimmed = content
                .strip_suffix("\r\n")
                .or_else(|| content.strip_suffix('\n'))
                .unwrap_or(&content);
            Ok(Some(trimmed.to_owned()))
        }
        (None, None) => Ok(None),
    }
}

/// Write `value` at the override's path. A missing top-level section is
/// created; a missing nested section is an error.
fn set_path(
    document: &mut Value,
    secret: &SecretOverride,
    value: String,
) -> Result<(), ConfigError> {
    let missing = |depth: usize| ConfigError::SecretTargetMissing {
        variable: secret.variable,
        section: secret
            .path
            .iter()
            .take(depth)
            .copied()
            .collect::<Vec<_>>()
            .join("."),
    };
    let Some((leaf, sections)) = secret.path.split_last() else {
        return Ok(());
    };
    let mut node = document;
    for (depth, section) in sections.iter().enumerate() {
        let mapping = node.as_mapping_mut().ok_or_else(|| missing(depth))?;
        let key = Value::String((*section).to_owned());
        if depth == 0 && !mapping.contains_key(&key) {
            mapping.insert(key.clone(), Value::Mapping(Mapping::new()));
        }
        node = mapping.get_mut(&key).ok_or_else(|| missing(depth + 1))?;
    }
    let mapping = node
        .as_mapping_mut()
        .ok_or_else(|| missing(sections.len()))?;
    mapping.insert(Value::String((*leaf).to_owned()), Value::String(value));
    Ok(())
}

/// Serde helpers for durations written as whole seconds.
mod seconds {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer};

    /// Read whole seconds.
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_secs)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

    use batch_gateway_core::files::store::cloud::CloudStoreError;

    use crate::config::{Config, ConfigError, LogFormat, Role, StoreConfig};

    const MINIMAL: &str = "
roles: [api]
postgres:
  url: postgres://u:p@db/x
store:
  filesystem:
    root: /tmp/files
";

    fn no_env(_name: &str) -> Option<String> {
        None
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn a_minimal_file_gets_defaults() {
        let config = Config::parse(MINIMAL, no_env).unwrap();
        assert_eq!(
            config.roles.iter().copied().collect::<Vec<_>>(),
            [Role::Api]
        );
        assert_eq!(config.api.listen, SocketAddr::from(([0, 0, 0, 0], 8000)));
        assert_eq!(
            config.observability.listen,
            SocketAddr::from(([0, 0, 0, 0], 9090))
        );
        assert_eq!(config.tenancy.header, "x-tenant-id");
        assert_eq!(config.files.max_file_bytes, 200 * 1024 * 1024);
        assert_eq!(config.files.table, "batch_gateway_files");
        assert_eq!(config.batches.table, "batch_gateway_batches");
        assert_eq!(config.gc.interval, Duration::from_secs(60));
        assert_eq!(config.logging.format, LogFormat::Json);
        assert!(config.tracing.otlp_endpoint.is_none());
        let validated = config.validate().unwrap();
        assert_eq!(validated.upload_body_limit, 200 * 1024 * 1024 + 64 * 1024);
        assert_eq!(validated.tenancy.header(), "x-tenant-id");
        assert!(validated.api.default_file_expiration.is_none());
    }

    #[test]
    fn unknown_fields_and_bad_shapes_are_rejected() {
        for text in [
            format!("{MINIMAL}typo: 1\n"),
            format!("{MINIMAL}api:\n  listen: 0.0.0.0:1\n  extra: 2\n"),
            format!("{MINIMAL}files:\n  max_file_bytes: -1\n"),
            MINIMAL.replace("[api]", "[api, scheduler]"),
            MINIMAL.replace("filesystem:", "azure:"),
            "roles: [api]\nstore:\n  filesystem:\n    root: /x\n".to_owned(),
            "not: [valid".to_owned(),
        ] {
            assert!(
                matches!(Config::parse(&text, no_env), Err(ConfigError::Parse(_))),
                "{text}"
            );
        }
    }

    #[test]
    fn validation_reports_typed_errors() {
        type Expected = fn(&ConfigError) -> bool;
        let cases: Vec<(String, Expected)> = vec![
            (MINIMAL.replace("[api]", "[]"), |e| {
                matches!(e, ConfigError::NoRoles)
            }),
            (format!("{MINIMAL}api:\n  listen: 0.0.0.0:9090\n"), |e| {
                matches!(e, ConfigError::ListenerConflict(_))
            }),
            (format!("{MINIMAL}gc:\n  interval: 0\n"), |e| {
                matches!(e, ConfigError::ZeroDuration("gc.interval"))
            }),
            (format!("{MINIMAL}api:\n  max_json_body_bytes: 0\n"), |e| {
                matches!(e, ConfigError::ZeroSize(_))
            }),
            (
                format!("{MINIMAL}tenancy:\n  header: \"bad header\"\n"),
                |e| matches!(e, ConfigError::Tenancy(_)),
            ),
            (format!("{MINIMAL}files:\n  table: Bad-Name\n"), |e| {
                matches!(e, ConfigError::FilesTable(_))
            }),
            (format!("{MINIMAL}batches:\n  table: \"1x\"\n"), |e| {
                matches!(e, ConfigError::BatchesTable(_))
            }),
            (format!("{MINIMAL}files:\n  max_file_bytes: 0\n"), |e| {
                matches!(e, ConfigError::Files(_))
            }),
            (format!("{MINIMAL}files:\n  abandon_after: 1\n"), |e| {
                matches!(e, ConfigError::Files(_))
            }),
            (
                format!("{MINIMAL}files:\n  tenant_quota_bytes: 18446744073709551615\n"),
                |e| matches!(e, ConfigError::TenantQuotaTooLarge(_)),
            ),
            (
                format!("{MINIMAL}files:\n  default_expires_after: 60\n"),
                |e| matches!(e, ConfigError::DefaultExpiration(_)),
            ),
            (
                format!("{MINIMAL}batches:\n  extra_endpoints: [\"v1/x\"]\n"),
                |e| matches!(e, ConfigError::ExtraEndpoint(_)),
            ),
            (
                format!(
                    "{MINIMAL}batches:\n  min_completion_window: 100\n  max_completion_window: 10\n"
                ),
                |e| matches!(e, ConfigError::CompletionWindow(_)),
            ),
            (
                format!("{MINIMAL}batches:\n  pass_through_headers: [\"x y\"]\n"),
                |e| matches!(e, ConfigError::Api(_)),
            ),
            (format!("{MINIMAL}files:\n  upload_timeout: 0\n"), |e| {
                matches!(e, ConfigError::Files(_))
            }),
            (format!("{MINIMAL}logging:\n  level: \"=[\"\n"), |e| {
                matches!(e, ConfigError::LogLevel { .. })
            }),
            (
                MINIMAL.replace("filesystem:\n    root: /tmp/files", "s3:\n    bucket: \"\""),
                |e| {
                    matches!(
                        e,
                        ConfigError::Store(CloudStoreError::InvalidSetting { .. })
                    )
                },
            ),
        ];
        for (text, expected) in cases {
            let error = Config::parse(&text, no_env)
                .unwrap()
                .validate()
                .unwrap_err();
            assert!(expected(&error), "{text}: {error:?}");
        }
    }

    #[test]
    fn the_example_file_is_valid() {
        let config = Config::parse(include_str!("../config.example.yaml"), no_env).unwrap();
        let validated = config.validate().unwrap();
        assert_eq!(config.roles.len(), 2);
        assert_eq!(config.api, crate::config::ApiConfig::default());
        assert_eq!(
            config.observability,
            crate::config::ObservabilityConfig::default()
        );
        assert_eq!(config.tenancy, crate::config::TenancyConfig::default());
        assert_eq!(config.files, crate::config::FilesConfig::default());
        assert_eq!(config.batches, crate::config::BatchesConfig::default());
        assert_eq!(config.gc, crate::config::GcConfig::default());
        assert_eq!(config.logging, crate::config::LoggingConfig::default());
        assert_eq!(config.tracing, crate::config::TracingConfig::default());
        assert!(config.sealing.enabled);
        assert_eq!(
            validated.file_service,
            batch_gateway_core::files::service::default::FileServiceConfig::default()
        );
    }

    #[test]
    fn every_section_parses() {
        let text = "
roles: [api, gc, worker]
api:
  listen: 127.0.0.1:1
  request_timeout: 5
  shutdown_timeout: 6
  max_json_body_bytes: 7
observability:
  listen: 127.0.0.1:2
  readiness_timeout: 3
tenancy:
  header: X-MaaS-Username
  default_tenant: anonymous
postgres:
  url: postgres://db/x
  ssl_mode: disable
store:
  s3:
    bucket: b
    endpoint: http://s3:8333
    allow_http: true
    access_key_id: id
    secret_access_key: key
files:
  table: f
  max_file_bytes: 1048576
  tenant_quota_bytes: 2097152
  max_form_overhead_bytes: 1024
  upload_timeout: 10
  reconciliation_timeout: 0
  abandon_after: 20
  abandon_margin: 5
  system_write_timeout: 30
  cleanup_lease: 40
  reap_batch_size: 50
  default_expires_after: 86400
batches:
  table: b
  extra_endpoints: [/v1/rerank]
  min_completion_window: 60
  max_completion_window: 86400
  pass_through_headers: [Authorization]
gc:
  interval: 9
logging:
  format: text
  level: debug
tracing:
  otlp_endpoint: http://collector:4317
  service_name: gw
";
        let config = Config::parse(text, no_env).unwrap();
        let validated = config.validate().unwrap();
        assert_eq!(config.roles.len(), 3);
        assert!(matches!(config.store, StoreConfig::S3(_)));
        assert_eq!(validated.upload_body_limit, 1_048_576 + 1_024);
        assert_eq!(
            validated.api.default_file_expiration.map(u32::from),
            Some(86_400)
        );
        assert_eq!(validated.api.pass_through_headers, ["Authorization"]);
        assert_eq!(validated.file_service.reap_batch_size, 50);
        assert_eq!(validated.files_table.as_str(), "f");
        assert_eq!(config.logging.format, LogFormat::Text);
        assert_eq!(config.tracing.service_name, "gw");
        assert!(!format!("{config:?}").contains("key\""));
    }

    #[test]
    fn secrets_come_from_the_environment_or_files() {
        let config = Config::parse(
            "roles: [api]\nstore:\n  s3:\n    bucket: b\n    access_key_id: id\n",
            env(&[
                ("BATCH_GATEWAY_POSTGRES_URL", "postgres://from-env/db"),
                ("BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "s3-secret"),
            ]),
        )
        .unwrap();
        assert_eq!(config.postgres.url.expose(), "postgres://from-env/db");
        let StoreConfig::S3(s3) = &config.store else {
            panic!("s3 store expected");
        };
        assert_eq!(s3.secret_access_key.as_ref().unwrap().expose(), "s3-secret");

        let dir = std::env::temp_dir().join(format!("bg-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("url");
        std::fs::write(&file, "postgres://from-file/db\n").unwrap();
        let path = file.to_string_lossy().into_owned();
        let config = Config::parse(
            MINIMAL,
            env(&[("BATCH_GATEWAY_POSTGRES_URL_FILE", path.as_str())]),
        )
        .unwrap();
        assert_eq!(config.postgres.url.expose(), "postgres://from-file/db");

        assert!(matches!(
            Config::parse(
                MINIMAL,
                env(&[
                    ("BATCH_GATEWAY_POSTGRES_URL", "a"),
                    ("BATCH_GATEWAY_POSTGRES_URL_FILE", path.as_str())
                ])
            ),
            Err(ConfigError::AmbiguousSecret { .. })
        ));
        assert!(matches!(
            Config::parse(
                MINIMAL,
                env(&[("BATCH_GATEWAY_POSTGRES_URL_FILE", "/nonexistent/secret")])
            ),
            Err(ConfigError::SecretFile { .. })
        ));
        match Config::parse(MINIMAL, env(&[("BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "x")])) {
            Err(ConfigError::SecretTargetMissing { section, .. }) => {
                assert_eq!(section, "store.s3");
            }
            other => panic!("{other:?}"),
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
