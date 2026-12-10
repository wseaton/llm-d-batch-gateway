//! The shared configuration sections, their defaults, and their validation
//! into [`SharedSettings`]. Durations are whole seconds.

use std::{path::PathBuf, time::Duration};

use batch_gateway_core::{
    api::{
        owner::{DEFAULT_PROXY_TOKEN_HEADER, ProxyToken, Tenancy, TenancyError},
        service::{ApiSettings, ApiSettingsError},
    },
    batches::{
        completion_window::{CompletionWindowBounds, CompletionWindowBoundsError},
        endpoint::{EndpointAllowlist, EndpointError},
        headers::HeaderAllowlist,
        service::default::BatchServiceConfig,
    },
    compat::Compat,
    files::{
        model::{DEFAULT_FILE_LIFETIME_SECONDS, configured_lifetime},
        service::default::{FileServiceConfig, FileServiceConfigError, MIN_ABANDON_MARGIN},
        store::cloud::{CloudStoreError, GcsSettings, S3Settings},
    },
    sealing::SealingSettings,
};
use batch_gateway_postgres::{
    batches::schema::{DEFAULT_BATCHES_TABLE, batches_table},
    files::schema::{DEFAULT_FILES_TABLE, files_table},
    migrations::SchemaTables,
    pool::PostgresSettings,
    schema::SchemaError,
};
use serde::{Deserialize, de::DeserializeOwned};

use crate::secrets::SecretValue;

/// The shared top-level sections of a configuration document. Adapters
/// embed it with `#[serde(flatten)]` in a document that denies unknown
/// fields; on its own it ignores the keys of other sections.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub struct SharedConfig {
    /// Which gateway the compat-dependent options left unset follow.
    #[serde(default)]
    pub compat: Compat,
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
    /// Encryption at rest of pass-through headers.
    #[serde(default)]
    pub sealing: SealingSettings,
}

/// Request limits of the `api` section. An adapter whose `api` section has
/// keys of its own embeds it there with `#[serde(flatten)]`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct ApiLimits {
    /// Seconds a request other than an upload may take to produce its
    /// response head.
    #[serde(with = "crate::seconds")]
    pub request_timeout: Duration,
    /// Largest accepted JSON request body in bytes.
    pub max_json_body_bytes: u64,
}

impl Default for ApiLimits {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(60),
            max_json_body_bytes: 1024 * 1024,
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
    /// with 401 when unset. Setting it also turns the proxy token check off.
    pub default_tenant: Option<String>,
    /// Name of the header carrying the proxy token.
    pub proxy_token_header: String,
    /// The proxy token, read from [`crate::secrets::PROXY_TOKEN_VARIABLE`]
    /// and never from the document.
    #[serde(skip)]
    pub proxy_token: Option<SecretValue>,
}

impl Default for TenancyConfig {
    fn default() -> Self {
        Self {
            header: DEFAULT_TENANT_HEADER.to_owned(),
            default_tenant: None,
            proxy_token_header: DEFAULT_PROXY_TOKEN_HEADER.to_owned(),
            proxy_token: None,
        }
    }
}

/// Default name of the trusted tenant header.
pub const DEFAULT_TENANT_HEADER: &str = "X-MaaS-Username";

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

/// Settings of the Files API and file lifecycle.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct FilesConfig {
    /// Files table name.
    pub table: String,
    /// Largest uploaded file in bytes.
    pub max_file_bytes: u64,
    /// Bytes every tenant may store.
    pub tenant_quota_bytes: u64,
    /// Whether uploads reserve capacity against the tenant quota under a
    /// per-tenant lock; unset follows `compat`.
    pub enforce_tenant_quota: Option<bool>,
    /// Bytes an upload request may carry beyond the file: multipart
    /// framing and text fields.
    pub max_form_overhead_bytes: u64,
    /// Time allowed for one upload.
    #[serde(with = "crate::seconds")]
    pub upload_timeout: Duration,
    /// Extra time for upload completion recovery and cleanup.
    #[serde(with = "crate::seconds")]
    pub reconciliation_timeout: Duration,
    /// Age after which a pending upload is treated as abandoned.
    #[serde(with = "crate::seconds")]
    pub abandon_after: Duration,
    /// Slack between the longest write and its abandonment; at least 5.
    #[serde(with = "crate::seconds")]
    pub abandon_margin: Duration,
    /// Time allowed for writing a batch output or error file.
    #[serde(with = "crate::seconds")]
    pub system_write_timeout: Duration,
    /// Lease a reaper holds on a cleanup row.
    #[serde(with = "crate::seconds")]
    pub cleanup_lease: Duration,
    /// Rows each reaper step handles per pass.
    pub reap_batch_size: u32,
    /// Expiration in seconds of uploads without `expires_after`; zero or
    /// less never expires.
    pub default_expires_after: i64,
}

impl Default for FilesConfig {
    fn default() -> Self {
        let service = FileServiceConfig::default();
        Self {
            table: DEFAULT_FILES_TABLE.to_owned(),
            max_file_bytes: service.max_file_bytes,
            tenant_quota_bytes: 10 * 1024 * 1024 * 1024,
            enforce_tenant_quota: None,
            max_form_overhead_bytes: 64 * 1024,
            upload_timeout: service.upload_timeout,
            reconciliation_timeout: service.reconciliation_timeout,
            abandon_after: service.abandon_after,
            abandon_margin: MIN_ABANDON_MARGIN,
            system_write_timeout: service.system_write_timeout,
            cleanup_lease: service.cleanup_lease,
            reap_batch_size: service.reap_batch_size,
            default_expires_after: DEFAULT_FILE_LIFETIME_SECONDS,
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
    #[serde(with = "crate::seconds")]
    pub min_completion_window: Duration,
    /// Longest accepted `completion_window`, in seconds.
    #[serde(with = "crate::seconds")]
    pub max_completion_window: Duration,
    /// Request headers captured at batch creation and forwarded on every
    /// request dispatched for the batch.
    pub pass_through_headers: Vec<String>,
    /// Whether creating a batch and requesting its cancellation send
    /// Postgres `NOTIFY` to wake workers; unset follows `compat`.
    pub notifications: Option<bool>,
}

impl Default for BatchesConfig {
    fn default() -> Self {
        Self {
            table: DEFAULT_BATCHES_TABLE.to_owned(),
            extra_endpoints: Vec::new(),
            min_completion_window: CompletionWindowBounds::DEFAULT_MIN,
            max_completion_window: CompletionWindowBounds::DEFAULT_MAX,
            pass_through_headers: Vec::new(),
            notifications: None,
        }
    }
}

/// The shared options whose value follows [`Compat`] when the
/// configuration leaves them unset, resolved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SharedCompatOptions {
    /// `files.enforce_tenant_quota`.
    pub enforce_tenant_quota: bool,
    /// `batches.notifications`.
    pub batch_notifications: bool,
}

impl SharedCompatOptions {
    /// The value every option takes under `compat` when it is unset.
    #[must_use]
    pub const fn preset(compat: Compat) -> Self {
        match compat {
            Compat::Native => Self {
                enforce_tenant_quota: true,
                batch_notifications: true,
            },
            Compat::Go => Self {
                enforce_tenant_quota: false,
                batch_notifications: false,
            },
        }
    }
}

/// Deserialize from YAML `text` an adapter document that embeds
/// [`SharedConfig`] with `#[serde(flatten)]`. The shared sections are read
/// on their own first, so their errors carry the key path, line and column
/// that flattening drops.
///
/// # Errors
///
/// Returns the first error of the shared sections, else of the document.
pub fn from_str<T: DeserializeOwned>(text: &str) -> Result<T, serde_yaml::Error> {
    serde_yaml::from_str::<SharedConfig>(text)?;
    serde_yaml::from_str(text)
}

/// The validated shared settings. Owner resolution is validated apart, by
/// [`TenancyConfig::validate`], since only a process serving the API needs
/// it.
#[derive(Clone, Debug)]
pub struct SharedSettings {
    /// The configured compat mode.
    pub compat: Compat,
    /// The compat-dependent shared options, resolved.
    pub compat_options: SharedCompatOptions,
    /// Request limits of the HTTP adapters.
    pub limits: RequestLimits,
    /// Headers captured at batch creation that the worker forwards.
    pub pass_through_headers: HeaderAllowlist,
    /// What the services are built from.
    pub services: ServiceSettings,
}

/// Request limits of the HTTP adapters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestLimits {
    /// Deadline for producing the response head of a non-upload request.
    pub request_timeout: Duration,
    /// Largest JSON request body in bytes.
    pub max_json_body_bytes: u64,
    /// Largest upload request body in bytes: the largest file plus the
    /// form overhead.
    pub upload_body_limit: u64,
}

/// Everything [`crate::services::ServiceSet`] is built from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceSettings {
    /// The metadata database.
    pub postgres: PostgresSettings,
    /// The byte store.
    pub store: StoreConfig,
    /// The files and batches tables, migrated by `batch-gateway migrate`.
    pub tables: SchemaTables,
    /// Bytes every tenant may store; fits an `i64`.
    pub tenant_quota_bytes: u64,
    /// Whether the batch catalog sends `NOTIFY` on creates and
    /// cancellation requests.
    pub batch_notifications: bool,
    /// Files service limits.
    pub file_service: FileServiceConfig,
    /// Batch service limits.
    pub batch_service: BatchServiceConfig,
    /// HTTP semantics settings of [`batch_gateway_core::api::service::Api`].
    pub api: ApiSettings,
    /// Pass-through header sealing.
    pub sealing: SealingSettings,
}

/// A shared setting is invalid.
#[derive(Debug, thiserror::Error)]
pub enum SharedConfigError {
    /// A duration that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroDuration(&'static str),
    /// A size that must be positive is zero.
    #[error("{0} must be greater than zero")]
    ZeroSize(&'static str),
    /// Invalid tenancy settings.
    #[error("invalid tenancy")]
    Tenancy(#[source] TenancyError),
    /// The proxy token header is a pass-through header.
    #[error("tenancy.proxy_token_header must not be in batches.pass_through_headers")]
    ProxyTokenPassThrough,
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
}

impl SharedConfig {
    /// The configured files and batches tables.
    ///
    /// # Errors
    ///
    /// Returns [`SharedConfigError::FilesTable`] or
    /// [`SharedConfigError::BatchesTable`] for an invalid name.
    pub fn tables(&self) -> Result<SchemaTables, SharedConfigError> {
        Ok(SchemaTables {
            files: files_table(&self.files.table).map_err(SharedConfigError::FilesTable)?,
            batches: batches_table(&self.batches.table).map_err(SharedConfigError::BatchesTable)?,
        })
    }

    /// The compat-dependent shared options: each one's configured value, or
    /// the [`Self::compat`] preset when it is unset.
    #[must_use]
    pub fn compat_options(&self) -> SharedCompatOptions {
        let preset = SharedCompatOptions::preset(self.compat);
        SharedCompatOptions {
            enforce_tenant_quota: self
                .files
                .enforce_tenant_quota
                .unwrap_or(preset.enforce_tenant_quota),
            batch_notifications: self
                .batches
                .notifications
                .unwrap_or(preset.batch_notifications),
        }
    }

    /// Check the shared sections and the `api` request limits, and derive
    /// the typed settings.
    ///
    /// # Errors
    ///
    /// Returns the first invalid setting as a [`SharedConfigError`].
    pub fn validate(&self, api: &ApiLimits) -> Result<SharedSettings, SharedConfigError> {
        if api.request_timeout.is_zero() {
            return Err(SharedConfigError::ZeroDuration("api.request_timeout"));
        }
        if api.max_json_body_bytes == 0 {
            return Err(SharedConfigError::ZeroSize("api.max_json_body_bytes"));
        }
        match &self.store {
            StoreConfig::Filesystem(_) => {}
            StoreConfig::S3(settings) => settings.validate().map_err(SharedConfigError::Store)?,
            StoreConfig::Gcs(settings) => settings.validate().map_err(SharedConfigError::Store)?,
        }
        let tables = self.tables()?;
        let compat_options = self.compat_options();
        let file_service = self
            .files
            .service_config(compat_options.enforce_tenant_quota);
        file_service.validate().map_err(SharedConfigError::Files)?;
        if i64::try_from(self.files.tenant_quota_bytes).is_err() {
            return Err(SharedConfigError::TenantQuotaTooLarge(
                self.files.tenant_quota_bytes,
            ));
        }
        let batch_service = BatchServiceConfig {
            endpoints: EndpointAllowlist::new(&self.batches.extra_endpoints)
                .map_err(SharedConfigError::ExtraEndpoint)?,
            completion_window: CompletionWindowBounds::new(
                self.batches.min_completion_window,
                self.batches.max_completion_window,
            )
            .map_err(SharedConfigError::CompletionWindow)?,
        };
        let api_settings = ApiSettings {
            pass_through_headers: self.batches.pass_through_headers.clone(),
            default_file_expiration: configured_lifetime(self.files.default_expires_after),
            upload_timeout: self.files.upload_timeout,
        };
        let pass_through_headers = validate_api_settings(&api_settings)?;
        Ok(SharedSettings {
            compat: self.compat,
            compat_options,
            limits: RequestLimits {
                request_timeout: api.request_timeout,
                max_json_body_bytes: api.max_json_body_bytes,
                upload_body_limit: self
                    .files
                    .max_file_bytes
                    .saturating_add(self.files.max_form_overhead_bytes),
            },
            pass_through_headers,
            services: ServiceSettings {
                postgres: self.postgres.clone(),
                store: self.store.clone(),
                tables,
                tenant_quota_bytes: self.files.tenant_quota_bytes,
                batch_notifications: compat_options.batch_notifications,
                file_service,
                batch_service,
                api: api_settings,
                sealing: self.sealing.clone(),
            },
        })
    }
}

impl TenancyConfig {
    /// The owner resolution of a process serving the API, given the
    /// validated [`SharedSettings::pass_through_headers`].
    ///
    /// # Errors
    ///
    /// Returns [`SharedConfigError::Tenancy`] for invalid settings, including
    /// a missing proxy token without a default tenant, or
    /// [`SharedConfigError::ProxyTokenPassThrough`] when the checked proxy
    /// token header would be captured as a pass-through header.
    pub fn validate(
        &self,
        pass_through_headers: &HeaderAllowlist,
    ) -> Result<Tenancy, SharedConfigError> {
        let proxy_token = self
            .proxy_token
            .as_ref()
            .map(|token| ProxyToken::new(&self.proxy_token_header, token.expose()))
            .transpose()
            .map_err(SharedConfigError::Tenancy)?;
        let tenancy = Tenancy::new(&self.header, self.default_tenant.as_deref(), proxy_token)
            .map_err(SharedConfigError::Tenancy)?;
        if let Some(header) = tenancy.proxy_token_header()
            && pass_through_headers.allows(header)
        {
            return Err(SharedConfigError::ProxyTokenPassThrough);
        }
        Ok(tenancy)
    }
}

impl FilesConfig {
    /// The Files service limits, reserving tenant quota on upload when
    /// `enforce_tenant_quota` is true.
    fn service_config(&self, enforce_tenant_quota: bool) -> FileServiceConfig {
        FileServiceConfig {
            max_file_bytes: self.max_file_bytes,
            upload_timeout: self.upload_timeout,
            reconciliation_timeout: self.reconciliation_timeout,
            abandon_after: self.abandon_after,
            abandon_margin: self.abandon_margin,
            system_write_timeout: self.system_write_timeout,
            cleanup_lease: self.cleanup_lease,
            reap_batch_size: self.reap_batch_size,
            enforce_tenant_quota,
        }
    }
}

/// Check the API settings the way [`batch_gateway_core::api::service::Api`]
/// does when it is built, and return the pass-through allowlist.
fn validate_api_settings(settings: &ApiSettings) -> Result<HeaderAllowlist, SharedConfigError> {
    if settings.upload_timeout.is_zero() {
        return Err(SharedConfigError::Api(ApiSettingsError::ZeroUploadTimeout));
    }
    HeaderAllowlist::new(&settings.pass_through_headers)
        .map_err(|error| SharedConfigError::Api(ApiSettingsError::PassThroughHeader(error)))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use batch_gateway_core::{
        api::{
            owner::{Tenancy, TenancyError},
            service::ApiSettingsError,
        },
        batches::headers::AllowlistError,
        compat::Compat,
        files::{service::default::FileServiceConfig, store::cloud::CloudStoreError},
        sealing::SealingSettings,
    };
    use batch_gateway_postgres::pool::SslMode;
    use serde::Deserialize;
    use serde_yaml::{Mapping, Value};

    use crate::{
        secrets::SecretValue,
        sections::{
            ApiLimits, BatchesConfig, FilesConfig, SharedCompatOptions, SharedConfig,
            SharedConfigError, SharedSettings, StoreConfig, TenancyConfig, from_str,
        },
    };

    const EXAMPLE: &str = include_str!("../../batch-gateway/config.example.yaml");

    const MINIMAL: &str = "
postgres: {url: 'postgres://u:p@db/batch'}
store: {filesystem: {root: /var/lib/bg}}
";

    /// An adapter document: its own `api` section holding the limits, and
    /// the shared sections flattened beside it.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Document {
        #[serde(default)]
        api: ApiLimits,
        #[serde(flatten)]
        shared: SharedConfig,
    }

    /// The `api` section of an adapter with listener keys of its own.
    #[derive(Debug, Default, Deserialize)]
    #[serde(deny_unknown_fields, default)]
    struct ListenerApi {
        listen: Option<String>,
        connections: Option<Value>,
        #[serde(flatten)]
        limits: ApiLimits,
    }

    /// An adapter document with top-level sections of its own.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ListenerDocument {
        roles: Vec<String>,
        #[serde(default)]
        api: ListenerApi,
        #[serde(default)]
        logging: Option<Value>,
        #[serde(flatten)]
        shared: SharedConfig,
    }

    fn parse(yaml: &str) -> Result<Document, serde_yaml::Error> {
        from_str(yaml)
    }

    /// `shared` with the proxy token the environment would supply.
    fn with_token(shared: &SharedConfig) -> SharedConfig {
        let mut shared = shared.clone();
        shared.tenancy.proxy_token = Some(SecretValue::from("proxy-token".to_owned()));
        shared
    }

    /// Validate the shared sections, then the tenancy with the proxy token
    /// the environment would supply.
    fn validate(yaml: &str) -> Result<(SharedSettings, Tenancy), SharedConfigError> {
        let document = parse(yaml).unwrap();
        let settings = document.shared.validate(&document.api)?;
        let tenancy = with_token(&document.shared)
            .tenancy
            .validate(&settings.pass_through_headers)?;
        Ok((settings, tenancy))
    }

    #[test]
    fn a_minimal_document_gets_defaults() {
        let document = parse(MINIMAL).unwrap();
        assert_eq!(document.api, ApiLimits::default());
        assert_eq!(document.api.request_timeout, Duration::from_secs(60));
        assert_eq!(document.api.max_json_body_bytes, 1024 * 1024);
        let shared = &document.shared;
        assert_eq!(shared.tenancy, TenancyConfig::default());
        assert_eq!(shared.tenancy.header, "X-MaaS-Username");
        assert!(shared.tenancy.default_tenant.is_none());
        assert_eq!(shared.tenancy.proxy_token_header, "X-Gateway-Token");
        assert!(shared.tenancy.proxy_token.is_none());
        assert_eq!(shared.files, FilesConfig::default());
        assert_eq!(shared.files.table, "batch_gateway_files");
        assert_eq!(shared.files.max_file_bytes, 200 * 1024 * 1024);
        assert_eq!(shared.files.tenant_quota_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(shared.files.max_form_overhead_bytes, 64 * 1024);
        assert_eq!(shared.files.abandon_margin, Duration::from_secs(5));
        assert_eq!(shared.files.default_expires_after, 7_776_000);
        assert_eq!(shared.batches, BatchesConfig::default());
        assert_eq!(shared.batches.table, "batch_gateway_batches");
        assert!(shared.batches.extra_endpoints.is_empty());
        assert!(shared.batches.pass_through_headers.is_empty());
        assert_eq!(shared.batches.min_completion_window, Duration::from_secs(1));
        assert_eq!(
            shared.batches.max_completion_window,
            Duration::from_secs(30 * 24 * 3600)
        );
        assert_eq!(shared.sealing, SealingSettings::default());
        assert!(shared.sealing.enabled);
        assert_eq!(shared.compat, Compat::Native);
        assert_eq!(shared.files.enforce_tenant_quota, None);
        assert_eq!(shared.batches.notifications, None);
        assert_eq!(shared.postgres.ssl_mode, SslMode::VerifyFull);
        assert_eq!(shared.postgres.max_connections, 10);

        let settings = shared.validate(&document.api).unwrap();
        assert!(matches!(
            shared.tenancy.validate(&settings.pass_through_headers),
            Err(SharedConfigError::Tenancy(TenancyError::ProxyTokenRequired))
        ));
        let tenancy = with_token(shared)
            .tenancy
            .validate(&settings.pass_through_headers)
            .unwrap();
        assert_eq!(settings.limits.request_timeout, Duration::from_secs(60));
        assert_eq!(settings.limits.max_json_body_bytes, 1024 * 1024);
        assert_eq!(
            settings.limits.upload_body_limit,
            200 * 1024 * 1024 + 64 * 1024
        );
        assert_eq!(tenancy.header(), "x-maas-username");
        assert_eq!(tenancy.proxy_token_header(), Some("x-gateway-token"));
        assert!(tenancy.resolve(&[]).is_err());
        assert!(
            tenancy
                .resolve(&[("x-maas-username", b"acme".as_slice())])
                .is_err(),
            "the proxy token is required"
        );
        assert!(
            tenancy
                .resolve(&[
                    ("x-maas-username", b"acme".as_slice()),
                    ("x-gateway-token", b"proxy-token".as_slice()),
                ])
                .is_ok()
        );
        assert!(!settings.pass_through_headers.allows("authorization"));
        assert_eq!(settings.compat, Compat::Native);
        assert_eq!(
            settings.compat_options,
            SharedCompatOptions {
                enforce_tenant_quota: true,
                batch_notifications: true,
            }
        );
        let services = &settings.services;
        assert_eq!(services.file_service, FileServiceConfig::default());
        assert!(services.file_service.enforce_tenant_quota);
        assert!(services.batch_notifications);
        assert_eq!(services.tables.files.as_str(), "batch_gateway_files");
        assert_eq!(services.tables.batches.as_str(), "batch_gateway_batches");
        assert_eq!(services.tenant_quota_bytes, 10 * 1024 * 1024 * 1024);
        assert!(services.api.pass_through_headers.is_empty());
        assert_eq!(
            services.api.default_file_expiration,
            Some(Duration::from_secs(90 * 86_400))
        );
        assert_eq!(
            services.api.upload_timeout,
            services.file_service.upload_timeout
        );
        assert_eq!(services.postgres, shared.postgres);
        assert_eq!(services.store, shared.store);
        assert_eq!(services.sealing, shared.sealing);
    }

    #[test]
    fn every_key_is_read() {
        let (settings, tenancy) = validate(
            "
api: {request_timeout: 5, max_json_body_bytes: 2048}
compat: go
tenancy: {header: X-MaaS-Username, default_tenant: anonymous}
postgres:
  url: postgres://u:p@db/batch
  ssl_mode: disable
  ssl_root_cert: /etc/ca.pem
  max_connections: 3
  acquire_timeout: 4
store:
  s3:
    bucket: b
    endpoint: http://s3:8333
    allow_http: true
    access_key_id: id
    secret_access_key: key
files:
  table: f_table
  max_file_bytes: 1048576
  tenant_quota_bytes: 2097152
  enforce_tenant_quota: true
  max_form_overhead_bytes: 1024
  upload_timeout: 10
  reconciliation_timeout: 0
  abandon_after: 60
  abandon_margin: 6
  system_write_timeout: 30
  cleanup_lease: 40
  reap_batch_size: 50
  default_expires_after: 86400
batches:
  table: b_table
  extra_endpoints: [/v1/rerank]
  min_completion_window: 60
  max_completion_window: 86400
  pass_through_headers: [Authorization]
  notifications: true
sealing: {enabled: false, accept_plaintext: true}
",
        )
        .unwrap();
        assert_eq!(settings.limits.request_timeout, Duration::from_secs(5));
        assert_eq!(settings.limits.max_json_body_bytes, 2048);
        assert_eq!(settings.limits.upload_body_limit, 1_048_576 + 1_024);
        assert_eq!(tenancy.header(), "x-maas-username");
        assert_eq!(tenancy.resolve(&[]).unwrap().tenant_id(), "anonymous");
        assert!(settings.pass_through_headers.allows("authorization"));
        let services = &settings.services;
        assert_eq!(services.postgres.ssl_mode, SslMode::Disable);
        assert_eq!(services.postgres.max_connections, 3);
        assert_eq!(services.postgres.acquire_timeout, Duration::from_secs(4));
        assert_eq!(
            services.postgres.ssl_root_cert.as_deref(),
            Some(std::path::Path::new("/etc/ca.pem"))
        );
        let StoreConfig::S3(s3) = &services.store else {
            panic!("s3 store expected");
        };
        assert_eq!(s3.secret_access_key.as_ref().unwrap().expose(), "key");
        assert_eq!(services.tables.files.as_str(), "f_table");
        assert_eq!(services.tables.batches.as_str(), "b_table");
        assert_eq!(services.tenant_quota_bytes, 2_097_152);
        assert_eq!(settings.compat, Compat::Go);
        assert!(
            services.batch_notifications,
            "set explicitly under compat go"
        );
        assert_eq!(
            services.file_service,
            FileServiceConfig {
                max_file_bytes: 1_048_576,
                upload_timeout: Duration::from_secs(10),
                reconciliation_timeout: Duration::ZERO,
                abandon_after: Duration::from_secs(60),
                abandon_margin: Duration::from_secs(6),
                system_write_timeout: Duration::from_secs(30),
                cleanup_lease: Duration::from_secs(40),
                reap_batch_size: 50,
                enforce_tenant_quota: true,
            }
        );
        assert_eq!(
            services.api.default_file_expiration,
            Some(Duration::from_secs(86_400))
        );
        assert_eq!(services.api.pass_through_headers, ["Authorization"]);
        assert_eq!(services.api.upload_timeout, Duration::from_secs(10));
        assert!(!services.sealing.enabled);
        assert!(services.sealing.accept_plaintext);
        assert!(!format!("{settings:?}").contains("key\""));
        assert!(!format!("{settings:?}").contains("u:p@db"));
    }

    #[test]
    fn a_default_tenant_turns_the_proxy_token_off_and_zero_never_expires() {
        let document = parse(&format!(
            "{MINIMAL}tenancy: {{default_tenant: anonymous}}\nfiles: {{default_expires_after: 0}}\n"
        ))
        .unwrap();
        let settings = document.shared.validate(&document.api).unwrap();
        let tenancy = document
            .shared
            .tenancy
            .validate(&settings.pass_through_headers)
            .unwrap();
        assert_eq!(tenancy.proxy_token_header(), None);
        assert_eq!(tenancy.resolve(&[]).unwrap().tenant_id(), "anonymous");
        assert_eq!(settings.services.api.default_file_expiration, None);
        let document = parse(&format!("{MINIMAL}files: {{default_expires_after: -5}}\n")).unwrap();
        let settings = document.shared.validate(&document.api).unwrap();
        assert_eq!(settings.services.api.default_file_expiration, None);
        assert!(
            serde_yaml::from_str::<Document>(&format!(
                "{MINIMAL}tenancy: {{proxy_token: inline}}\n"
            ))
            .is_err(),
            "the token is never read from the document"
        );
    }

    #[test]
    fn compat_presets_the_unset_options_and_explicit_values_win() {
        let native = SharedCompatOptions {
            enforce_tenant_quota: true,
            batch_notifications: true,
        };
        let go = SharedCompatOptions {
            enforce_tenant_quota: false,
            batch_notifications: false,
        };
        assert_eq!(SharedCompatOptions::preset(Compat::Native), native);
        assert_eq!(SharedCompatOptions::preset(Compat::Go), go);
        let cases = [
            ("", Compat::Native, native),
            ("compat: native\n", Compat::Native, native),
            ("compat: go\n", Compat::Go, go),
            (
                "files: {enforce_tenant_quota: false}\n",
                Compat::Native,
                SharedCompatOptions {
                    enforce_tenant_quota: false,
                    ..native
                },
            ),
            (
                "batches: {notifications: false}\n",
                Compat::Native,
                SharedCompatOptions {
                    batch_notifications: false,
                    ..native
                },
            ),
            (
                "compat: go\nfiles: {enforce_tenant_quota: true}\n",
                Compat::Go,
                SharedCompatOptions {
                    enforce_tenant_quota: true,
                    ..go
                },
            ),
            (
                "compat: go\nbatches: {notifications: true}\n",
                Compat::Go,
                SharedCompatOptions {
                    batch_notifications: true,
                    ..go
                },
            ),
            (
                "compat: go\nfiles: {enforce_tenant_quota: false}\nbatches: {notifications: false}\n",
                Compat::Go,
                go,
            ),
            (
                "compat: native\nfiles: {enforce_tenant_quota: true}\nbatches: {notifications: true}\n",
                Compat::Native,
                native,
            ),
        ];
        for (extra, compat, expected) in cases {
            let document = parse(&format!("{MINIMAL}{extra}")).unwrap();
            assert_eq!(document.shared.compat, compat, "{extra}");
            assert_eq!(document.shared.compat_options(), expected, "{extra}");
            let settings = document.shared.validate(&document.api).unwrap();
            assert_eq!(settings.compat, compat, "{extra}");
            assert_eq!(settings.compat_options, expected, "{extra}");
            assert_eq!(
                settings.services.file_service.enforce_tenant_quota, expected.enforce_tenant_quota,
                "{extra}"
            );
            assert_eq!(
                settings.services.batch_notifications, expected.batch_notifications,
                "{extra}"
            );
            assert_eq!(
                settings.services.tenant_quota_bytes,
                10 * 1024 * 1024 * 1024,
                "the limit is kept when the quota is not enforced: {extra}"
            );
        }
    }

    #[test]
    fn unknown_keys_and_bad_shapes_are_rejected() {
        for yaml in [
            format!("{MINIMAL}compat: Go\n"),
            format!("{MINIMAL}compat: rust\n"),
            format!("{MINIMAL}compat: {{mode: go}}\n"),
            format!("{MINIMAL}files: {{enforce_tenant_quota: sometimes}}\n"),
            format!("{MINIMAL}batches: {{notifications: 1}}\n"),
            format!("{MINIMAL}typo: 1\n"),
            format!("{MINIMAL}api: {{bogus: 1}}\n"),
            format!("{MINIMAL}tenancy: {{bogus: 1}}\n"),
            format!("{MINIMAL}files: {{bogus: 1}}\n"),
            format!("{MINIMAL}batches: {{bogus: 1}}\n"),
            format!("{MINIMAL}sealing: {{bogus: 1}}\n"),
            format!("{MINIMAL}files: {{max_file_bytes: -1}}\n"),
            format!("{MINIMAL}api: {{request_timeout: soon}}\n"),
            MINIMAL.replace("filesystem:", "azure:"),
            MINIMAL.replace("root:", "path:"),
            "store: {filesystem: {root: /d}}\n".to_owned(),
            "postgres: {url: x}\n".to_owned(),
            "postgres: {url: x, bogus: 1}\nstore: {filesystem: {root: /d}}\n".to_owned(),
            "not: [valid".to_owned(),
        ] {
            assert!(parse(&yaml).is_err(), "{yaml}");
        }
    }

    #[test]
    fn each_invalid_setting_has_its_error() {
        type Check = fn(&SharedConfigError) -> bool;
        let cases: [(&str, Check); 20] = [
            ("api: {request_timeout: 0}", |e| {
                matches!(e, SharedConfigError::ZeroDuration("api.request_timeout"))
            }),
            ("api: {max_json_body_bytes: 0}", |e| {
                matches!(e, SharedConfigError::ZeroSize("api.max_json_body_bytes"))
            }),
            ("tenancy: {header: 'bad header'}", |e| {
                matches!(e, SharedConfigError::Tenancy(_))
            }),
            ("tenancy: {default_tenant: ''}", |e| {
                matches!(e, SharedConfigError::Tenancy(_))
            }),
            ("files: {table: Bad-Name}", |e| {
                matches!(e, SharedConfigError::FilesTable(_))
            }),
            ("batches: {table: '1x'}", |e| {
                matches!(e, SharedConfigError::BatchesTable(_))
            }),
            ("files: {max_file_bytes: 0}", |e| {
                matches!(e, SharedConfigError::Files(_))
            }),
            ("files: {abandon_after: 1}", |e| {
                matches!(e, SharedConfigError::Files(_))
            }),
            ("files: {upload_timeout: 0}", |e| {
                matches!(e, SharedConfigError::Files(_))
            }),
            ("files: {tenant_quota_bytes: 18446744073709551615}", |e| {
                matches!(
                    e,
                    SharedConfigError::TenantQuotaTooLarge(18_446_744_073_709_551_615)
                )
            }),
            ("tenancy: {header: X-Gateway-Token}", |e| {
                matches!(e, SharedConfigError::Tenancy(TenancyError::SameHeader))
            }),
            (
                "tenancy: {proxy_token_header: X-Proxy-Auth}\nbatches: {pass_through_headers: [x-proxy-auth]}",
                |e| matches!(e, SharedConfigError::ProxyTokenPassThrough),
            ),
            ("batches: {extra_endpoints: ['v1/x']}", |e| {
                matches!(e, SharedConfigError::ExtraEndpoint(_))
            }),
            (
                "batches: {min_completion_window: 100, max_completion_window: 10}",
                |e| matches!(e, SharedConfigError::CompletionWindow(_)),
            ),
            ("batches: {pass_through_headers: ['x y']}", |e| {
                matches!(
                    e,
                    SharedConfigError::Api(ApiSettingsError::PassThroughHeader(
                        AllowlistError::InvalidName(name)
                    )) if name == "x y"
                )
            }),
            (
                "batches: {pass_through_headers: [Authorization, TraceParent]}",
                |e| {
                    matches!(
                        e,
                        SharedConfigError::Api(ApiSettingsError::PassThroughHeader(
                            AllowlistError::Reserved(name)
                        )) if name == "traceparent"
                    )
                },
            ),
            (
                "batches: {pass_through_headers: [x-llm-d-inference-objective]}",
                |e| {
                    matches!(
                        e,
                        SharedConfigError::Api(ApiSettingsError::PassThroughHeader(
                            AllowlistError::Reserved(name)
                        )) if name == "x-llm-d-inference-objective"
                    )
                },
            ),
            ("store: {s3: {bucket: ''}}", |e| {
                matches!(
                    e,
                    SharedConfigError::Store(CloudStoreError::InvalidSetting { .. })
                )
            }),
            ("store: {s3: {bucket: b, access_key_id: id}}", |e| {
                matches!(
                    e,
                    SharedConfigError::Store(CloudStoreError::InvalidSetting {
                        field: "secret_access_key",
                        ..
                    })
                )
            }),
            ("store: {gcs: {bucket: ''}}", |e| {
                matches!(
                    e,
                    SharedConfigError::Store(CloudStoreError::InvalidSetting { .. })
                )
            }),
        ];
        for (extra, expected) in cases {
            let yaml = if extra.starts_with("store:") {
                format!("postgres: {{url: x}}\n{extra}\n")
            } else {
                format!("{MINIMAL}{extra}\n")
            };
            let error = validate(&yaml).unwrap_err();
            assert!(expected(&error), "{extra}: {error:?}");
        }
    }

    #[test]
    fn errors_name_the_setting() {
        assert_eq!(
            validate(&format!("{MINIMAL}api: {{request_timeout: 0}}"))
                .unwrap_err()
                .to_string(),
            "api.request_timeout must be greater than zero"
        );
        assert_eq!(
            validate(&format!("{MINIMAL}files: {{table: Bad-Name}}"))
                .unwrap_err()
                .to_string(),
            "invalid files.table"
        );
    }

    #[test]
    fn the_shared_sections_of_the_example_file_parse_and_validate() {
        let mut document: Value = serde_yaml::from_str(EXAMPLE).unwrap();
        let root = document.as_mapping_mut().unwrap();
        let api = root
            .get("api")
            .and_then(Value::as_mapping)
            .unwrap()
            .iter()
            .filter(|(key, _value)| {
                matches!(
                    key.as_str(),
                    Some("request_timeout" | "max_json_body_bytes")
                )
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Mapping>();
        root.retain(|key, _value| {
            matches!(
                key.as_str(),
                Some("tenancy" | "postgres" | "store" | "files" | "batches" | "sealing")
            )
        });
        assert_eq!(root.len(), 6, "{root:?}");
        root.insert("api".into(), Value::Mapping(api));
        let document: Document = serde_yaml::from_value(document).unwrap();
        assert_eq!(document.api, ApiLimits::default());
        let shared = &document.shared;
        assert_eq!(shared.tenancy, TenancyConfig::default());
        assert_eq!(shared.files, FilesConfig::default());
        assert_eq!(shared.batches, BatchesConfig::default());
        assert_eq!(shared.postgres.ssl_mode, SslMode::VerifyFull);
        assert!(matches!(shared.store, StoreConfig::Filesystem(_)));
        assert!(shared.sealing.enabled);
        let settings = shared.validate(&document.api).unwrap();
        assert_eq!(settings.services.file_service, FileServiceConfig::default());
        with_token(shared)
            .tenancy
            .validate(&settings.pass_through_headers)
            .unwrap();
    }

    #[test]
    fn the_commented_store_examples_parse() {
        let block = |start: &str, end: &str| -> String {
            EXAMPLE
                .lines()
                .skip_while(|line| *line != start)
                .take_while(|line| *line != end)
                .map(|line| format!("{}\n", line.replacen("  # ", "  ", 1)))
                .collect()
        };
        let s3 = block("  # s3:", "  # A Google Cloud Storage bucket:");
        assert!(s3.contains("retry_timeout"), "{s3}");
        let document = parse(&format!("postgres: {{url: x}}\nstore:\n{s3}")).unwrap();
        let StoreConfig::S3(settings) = &document.shared.store else {
            panic!("s3 store expected");
        };
        assert_eq!(settings.bucket, "batch-files");
        assert_eq!(settings.prefix.as_deref(), Some("batch"));
        document.shared.validate(&document.api).unwrap();

        let gcs = block("  # gcs:", "");
        assert!(gcs.contains("skip_signature"), "{gcs}");
        let document = parse(&format!("postgres: {{url: x}}\nstore:\n{gcs}")).unwrap();
        let StoreConfig::Gcs(settings) = &document.shared.store else {
            panic!("gcs store expected");
        };
        assert_eq!(settings.prefix.as_deref(), Some("batch"));
    }

    #[test]
    fn an_adapter_with_its_own_sections_flattens_the_shared_ones() {
        let yaml = format!(
            "roles: [api]\napi:\n  listen: 0.0.0.0:8000\n  connections: {{max_connections: 1}}\n  request_timeout: 7\nlogging: {{level: info}}\n{MINIMAL}files: {{table: f}}\n"
        );
        let document: ListenerDocument = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(document.roles, ["api"]);
        assert_eq!(document.api.listen.as_deref(), Some("0.0.0.0:8000"));
        assert!(document.api.connections.is_some());
        assert!(document.logging.is_some());
        assert_eq!(document.api.limits.request_timeout, Duration::from_secs(7));
        assert_eq!(document.api.limits.max_json_body_bytes, 1024 * 1024);
        assert_eq!(document.shared.files.table, "f");
        let settings = document.shared.validate(&document.api.limits).unwrap();
        assert_eq!(settings.limits.request_timeout, Duration::from_secs(7));

        let defaults: ListenerDocument =
            serde_yaml::from_str(&format!("roles: [gc]\n{MINIMAL}")).unwrap();
        assert_eq!(defaults.api.limits, ApiLimits::default());
        assert!(defaults.api.listen.is_none());

        for bad in [
            format!("{yaml}typo: 1\n"),
            yaml.replace("  request_timeout: 7", "  request_timeout: 7\n  bogus: 1"),
            yaml.replace("files: {table: f}", "files: {table: f, bogus: 1}"),
            yaml.replace("files: {table: f}", "files: {max_file_bytes: -1}"),
            yaml.replace("request_timeout: 7", "request_timeout: soon"),
            yaml.replace("filesystem:", "azure:"),
            yaml.replace("roles: [api]\n", ""),
            yaml.replace("postgres:", "pg:"),
        ] {
            assert!(
                serde_yaml::from_str::<ListenerDocument>(&bad).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn shared_section_errors_keep_their_path_and_location() {
        let yaml = format!(
            "roles: [api]\napi:\n  listen: 0.0.0.0:8000\n{MINIMAL}files:\n  table: f\n  max_file_bytes: -1\n"
        );
        let flattened = serde_yaml::from_str::<ListenerDocument>(&yaml)
            .unwrap_err()
            .to_string();
        assert!(!flattened.contains("line"), "{flattened}");
        let located = from_str::<ListenerDocument>(&yaml).unwrap_err().to_string();
        assert!(
            located.starts_with("files.max_file_bytes: ") && located.contains("at line 9 column"),
            "{located}"
        );

        let unknown =
            from_str::<ListenerDocument>(&yaml.replace("  max_file_bytes: -1\n", "  bogus: 1\n"))
                .unwrap_err()
                .to_string();
        assert!(
            unknown.starts_with("files: unknown field `bogus`") && unknown.contains("line 9"),
            "{unknown}"
        );
        let store = from_str::<ListenerDocument>(&yaml.replace("root:", "path:"))
            .unwrap_err()
            .to_string();
        assert!(store.starts_with("store.filesystem: "), "{store}");
        let valid = yaml.replace("max_file_bytes: -1", "max_file_bytes: 1");
        let limits = from_str::<ListenerDocument>(&valid.replace(
            "  listen: 0.0.0.0:8000\n",
            "  listen: 0.0.0.0:8000\n  request_timeout: soon\n",
        ))
        .unwrap_err()
        .to_string();
        assert!(
            limits.starts_with("api: ") && limits.contains("line 3"),
            "{limits}"
        );
        assert!(
            from_str::<ListenerDocument>(&format!("{valid}typo: 1\n"))
                .unwrap_err()
                .to_string()
                .contains("unknown field `typo`")
        );
    }

    #[test]
    fn the_shared_sections_alone_ignore_other_sections() {
        let shared: SharedConfig =
            serde_yaml::from_str(&format!("roles: [api]\nworker: {{x: 1}}\n{MINIMAL}")).unwrap();
        assert!(matches!(shared.store, StoreConfig::Filesystem(_)));
    }
}
