//! S3 and Google Cloud Storage byte stores.
//!
//! Both read the provider's standard environment variables (`AWS_*`,
//! `GOOGLE_*`) on top of the HTTP client settings, apply the explicit
//! settings on top of that, sign requests through [`OpensslCryptoProvider`],
//! and send them with `reqwest` over native TLS.
//!
//! Buckets must be unversioned, or a delete can retain file bytes. S3 buckets
//! should carry a lifecycle rule that aborts incomplete multipart uploads, and
//! GCS buckets the equivalent rule for incomplete XML multipart uploads, since
//! a crash mid-write leaves uploaded parts behind.

use std::{str::FromStr, sync::Arc, time::Duration};

use object_store::{
    BackoffConfig, ClientOptions, ObjectStore, RetryConfig,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    gcp::{GoogleCloudStorageBuilder, GoogleConfigKey},
    path::Path,
    prefix::PrefixStore,
};
use serde::Deserialize;

use crate::{
    files::store::{
        StoreIdentity, crypto::OpensslCryptoProvider, object_store_adapter::ObjectStoreFileStore,
    },
    secret::Secret,
};

/// Default time to establish a connection.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default longest wait for the next bytes of a response.
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Default number of retries of a failed request.
const DEFAULT_MAX_RETRIES: usize = 10;

/// Default window, from the first attempt, in which a request is retried.
const DEFAULT_RETRY_TIMEOUT: Duration = Duration::from_secs(180);

/// HTTP client settings of a cloud byte store. No timeout bounds a whole
/// request, so a download may take as long as its consumer needs; a stalled
/// connection is detected by the read timeout instead.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HttpClientSettings {
    /// Seconds allowed to establish a connection.
    #[serde(default = "default_connect_timeout", with = "seconds")]
    pub connect_timeout: Duration,
    /// Seconds a request may wait for its next bytes. The timer runs only
    /// while the consumer waits, so a slow consumer never trips it.
    #[serde(default = "default_read_timeout", with = "seconds")]
    pub read_timeout: Duration,
    /// Retries of a failed request; zero disables retries.
    #[serde(default = "default_max_retries")]
    pub max_retries: usize,
    /// Seconds after the first attempt in which a failed request, including
    /// a download interrupted midway, is retried.
    #[serde(default = "default_retry_timeout", with = "seconds")]
    pub retry_timeout: Duration,
}

impl Default for HttpClientSettings {
    fn default() -> Self {
        Self {
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: DEFAULT_READ_TIMEOUT,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_timeout: DEFAULT_RETRY_TIMEOUT,
        }
    }
}

/// Serde default of [`HttpClientSettings::connect_timeout`].
const fn default_connect_timeout() -> Duration {
    DEFAULT_CONNECT_TIMEOUT
}

/// Serde default of [`HttpClientSettings::read_timeout`].
const fn default_read_timeout() -> Duration {
    DEFAULT_READ_TIMEOUT
}

/// Serde default of [`HttpClientSettings::max_retries`].
const fn default_max_retries() -> usize {
    DEFAULT_MAX_RETRIES
}

/// Serde default of [`HttpClientSettings::retry_timeout`].
const fn default_retry_timeout() -> Duration {
    DEFAULT_RETRY_TIMEOUT
}

/// Serde helpers for a duration written as whole seconds.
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

impl HttpClientSettings {
    /// Check that both timeouts are positive.
    ///
    /// # Errors
    ///
    /// Returns [`CloudStoreError::InvalidSetting`] for a zero timeout.
    pub fn validate(&self) -> Result<(), CloudStoreError> {
        if self.connect_timeout.is_zero() {
            return Err(CloudStoreError::InvalidSetting {
                field: "client.connect_timeout",
                reason: "must be greater than zero",
            });
        }
        if self.read_timeout.is_zero() {
            return Err(CloudStoreError::InvalidSetting {
                field: "client.read_timeout",
                reason: "must be greater than zero",
            });
        }
        Ok(())
    }

    /// Client options without a whole-request timeout.
    fn options(&self, allow_http: bool) -> ClientOptions {
        ClientOptions::new()
            .with_allow_http(allow_http)
            .with_timeout_disabled()
            .with_connect_timeout(self.connect_timeout)
            .with_read_timeout(self.read_timeout)
    }

    /// Retry policy.
    fn retry(&self) -> RetryConfig {
        RetryConfig {
            backoff: BackoffConfig::default(),
            max_retries: self.max_retries,
            retry_timeout: self.retry_timeout,
        }
    }
}

/// Settings of an S3 or S3-compatible byte store.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct S3Settings {
    /// Bucket holding file objects.
    pub bucket: String,
    /// Key prefix every object is stored under, as `<prefix>/<key>`; the
    /// bucket root when absent.
    #[serde(default)]
    pub prefix: Option<String>,
    /// Region; `AWS_REGION` or `us-east-1` when absent.
    #[serde(default)]
    pub region: Option<String>,
    /// Endpoint URL of an S3-compatible service.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Allow plain HTTP endpoints.
    #[serde(default)]
    pub allow_http: bool,
    /// Address the bucket as a subdomain of the endpoint instead of a path.
    #[serde(default)]
    pub virtual_hosted_style_request: bool,
    /// Static access key ID; the environment's credential chain when absent.
    /// With static keys, `AWS_SESSION_TOKEN` from the environment is ignored.
    #[serde(default)]
    pub access_key_id: Option<String>,
    /// Static secret access key, required with `access_key_id`.
    #[serde(default)]
    pub secret_access_key: Option<Secret>,
    /// Session token of temporary static credentials.
    #[serde(default)]
    pub session_token: Option<Secret>,
    /// HTTP client timeouts and retries.
    #[serde(default)]
    pub client: HttpClientSettings,
}

/// Settings of a Google Cloud Storage byte store.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GcsSettings {
    /// Bucket holding file objects.
    pub bucket: String,
    /// Key prefix every object is stored under, as `<prefix>/<key>`; the
    /// bucket root when absent.
    #[serde(default)]
    pub prefix: Option<String>,
    /// Base URL of the JSON and XML APIs, for an emulator.
    #[serde(default)]
    pub base_url: Option<String>,
    /// Allow plain HTTP base URLs.
    #[serde(default)]
    pub allow_http: bool,
    /// Path to a service account JSON key file.
    #[serde(default)]
    pub service_account_path: Option<String>,
    /// Service account JSON key.
    #[serde(default)]
    pub service_account_key: Option<Secret>,
    /// Send unauthenticated requests, for an emulator or a public bucket.
    #[serde(default)]
    pub skip_signature: bool,
    /// HTTP client timeouts and retries.
    #[serde(default)]
    pub client: HttpClientSettings,
}

/// A cloud byte store could not be configured.
#[derive(Debug, thiserror::Error)]
pub enum CloudStoreError {
    /// A setting is missing or contradicts another.
    #[error("invalid {field}: {reason}")]
    InvalidSetting {
        /// Name of the offending setting.
        field: &'static str,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// The object store client could not be built.
    #[error("build object store client")]
    Build(#[source] object_store::Error),
}

/// Configuration keys parsed from environment variables starting with
/// `prefix`, the way the object store builders read them.
fn env_config<K: FromStr>(
    prefix: &str,
    vars: impl IntoIterator<Item = (String, String)>,
) -> impl Iterator<Item = (K, String)> {
    vars.into_iter().filter_map(move |(key, value)| {
        if !key.starts_with(prefix) {
            return None;
        }
        key.to_ascii_lowercase()
            .parse()
            .ok()
            .map(|key| (key, value))
    })
}

/// Process environment variables with UTF-8 names and values.
fn process_env() -> impl Iterator<Item = (String, String)> {
    std::env::vars_os()
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
}

impl S3Settings {
    /// Check the settings without building a client.
    ///
    /// # Errors
    ///
    /// Returns [`CloudStoreError::InvalidSetting`] for an empty bucket, an
    /// invalid prefix, static credentials missing their key ID or secret, or
    /// a zero client timeout.
    pub fn validate(&self) -> Result<(), CloudStoreError> {
        require_bucket(&self.bucket)?;
        prefix_path(self.prefix.as_deref())?;
        self.client.validate()?;
        match (&self.access_key_id, &self.secret_access_key) {
            (Some(_), None) => Err(CloudStoreError::InvalidSetting {
                field: "secret_access_key",
                reason: "required with access_key_id",
            }),
            (None, Some(_)) => Err(CloudStoreError::InvalidSetting {
                field: "access_key_id",
                reason: "required with secret_access_key",
            }),
            (None, None) if self.session_token.is_some() => Err(CloudStoreError::InvalidSetting {
                field: "session_token",
                reason: "requires access_key_id and secret_access_key",
            }),
            _ => Ok(()),
        }
    }

    /// Build the byte store, identified as `s3://<bucket>` or
    /// `s3://<bucket>/<prefix>`.
    ///
    /// # Errors
    ///
    /// Returns [`CloudStoreError`] for invalid settings or a client that
    /// cannot be built.
    pub fn build(&self) -> Result<ObjectStoreFileStore, CloudStoreError> {
        self.validate()?;
        let store = self
            .builder(process_env())
            .build()
            .map_err(CloudStoreError::Build)?;
        under_prefix(
            store,
            StoreIdentity::s3(&self.bucket),
            self.prefix.as_deref(),
        )
    }

    /// The client builder over the environment `env`.
    fn builder(&self, env: impl IntoIterator<Item = (String, String)>) -> AmazonS3Builder {
        let static_keys = self.access_key_id.is_some();
        let mut builder = AmazonS3Builder::new()
            .with_client_options(self.client.options(self.allow_http))
            .with_retry(self.client.retry());
        for (key, value) in env_config::<AmazonS3ConfigKey>("AWS_", env) {
            if !(static_keys && key == AmazonS3ConfigKey::Token) {
                builder = builder.with_config(key, value);
            }
        }
        builder = builder
            .with_bucket_name(&self.bucket)
            .with_virtual_hosted_style_request(self.virtual_hosted_style_request)
            .with_crypto_provider(Arc::new(OpensslCryptoProvider));
        if let Some(region) = &self.region {
            builder = builder.with_region(region);
        }
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if let (Some(key_id), Some(secret)) = (&self.access_key_id, &self.secret_access_key) {
            builder = builder
                .with_access_key_id(key_id)
                .with_secret_access_key(secret.expose());
            if let Some(token) = &self.session_token {
                builder = builder.with_token(token.expose());
            }
        }
        builder
    }
}

impl GcsSettings {
    /// Check the settings without building a client.
    ///
    /// # Errors
    ///
    /// Returns [`CloudStoreError::InvalidSetting`] for an empty bucket, an
    /// invalid prefix, both a key path and an inline key, a key together with
    /// `skip_signature`, or a zero client timeout.
    pub fn validate(&self) -> Result<(), CloudStoreError> {
        require_bucket(&self.bucket)?;
        prefix_path(self.prefix.as_deref())?;
        self.client.validate()?;
        let has_key = self.service_account_path.is_some() || self.service_account_key.is_some();
        if self.service_account_path.is_some() && self.service_account_key.is_some() {
            return Err(CloudStoreError::InvalidSetting {
                field: "service_account_key",
                reason: "conflicts with service_account_path",
            });
        }
        if has_key && self.skip_signature {
            return Err(CloudStoreError::InvalidSetting {
                field: "skip_signature",
                reason: "conflicts with a service account key",
            });
        }
        Ok(())
    }

    /// Build the byte store, identified as `gs://<bucket>` or
    /// `gs://<bucket>/<prefix>`.
    ///
    /// # Errors
    ///
    /// Returns [`CloudStoreError`] for invalid settings or a client that
    /// cannot be built.
    pub fn build(&self) -> Result<ObjectStoreFileStore, CloudStoreError> {
        self.validate()?;
        let store = self
            .builder(process_env())
            .build()
            .map_err(CloudStoreError::Build)?;
        under_prefix(
            store,
            StoreIdentity::gcs(&self.bucket),
            self.prefix.as_deref(),
        )
    }

    /// The client builder over the environment `env`.
    fn builder(
        &self,
        env: impl IntoIterator<Item = (String, String)>,
    ) -> GoogleCloudStorageBuilder {
        let env: Vec<(String, String)> = env.into_iter().collect();
        let mut builder = GoogleCloudStorageBuilder::new()
            .with_client_options(self.client.options(self.allow_http))
            .with_retry(self.client.retry());
        if let Some((_, path)) = env.iter().find(|(key, _)| key == "SERVICE_ACCOUNT") {
            builder = builder.with_service_account_path(path);
        }
        for (key, value) in env_config::<GoogleConfigKey>("GOOGLE_", env) {
            builder = builder.with_config(key, value);
        }
        builder = builder
            .with_bucket_name(&self.bucket)
            .with_skip_signature(self.skip_signature)
            .with_crypto_provider(Arc::new(OpensslCryptoProvider));
        if let Some(base_url) = &self.base_url {
            builder = builder.with_base_url(base_url);
        }
        if let Some(path) = &self.service_account_path {
            builder = builder.with_service_account_path(path);
        }
        if let Some(key) = &self.service_account_key {
            builder = builder.with_service_account_key(key.expose());
        }
        builder
    }
}

/// The path of key prefix `prefix`: nonempty, without a leading or trailing
/// `/`, an empty segment, a `.` or `..` segment, or a control character.
fn prefix_path(prefix: Option<&str>) -> Result<Option<Path>, CloudStoreError> {
    let Some(prefix) = prefix else {
        return Ok(None);
    };
    let invalid = CloudStoreError::InvalidSetting {
        field: "prefix",
        reason: "must be nonempty path segments separated by '/', without '.' or '..'",
    };
    if prefix.is_empty() || prefix.starts_with('/') || prefix.ends_with('/') {
        return Err(invalid);
    }
    Path::parse(prefix).map(Some).map_err(|_invalid| invalid)
}

/// Wrap `store` so every key lives under `prefix`, identified as `identity`
/// followed by the prefix.
fn under_prefix(
    store: impl ObjectStore,
    identity: StoreIdentity,
    prefix: Option<&str>,
) -> Result<ObjectStoreFileStore, CloudStoreError> {
    Ok(match (prefix_path(prefix)?, prefix) {
        (Some(path), Some(prefix)) => ObjectStoreFileStore::new(
            Arc::new(PrefixStore::new(store, path)),
            identity.with_prefix(prefix),
        ),
        _ => ObjectStoreFileStore::new(Arc::new(store), identity),
    })
}

/// Reject an empty bucket name.
fn require_bucket(bucket: &str) -> Result<(), CloudStoreError> {
    if bucket.is_empty() {
        return Err(CloudStoreError::InvalidSetting {
            field: "bucket",
            reason: "must not be empty",
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use object_store::{ClientConfigKey, aws::AmazonS3ConfigKey, gcp::GoogleConfigKey};

    use crate::{
        files::store::{
            FileStore as _,
            cloud::{CloudStoreError, GcsSettings, HttpClientSettings, S3Settings},
        },
        secret::Secret,
    };

    fn env(vars: &[(&str, &str)]) -> Vec<(String, String)> {
        vars.iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn invalid_field(result: Result<(), CloudStoreError>) -> &'static str {
        match result {
            Err(CloudStoreError::InvalidSetting { field, .. }) => field,
            other => panic!("expected an invalid setting, got {other:?}"),
        }
    }

    fn s3() -> S3Settings {
        S3Settings {
            bucket: "files".to_owned(),
            region: Some("us-east-1".to_owned()),
            endpoint: Some("http://127.0.0.1:1".to_owned()),
            allow_http: true,
            access_key_id: Some("key".to_owned()),
            secret_access_key: Some(Secret::new("secret")),
            ..S3Settings::default()
        }
    }

    #[test]
    fn s3_settings_validation() {
        s3().validate().unwrap();
        assert_eq!(
            invalid_field(
                S3Settings {
                    bucket: String::new(),
                    ..s3()
                }
                .validate()
            ),
            "bucket"
        );
        assert_eq!(
            invalid_field(
                S3Settings {
                    secret_access_key: None,
                    ..s3()
                }
                .validate()
            ),
            "secret_access_key"
        );
        assert_eq!(
            invalid_field(
                S3Settings {
                    access_key_id: None,
                    ..s3()
                }
                .validate()
            ),
            "access_key_id"
        );
        assert_eq!(
            invalid_field(
                S3Settings {
                    access_key_id: None,
                    secret_access_key: None,
                    session_token: Some(Secret::new("t")),
                    ..s3()
                }
                .validate()
            ),
            "session_token"
        );
        S3Settings {
            access_key_id: None,
            secret_access_key: None,
            ..s3()
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn prefixes_are_validated_and_name_the_store() {
        for good in ["batch", "a/b", "env-1/batch.files"] {
            let with = |prefix: &str| Some(prefix.to_owned());
            S3Settings {
                prefix: with(good),
                ..s3()
            }
            .validate()
            .unwrap();
            assert_eq!(
                S3Settings {
                    prefix: with(good),
                    ..s3()
                }
                .build()
                .unwrap()
                .identity()
                .as_str(),
                format!("s3://files/{good}")
            );
            assert_eq!(
                GcsSettings {
                    prefix: with(good),
                    ..gcs()
                }
                .build()
                .unwrap()
                .identity()
                .as_str(),
                format!("gs://files/{good}")
            );
        }
        for bad in ["", "/a", "a/", "a//b", ".", "a/../b", "a/./b", "a\u{1}b"] {
            let prefix = Some(bad.to_owned());
            assert_eq!(
                invalid_field(
                    S3Settings {
                        prefix: prefix.clone(),
                        ..s3()
                    }
                    .validate()
                ),
                "prefix",
                "{bad:?}"
            );
            assert_eq!(
                invalid_field(GcsSettings { prefix, ..gcs() }.validate()),
                "prefix",
                "{bad:?}"
            );
        }
    }

    #[test]
    fn s3_builds_without_connecting() {
        assert_eq!(s3().build().unwrap().identity().as_str(), "s3://files");
        assert!(matches!(
            S3Settings {
                bucket: String::new(),
                ..s3()
            }
            .build(),
            Err(CloudStoreError::InvalidSetting {
                field: "bucket",
                ..
            })
        ));
    }

    #[test]
    fn s3_settings_deserialize_and_redact_secrets() {
        let settings: S3Settings = serde_json::from_value(serde_json::json!({
            "bucket": "files", "endpoint": "http://s3:8333", "allow_http": true,
            "access_key_id": "key", "secret_access_key": "very-secret"
        }))
        .unwrap();
        assert_eq!(settings.secret_access_key, Some(Secret::new("very-secret")));
        let debug = format!("{settings:?}");
        assert!(!debug.contains("very-secret"), "{debug}");
        assert!(
            serde_json::from_value::<S3Settings>(serde_json::json!({"bucket": "b", "typo": 1}))
                .is_err()
        );
        assert!(serde_json::from_value::<S3Settings>(serde_json::json!({})).is_err());
    }

    fn gcs() -> GcsSettings {
        GcsSettings {
            bucket: "files".to_owned(),
            base_url: Some("http://127.0.0.1:1".to_owned()),
            allow_http: true,
            skip_signature: true,
            ..GcsSettings::default()
        }
    }

    #[test]
    fn gcs_settings_validation() {
        gcs().validate().unwrap();
        assert_eq!(
            invalid_field(
                GcsSettings {
                    bucket: String::new(),
                    ..gcs()
                }
                .validate()
            ),
            "bucket"
        );
        assert_eq!(
            invalid_field(
                GcsSettings {
                    service_account_path: Some("/k.json".to_owned()),
                    service_account_key: Some(Secret::new("{}")),
                    skip_signature: false,
                    ..gcs()
                }
                .validate()
            ),
            "service_account_key"
        );
        assert_eq!(
            invalid_field(
                GcsSettings {
                    service_account_path: Some("/k.json".to_owned()),
                    ..gcs()
                }
                .validate()
            ),
            "skip_signature"
        );
    }

    #[test]
    fn gcs_builds_without_connecting() {
        assert_eq!(gcs().build().unwrap().identity().as_str(), "gs://files");
        assert!(matches!(
            GcsSettings {
                service_account_key: Some(Secret::new("not json")),
                skip_signature: false,
                ..gcs()
            }
            .build(),
            Err(CloudStoreError::Build(_))
        ));
        let debug = format!(
            "{:?}",
            GcsSettings {
                service_account_key: Some(Secret::new("private-key-material")),
                ..gcs()
            }
        );
        assert!(!debug.contains("private-key-material"), "{debug}");
    }

    #[test]
    fn client_settings_have_no_total_timeout_and_validate() {
        let client = HttpClientSettings::default();
        client.validate().unwrap();
        assert_eq!(client.read_timeout, Duration::from_secs(30));
        let builder = s3().builder(Vec::new());
        let config = |key| builder.get_config_value(&AmazonS3ConfigKey::Client(key));
        assert_eq!(config(ClientConfigKey::Timeout), None);
        assert!(config(ClientConfigKey::ReadTimeout).is_some());
        assert!(config(ClientConfigKey::ConnectTimeout).is_some());
        for (client, field) in [
            (
                HttpClientSettings {
                    connect_timeout: Duration::ZERO,
                    ..client
                },
                "client.connect_timeout",
            ),
            (
                HttpClientSettings {
                    read_timeout: Duration::ZERO,
                    ..client
                },
                "client.read_timeout",
            ),
        ] {
            assert_eq!(
                invalid_field(S3Settings { client, ..s3() }.validate()),
                field
            );
            assert_eq!(
                invalid_field(GcsSettings { client, ..gcs() }.validate()),
                field
            );
        }
        let parsed: HttpClientSettings = serde_json::from_value(serde_json::json!({
            "read_timeout": 600, "max_retries": 0
        }))
        .unwrap();
        assert_eq!(parsed.read_timeout, Duration::from_secs(600));
        assert_eq!(parsed.max_retries, 0);
        assert_eq!(parsed.connect_timeout, Duration::from_secs(5));
    }

    #[test]
    fn s3_keeps_environment_client_options_and_drops_a_stray_session_token() {
        let vars = env(&[
            ("AWS_SESSION_TOKEN", "env-token"),
            ("AWS_PROXY_URL", "http://proxy:3128"),
            ("OTHER_PROXY_URL", "http://ignored"),
        ]);
        let builder = s3().builder(vars.clone());
        assert_eq!(builder.get_config_value(&AmazonS3ConfigKey::Token), None);
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::ProxyUrl)),
            Some("http://proxy:3128".to_owned())
        );
        let explicit = S3Settings {
            session_token: Some(Secret::new("explicit-token")),
            ..s3()
        }
        .builder(vars.clone());
        assert_eq!(
            explicit.get_config_value(&AmazonS3ConfigKey::Token),
            Some("explicit-token".to_owned())
        );
        let chain = S3Settings {
            access_key_id: None,
            secret_access_key: None,
            ..s3()
        }
        .builder(vars);
        assert_eq!(
            chain.get_config_value(&AmazonS3ConfigKey::Token),
            Some("env-token".to_owned()),
            "without static keys the environment's credentials apply"
        );
    }

    #[test]
    fn gcs_keeps_environment_client_options() {
        let builder = gcs().builder(env(&[
            ("GOOGLE_PROXY_URL", "http://proxy:3128"),
            ("SERVICE_ACCOUNT", "/env/key.json"),
        ]));
        let client = |key| builder.get_config_value(&GoogleConfigKey::Client(key));
        assert_eq!(
            client(ClientConfigKey::ProxyUrl),
            Some("http://proxy:3128".to_owned())
        );
        assert_eq!(client(ClientConfigKey::Timeout), None);
        assert!(client(ClientConfigKey::ReadTimeout).is_some());
        assert_eq!(
            builder.get_config_value(&GoogleConfigKey::ServiceAccount),
            Some("/env/key.json".to_owned())
        );
    }
}
