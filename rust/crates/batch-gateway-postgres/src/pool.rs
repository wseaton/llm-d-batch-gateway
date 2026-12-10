//! Connection pool setup and redaction of connection secrets from errors.

use std::{fmt, path::PathBuf, time::Duration};

use batch_gateway_core::{files::catalog::CatalogBackendError, secret::Secret};
use serde::Deserialize;
use sqlx::{
    PgPool, Postgres, Transaction,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};

use crate::retry::classify;

/// TLS mode of Postgres connections.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    /// Plain TCP only.
    Disable,
    /// TLS when the server offers it, without verification.
    Prefer,
    /// TLS without certificate verification.
    Require,
    /// TLS with a verified certificate chain.
    VerifyCa,
    /// TLS with a verified certificate chain and host name.
    #[default]
    VerifyFull,
}

impl From<SslMode> for PgSslMode {
    fn from(mode: SslMode) -> Self {
        match mode {
            SslMode::Disable => Self::Disable,
            SslMode::Prefer => Self::Prefer,
            SslMode::Require => Self::Require,
            SslMode::VerifyCa => Self::VerifyCa,
            SslMode::VerifyFull => Self::VerifyFull,
        }
    }
}

/// Default maximum number of pooled connections.
const fn default_max_connections() -> u32 {
    10
}

/// Default time to wait for a pooled connection.
const fn default_acquire_timeout() -> Duration {
    Duration::from_secs(10)
}

/// Opens a request-path catalog transaction: read committed, with a short
/// lock timeout so a contended tenant quota lock fails fast.
pub(crate) const BEGIN_REQUEST: &str = "BEGIN ISOLATION LEVEL READ COMMITTED; \
     SET LOCAL lock_timeout = '1s'; SET LOCAL statement_timeout = '30s'";

/// Sets the request-path timeouts as session defaults when a pooled
/// connection opens, so a request statement run outside a transaction is
/// bounded like one in [`BEGIN_REQUEST`].
pub(crate) const SESSION_DEFAULTS: &str = "SET lock_timeout = '1s'; SET statement_timeout = '30s'";

/// Opens a worker transaction: read committed, with longer lock and
/// statement timeouts than the request path.
pub(crate) const BEGIN_WORKER: &str = "BEGIN ISOLATION LEVEL READ COMMITTED; \
     SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '60s'";

/// Settings of the Postgres connection pool.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PostgresSettings {
    /// Connection URL; may carry credentials.
    pub url: Secret,
    /// TLS mode, overriding any `sslmode` in the URL.
    #[serde(default)]
    pub ssl_mode: SslMode,
    /// PEM file of CA certificates that verify the server.
    #[serde(default)]
    pub ssl_root_cert: Option<PathBuf>,
    /// Maximum number of pooled connections.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Time to wait for a pooled connection.
    #[serde(default = "default_acquire_timeout", with = "seconds")]
    pub acquire_timeout: Duration,
}

impl PostgresSettings {
    /// Settings for `url` with the default pool size, timeout and
    /// `verify-full` TLS.
    #[must_use]
    pub fn new(url: Secret) -> Self {
        Self {
            url,
            ssl_mode: SslMode::default(),
            ssl_root_cert: None,
            max_connections: default_max_connections(),
            acquire_timeout: default_acquire_timeout(),
        }
    }

    /// Open a connection pool and check that the database answers. Every
    /// pooled connection starts with the request-path lock and statement
    /// timeouts as session defaults; transactions set their own.
    ///
    /// # Errors
    ///
    /// Returns [`PoolError`] for an unparseable URL or a failed connection.
    /// Messages never contain the URL or its credentials.
    pub async fn connect(&self) -> Result<Database, PoolError> {
        let url = self.url.expose();
        let mut options: PgConnectOptions = url.parse().map_err(|error: sqlx::Error| {
            PoolError::InvalidUrl(redact_connection_error(url, &error.to_string()))
        })?;
        options = options.ssl_mode(self.ssl_mode.into());
        if let Some(root) = &self.ssl_root_cert {
            options = options.ssl_root_cert(root.as_path());
        }
        let pool = PgPoolOptions::new()
            .max_connections(self.max_connections)
            .acquire_timeout(self.acquire_timeout)
            .after_connect(|connection, _metadata| {
                Box::pin(async move {
                    sqlx::raw_sql(SESSION_DEFAULTS)
                        .execute(connection)
                        .await
                        .map(|_done| ())
                })
            })
            .connect_with(options)
            .await
            .map_err(|error| {
                PoolError::Connect(redact_connection_error(url, &error.to_string()))
            })?;
        Ok(Database {
            pool,
            redactor: Redactor::new(&self.url),
        })
    }
}

/// A connected pool and the means to keep its credentials out of error
/// messages. Catalogs render every database error through it.
#[derive(Clone, Debug)]
pub struct Database {
    /// The connection pool.
    pool: PgPool,
    /// Scrubs the connection URL and password from messages.
    redactor: Redactor,
}

impl Database {
    /// The connection pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Close the pool, waiting for checked-out connections.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// A classified catalog error for `error`, with connection secrets
    /// removed from its message.
    pub(crate) fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        CatalogBackendError::new(classify(error), self.redactor.redact(&error.to_string()))
    }

    /// Open a transaction with `begin`, one of [`BEGIN_REQUEST`] and
    /// [`BEGIN_WORKER`], in a single round trip.
    pub(crate) async fn begin(
        &self,
        begin: &'static str,
    ) -> Result<Transaction<'static, Postgres>, CatalogBackendError> {
        self.pool
            .begin_with(begin)
            .await
            .map_err(|error| self.backend_error(&error))
    }
}

/// Removes a connection URL, any `user:password@` credentials, and the
/// URL's password in raw and percent-decoded form from messages.
#[derive(Clone)]
pub(crate) struct Redactor {
    /// The connection URL.
    url: Secret,
    /// Passwords as written in the URL and percent-decoded.
    passwords: Vec<Secret>,
}

impl fmt::Debug for Redactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Redactor(..)")
    }
}

impl Redactor {
    /// A redactor for `url`.
    pub(crate) fn new(url: &Secret) -> Self {
        let passwords = url_password(url.expose())
            .map(|raw| {
                let mut forms = vec![raw.to_owned()];
                if let Some(decoded) = percent_decode(raw)
                    && decoded != raw
                {
                    forms.push(decoded);
                }
                forms
            })
            .unwrap_or_default()
            .into_iter()
            .filter(|password| !password.is_empty())
            .map(Secret::new)
            .collect();
        Self {
            url: url.clone(),
            passwords,
        }
    }

    /// `message` with secrets removed.
    pub(crate) fn redact(&self, message: &str) -> String {
        self.passwords.iter().fold(
            redact_connection_error(self.url.expose(), message),
            |redacted, password| redacted.replace(password.expose(), "<redacted>"),
        )
    }
}

/// The password of a `scheme://user:password@host` URL as written.
fn url_password(url: &str) -> Option<&str> {
    let (_, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let (userinfo, _host) = authority.rsplit_once('@')?;
    userinfo.split_once(':').map(|(_user, password)| password)
}

/// Decode `%XX` escapes; `None` for a malformed escape or invalid UTF-8.
fn percent_decode(value: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut rest = value.as_bytes().iter();
    while let Some(&byte) = rest.next() {
        if byte == b'%' {
            let high = char::from(*rest.next()?).to_digit(16)?;
            let low = char::from(*rest.next()?).to_digit(16)?;
            bytes.push(u8::try_from(high * 16 + low).ok()?);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).ok()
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

/// The pool could not be opened.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum PoolError {
    /// The connection URL does not parse; the message is redacted.
    #[error("invalid postgres url: {0}")]
    InvalidUrl(String),
    /// The database could not be reached; the message is redacted.
    #[error("postgres connection failed: {0}")]
    Connect(String),
}

/// Remove a connection URL, and any `user:password@` it echoes, from an
/// error message.
#[must_use]
fn redact_connection_error(url: &str, message: &str) -> String {
    scrub_userinfo(&message.replace(url, "<redacted database url>"))
}

/// Remove the `user:password@` credentials of a URL echoed in a message.
#[must_use]
fn scrub_userinfo(message: &str) -> String {
    let Some((before, rest)) = message.split_once("://") else {
        return message.to_owned();
    };
    match rest.split_once('@') {
        Some((_userinfo, after_at)) => format!("{before}://<redacted credentials>@{after_at}"),
        None => message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use batch_gateway_core::secret::Secret;

    use batch_gateway_core::files::catalog::BackendFailure;
    use sqlx::postgres::PgPoolOptions;

    use crate::pool::{
        Database, PoolError, PostgresSettings, Redactor, SslMode, percent_decode,
        redact_connection_error, url_password,
    };

    #[test]
    fn redaction_removes_urls_and_credentials() {
        let url = "postgres://user:supersecret@host.example.com/db";
        let redacted = redact_connection_error(url, &format!("failed to reach {url}"));
        assert!(!redacted.contains("supersecret"), "{redacted}");
        assert!(redacted.contains("<redacted database url>"), "{redacted}");
        let echoed = redact_connection_error(url, "error at postgres://user:supersecret@other/db");
        assert!(!echoed.contains("supersecret"), "{echoed}");
        assert_eq!(redact_connection_error(url, "plain"), "plain");
    }

    #[test]
    fn redactor_removes_the_password_in_every_form() {
        let url = Secret::new("postgres://app:p%40ss-w0rd@db.internal:5432/files?sslmode=disable");
        let redactor = Redactor::new(&url);
        for message in [
            format!("connect {} failed", url.expose()),
            "error returned from database: password p@ss-w0rd rejected".to_owned(),
            "raw p%40ss-w0rd echoed".to_owned(),
            "postgres://app:p%40ss-w0rd@elsewhere/db".to_owned(),
        ] {
            let redacted = redactor.redact(&message);
            assert!(!redacted.contains("p@ss-w0rd"), "{redacted}");
            assert!(!redacted.contains("p%40ss-w0rd"), "{redacted}");
        }
        assert_eq!(
            redactor.redact("relation does not exist"),
            "relation does not exist"
        );
        assert!(!format!("{redactor:?}").contains("w0rd"));
        assert_eq!(url_password("postgres://u:p@h/db"), Some("p"));
        assert_eq!(url_password("postgres://u:p@w@h/db"), Some("p@w"));
        assert_eq!(url_password("postgres://u@h/db"), None);
        assert_eq!(url_password("postgres://h/db?user=a@b"), None);
        assert_eq!(url_password("not a url"), None);
        assert_eq!(percent_decode("a%2Fb%40"), Some("a/b@".to_owned()));
        assert_eq!(percent_decode("bad%zz"), None);
        assert_eq!(percent_decode("bad%4"), None);
        let no_password = Redactor::new(&Secret::new("postgres://h/db"));
        assert_eq!(no_password.redact("plain"), "plain");
    }

    #[tokio::test]
    async fn catalog_errors_are_redacted_and_classified() {
        let url = Secret::new("postgres://app:hunter2@db.internal:5432/files");
        let db = Database {
            pool: PgPoolOptions::new().connect_lazy(url.expose()).unwrap(),
            redactor: Redactor::new(&url),
        };
        let error =
            sqlx::Error::Configuration(format!("bad {} (password hunter2)", url.expose()).into());
        let backend = db.backend_error(&error);
        assert_eq!(backend.failure, BackendFailure::NonRetryable);
        assert!(!backend.message.contains("hunter2"), "{}", backend.message);
        assert!(
            backend.message.contains("<redacted database url>"),
            "{}",
            backend.message
        );
        assert_eq!(
            db.backend_error(&sqlx::Error::PoolClosed).failure,
            BackendFailure::Unavailable
        );
        assert!(!format!("{db:?}").contains("hunter2"));
    }

    #[test]
    fn settings_deserialize_with_defaults() {
        let settings: PostgresSettings =
            serde_json::from_value(serde_json::json!({"url": "postgres://u:p@h/db"})).unwrap();
        assert_eq!(
            settings,
            PostgresSettings::new(Secret::new("postgres://u:p@h/db"))
        );
        assert_eq!(settings.ssl_mode, SslMode::VerifyFull);
        assert_eq!(settings.max_connections, 10);
        assert_eq!(settings.acquire_timeout, Duration::from_secs(10));
        assert!(!format!("{settings:?}").contains("u:p@"));
        let custom: PostgresSettings = serde_json::from_value(serde_json::json!({
            "url": "postgres://h/db", "ssl_mode": "disable", "max_connections": 3,
            "acquire_timeout": 2, "ssl_root_cert": "/ca.pem"
        }))
        .unwrap();
        assert_eq!(custom.ssl_mode, SslMode::Disable);
        assert_eq!(custom.acquire_timeout, Duration::from_secs(2));
        assert!(
            serde_json::from_value::<PostgresSettings>(serde_json::json!({"url": "x", "typo": 1}))
                .is_err()
        );
        for mode in ["prefer", "require", "verify-ca", "verify-full"] {
            serde_json::from_value::<SslMode>(serde_json::json!(mode)).unwrap();
        }
    }

    #[tokio::test]
    async fn invalid_url_is_rejected_without_leaking_it() {
        let settings = PostgresSettings::new(Secret::new("notaurl://user:supersecret@"));
        let error = settings.connect().await.unwrap_err();
        assert!(matches!(error, PoolError::InvalidUrl(_)), "{error:?}");
        assert!(!error.to_string().contains("supersecret"), "{error}");
    }
}
