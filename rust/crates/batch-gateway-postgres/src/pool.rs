//! Connection pool setup and redaction of connection secrets from errors.

use std::{
    fmt,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use batch_gateway_core::{files::catalog::CatalogBackendError, secret::Secret};
use serde::Deserialize;
use sqlx::{
    Connection as _, PgPool, Postgres, Transaction,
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

/// How long a pooled connection may sit idle before it is pinged on
/// acquire. A connection used more recently goes straight to its caller,
/// unless it has been idle since before the pool last lost a connection.
pub const PING_IDLE_AFTER: Duration = Duration::from_secs(1);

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
    /// timeouts as session defaults; transactions set their own. A
    /// connection is pinged before use when it has been idle for
    /// [`PING_IDLE_AFTER`] or since before the pool last saw a connection
    /// fail, in a statement or in such a ping, so after a server restart
    /// one statement fails, retryably, before every idle connection is
    /// checked.
    ///
    /// # Errors
    ///
    /// Returns [`PoolError`] for an unparseable URL or a failed connection.
    /// Messages never contain the URL or its credentials.
    pub async fn connect(&self) -> Result<Database, PoolError> {
        let url = self.url.expose();
        let redactor = Redactor::new(&self.url);
        let mut options: PgConnectOptions = url.parse().map_err(|error: sqlx::Error| {
            PoolError::InvalidUrl(redactor.redact(&error.to_string()))
        })?;
        options = options.ssl_mode(self.ssl_mode.into());
        if let Some(root) = &self.ssl_root_cert {
            options = options.ssl_root_cert(root.as_path());
        }
        let losses = Arc::new(Losses::new());
        let pool = PgPoolOptions::new()
            .max_connections(self.max_connections)
            .acquire_timeout(self.acquire_timeout)
            .test_before_acquire(false)
            .before_acquire({
                let losses = Arc::clone(&losses);
                move |connection, metadata| {
                    let check = (metadata.idle_for >= PING_IDLE_AFTER
                        || losses.idle_since_last(metadata.idle_for))
                    .then(|| Arc::clone(&losses));
                    Box::pin(async move {
                        if let Some(losses) = check {
                            connection
                                .ping()
                                .await
                                .inspect_err(|_error| losses.record())?;
                        }
                        Ok(true)
                    })
                }
            })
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
            .map_err(|error| PoolError::Connect(redactor.redact(&error.to_string())))?;
        Ok(Database {
            pool,
            shared: Arc::new(DatabaseShared { redactor, losses }),
        })
    }
}

/// Shared non-pool state of [`Database`].
#[derive(Debug)]
struct DatabaseShared {
    /// Scrubs the connection URL and password from messages.
    redactor: Redactor,
    /// When a connection of the pool last failed.
    losses: Arc<Losses>,
}

/// A connected pool and the means to keep its credentials out of error
/// messages. Catalogs render every database error through it.
#[derive(Clone, Debug)]
pub struct Database {
    /// The connection pool.
    pool: PgPool,
    /// Shared redactor and connection-loss tracker.
    shared: Arc<DatabaseShared>,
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
    /// A connection failure is recorded, so connections idle since then are
    /// pinged before their next use.
    pub(crate) fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        if is_connection_loss(error) {
            self.shared.losses.record();
        }
        CatalogBackendError::new(
            classify(error),
            self.shared.redactor.redact(&error.to_string()),
        )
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

/// Whether `error` means the connection it ran on is gone: an IO, TLS or
/// protocol failure, a connection exception (SQLSTATE class 08) or a
/// server shutdown (57P01, 57P02).
fn is_connection_loss(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => true,
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|code| code.starts_with("08") || matches!(&*code, "57P01" | "57P02")),
        _ => false,
    }
}

/// The time a pool last lost a connection, as nanoseconds after `origin`
/// plus one; zero until the first loss.
#[derive(Debug)]
struct Losses {
    /// The reference instant.
    origin: Instant,
    /// The last loss.
    last: AtomicU64,
}

impl Losses {
    /// No loss yet.
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            last: AtomicU64::new(0),
        }
    }

    /// Nanoseconds from `origin` to now, plus one.
    fn now(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .saturating_add(1)
    }

    /// Record a loss now.
    fn record(&self) {
        self.last.fetch_max(self.now(), Ordering::Relaxed);
    }

    /// Whether a connection idle for `idle_for` went idle at or before the
    /// last loss.
    fn idle_since_last(&self, idle_for: Duration) -> bool {
        let last = self.last.load(Ordering::Relaxed);
        let idle_for = u64::try_from(idle_for.as_nanos()).unwrap_or(u64::MAX);
        last != 0 && self.now().saturating_sub(idle_for) <= last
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
            scrub_userinfo(&message.replace(self.url.expose(), "<redacted database url>")),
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

/// Remove the `user:password@` credentials of every URL echoed in a
/// message: everything between `://` and the last `@` before the next
/// whitespace.
#[must_use]
pub(crate) fn scrub_userinfo(message: &str) -> String {
    let mut scrubbed = String::with_capacity(message.len());
    let mut rest = message;
    while let Some((before, after)) = rest.split_once("://") {
        scrubbed.push_str(before);
        scrubbed.push_str("://");
        let end = after.find(char::is_whitespace).unwrap_or(after.len());
        let (url, tail) = after.split_at_checked(end).unwrap_or((after, ""));
        match url.rsplit_once('@') {
            Some((_userinfo, host)) => {
                scrubbed.push_str("<redacted credentials>@");
                scrubbed.push_str(host);
            }
            None => scrubbed.push_str(url),
        }
        rest = tail;
    }
    scrubbed.push_str(rest);
    scrubbed
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use batch_gateway_core::secret::Secret;

    use batch_gateway_core::files::catalog::BackendFailure;
    use sqlx::postgres::PgPoolOptions;

    use crate::pool::{
        Database, DatabaseShared, Losses, PoolError, PostgresSettings, Redactor, SslMode,
        is_connection_loss, percent_decode, scrub_userinfo, url_password,
    };

    #[test]
    fn redaction_removes_urls_and_credentials() {
        let url = "postgres://user:supersecret@host.example.com/db";
        let redactor = Redactor::new(&Secret::new(url));
        let redacted = redactor.redact(&format!("failed to reach {url}"));
        assert!(!redacted.contains("supersecret"), "{redacted}");
        assert!(redacted.contains("<redacted database url>"), "{redacted}");
        let echoed = redactor.redact("error at postgres://user:supersecret@other/db");
        assert!(!echoed.contains("supersecret"), "{echoed}");
        assert_eq!(redactor.redact("plain"), "plain");
        assert_eq!(
            scrub_userinfo("error at postgres://u:p@ss@host.example.com/db"),
            "error at postgres://<redacted credentials>@host.example.com/db"
        );
    }

    #[test]
    fn scrubbing_removes_userinfo_with_reserved_characters_in_the_password() {
        for password in ["p@ss", "pa/ss", "pa?ss", "pa#ss", "a@b/c?d#e", "p:a:ss"] {
            let message = format!("listen failed: postgres://app:{password}@db.internal:5432/x");
            let scrubbed = scrub_userinfo(&message);
            assert_eq!(
                scrubbed, "listen failed: postgres://<redacted credentials>@db.internal:5432/x",
                "{password}"
            );
        }
        assert_eq!(
            scrub_userinfo("a postgres://u:pa/ss@h/db b postgres://v:w@k c"),
            "a postgres://<redacted credentials>@h/db b postgres://<redacted credentials>@k c"
        );
        assert_eq!(
            scrub_userinfo("at postgres://u:p@h/db?application_name=a@b\tthen"),
            "at postgres://<redacted credentials>@b\tthen"
        );
        for untouched in [
            "postgres://db.internal:5432/x failed",
            "postgres://h/db?sslmode=disable#frag",
            "see https://example.com/a?b=c and mail ops@example.com",
            "no url at all",
            "",
            "trailing ://",
        ] {
            assert_eq!(scrub_userinfo(untouched), untouched);
        }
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
            shared: Arc::new(DatabaseShared {
                redactor: Redactor::new(&url),
                losses: Arc::new(Losses::new()),
            }),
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
    fn connection_losses_are_told_from_other_failures() {
        let io = sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
        assert!(is_connection_loss(&io));
        assert!(is_connection_loss(&sqlx::Error::Protocol("eof".into())));
        assert!(!is_connection_loss(&sqlx::Error::PoolTimedOut));
        assert!(!is_connection_loss(&sqlx::Error::RowNotFound));
    }

    #[tokio::test]
    async fn a_connection_loss_marks_connections_idle_since_before_it() {
        let losses = Losses::new();
        assert!(!losses.idle_since_last(Duration::from_secs(3_600)));
        tokio::time::sleep(Duration::from_millis(20)).await;
        losses.record();
        assert!(losses.idle_since_last(Duration::from_millis(10)));
        assert!(!losses.idle_since_last(Duration::ZERO));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(losses.idle_since_last(Duration::from_millis(30)));
        assert!(!losses.idle_since_last(Duration::from_millis(5)));
        let url = Secret::new("postgres://h/db");
        let db = Database {
            pool: PgPoolOptions::new().connect_lazy(url.expose()).unwrap(),
            shared: Arc::new(DatabaseShared {
                redactor: Redactor::new(&url),
                losses: Arc::new(Losses::new()),
            }),
        };
        db.backend_error(&sqlx::Error::RowNotFound);
        assert!(!db.shared.losses.idle_since_last(Duration::from_secs(3_600)));
        db.backend_error(&sqlx::Error::Protocol("eof".into()));
        assert!(db.shared.losses.idle_since_last(Duration::from_millis(1)));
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
