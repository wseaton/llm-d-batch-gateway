//! A real gateway on ephemeral ports over a disposable Postgres container
//! and a filesystem byte store, driven with reqwest.

#![allow(dead_code, reason = "each test binary uses a different subset")]

use std::{
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    time::Duration,
};

use batch_gateway::{
    app::{self, Running},
    config::Config,
    migrate::{self, Mode},
};
use batch_gateway_core::ids::{OpensslRandom, random_token};
use reqwest::{Client, Method, RequestBuilder, Response, multipart};
use serde_json::Value;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};

/// Header carrying the tenant in every test gateway.
pub const TENANT_HEADER: &str = "x-tenant";

/// The proxy token header, the default.
pub const PROXY_TOKEN_HEADER: &str = "x-gateway-token";

/// The proxy token every test gateway is configured with.
pub const PROXY_TOKEN: &str = "test-proxy-token";

/// The environment of a test gateway: only the proxy token.
pub fn env(name: &str) -> Option<String> {
    (name == "BATCH_GATEWAY_PROXY_TOKEN").then(|| PROXY_TOKEN.to_owned())
}

/// A running Postgres container.
pub struct Postgres {
    /// The container; stop it to make Postgres unreachable.
    pub container: ContainerAsync<GenericImage>,
    /// Connection URL with credentials.
    pub url: String,
}

impl Postgres {
    /// Start a container and wait until it accepts connections.
    pub async fn start() -> Self {
        let container = GenericImage::new("postgres", "17-alpine")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .start()
            .await
            .unwrap();
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        for _ in 0..60 {
            if sqlx::PgPool::connect(&url).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Self { container, url }
    }
}

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    /// Create a uniquely named directory.
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "batch-gateway-it-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Regular files below `dir`, relative to it; empty when it is missing.
    pub fn files_in(dir: &Path) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    out.push(
                        path.strip_prefix(root)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, dir, &mut out);
        out.sort();
        out
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Settings a test varies; everything else is fixed.
#[derive(Clone, Debug)]
pub struct Options {
    /// `roles`.
    pub roles: &'static str,
    /// `files.max_file_bytes`.
    pub max_file_bytes: u64,
    /// `files.tenant_quota_bytes`.
    pub tenant_quota_bytes: u64,
    /// `files.default_expires_after`.
    pub default_expires_after: Option<u32>,
    /// `tenancy.default_tenant`.
    pub default_tenant: Option<&'static str>,
    /// `api.max_json_body_bytes`.
    pub max_json_body_bytes: u64,
    /// `api.shutdown_delay`.
    pub shutdown_delay: u64,
    /// `api.shutdown_timeout`.
    pub shutdown_timeout: u64,
    /// `gc.interval`.
    pub gc_interval: u64,
    /// `batches.pass_through_headers`.
    pub pass_through_headers: &'static str,
    /// Further `api` settings, as YAML indented by two spaces.
    pub api_settings: String,
    /// Further `observability` settings, as YAML indented by two spaces.
    pub observability_settings: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            roles: "[api]",
            max_file_bytes: 1024 * 1024,
            tenant_quota_bytes: 64 * 1024 * 1024,
            default_expires_after: None,
            default_tenant: None,
            max_json_body_bytes: 16 * 1024,
            shutdown_delay: 0,
            shutdown_timeout: 30,
            gc_interval: 1,
            pass_through_headers: "[]",
            api_settings: String::new(),
            observability_settings: String::new(),
        }
    }
}

/// The `sealing` section of every test configuration, with a fresh
/// symmetric key in `dir`.
pub fn sealing_section(dir: &Path) -> String {
    let key = dir.join("sealing.key");
    std::fs::write(&key, random_token(&OpensslRandom).unwrap().repeat(2)).unwrap();
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    format!(
        "sealing:\n  symmetric:\n    active_key: test\n    keys:\n      - id: test\n        file: {}\n",
        key.display()
    )
}

/// Apply the migrations of the tables `config` names.
pub async fn migrated(config: &Config) {
    migrate::run(config, Mode::Apply, &mut std::io::sink())
        .await
        .unwrap();
}

/// The configuration text of a test gateway.
pub fn config_text(postgres_url: &str, dir: &Path, options: &Options) -> String {
    let root = dir.join("store");
    let default_tenant = options.default_tenant.map_or(String::new(), |tenant| {
        format!("  default_tenant: {tenant}\n")
    });
    let default_expires_after = options
        .default_expires_after
        .map_or(String::new(), |seconds| {
            format!("  default_expires_after: {seconds}\n")
        });
    format!(
        "roles: {roles}
api:
  listen: 127.0.0.1:0
  max_json_body_bytes: {max_json}
  shutdown_delay: {delay}
  shutdown_timeout: {shutdown}
{api_settings}observability:
  listen: 127.0.0.1:0
{observability_settings}tenancy:
  header: {TENANT_HEADER}
{default_tenant}postgres:
  url: {postgres_url}
  ssl_mode: disable
store:
  filesystem:
    root: {root}
files:
  max_file_bytes: {max_file}
  tenant_quota_bytes: {quota}
  upload_timeout: 20
  reconciliation_timeout: 5
  abandon_after: 30
{default_expires_after}batches:
  pass_through_headers: {headers}
gc:
  interval: {gc}
logging:
  format: text
{sealing}",
        roles = options.roles,
        max_json = options.max_json_body_bytes,
        delay = options.shutdown_delay,
        shutdown = options.shutdown_timeout,
        root = root.display(),
        max_file = options.max_file_bytes,
        quota = options.tenant_quota_bytes,
        headers = options.pass_through_headers,
        gc = options.gc_interval,
        sealing = sealing_section(dir),
        api_settings = options.api_settings,
        observability_settings = options.observability_settings,
    )
}

/// A running gateway.
pub struct Gateway {
    /// Base URL of the API listener.
    pub api: String,
    /// Base URL of the observability listener.
    pub obs: String,
    /// The roles; taken by [`Gateway::stop`].
    pub running: Option<Running>,
    /// Holds the store and the key.
    pub dir: TempDir,
    /// HTTP client.
    pub client: Client,
}

impl Gateway {
    /// Start a gateway on `postgres` with `options`.
    pub async fn start(postgres: &Postgres, options: Options) -> Self {
        let dir = TempDir::new();
        let text = config_text(&postgres.url, dir.path(), &options);
        let config = Config::parse(&text, env).unwrap();
        let validated = config.validate().unwrap();
        migrated(&config).await;
        let running = app::start(&config, validated).await.unwrap();
        let api = running
            .api_address()
            .map_or(String::new(), |address| format!("http://{address}"));
        let obs = format!("http://{}", running.observability_address());
        Self {
            api,
            obs,
            running: Some(running),
            dir,
            client: Client::new(),
        }
    }

    /// Shut down and wait for every task.
    pub async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            running.shutdown().await.unwrap();
        }
    }

    /// A request to the API listener as `tenant`.
    pub fn request(&self, method: Method, tenant: &str, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.api))
            .header(TENANT_HEADER, tenant)
            .header(PROXY_TOKEN_HEADER, PROXY_TOKEN)
    }

    /// `GET` as `tenant`.
    pub fn get(&self, tenant: &str, path: &str) -> RequestBuilder {
        self.request(Method::GET, tenant, path)
    }

    /// `POST` as `tenant`.
    pub fn post(&self, tenant: &str, path: &str) -> RequestBuilder {
        self.request(Method::POST, tenant, path)
    }

    /// `DELETE` as `tenant`.
    pub fn delete(&self, tenant: &str, path: &str) -> RequestBuilder {
        self.request(Method::DELETE, tenant, path)
    }

    /// Upload `content` and return the response.
    pub async fn upload_response(
        &self,
        tenant: &str,
        purpose: &str,
        filename: &str,
        content: Vec<u8>,
    ) -> Response {
        let form = multipart::Form::new()
            .text("purpose", purpose.to_owned())
            .part(
                "file",
                multipart::Part::bytes(content).file_name(filename.to_owned()),
            );
        self.post(tenant, "/v1/files")
            .multipart(form)
            .send()
            .await
            .unwrap()
    }

    /// Upload `content` and return the file object.
    pub async fn upload(
        &self,
        tenant: &str,
        purpose: &str,
        filename: &str,
        content: Vec<u8>,
    ) -> Value {
        let response = self
            .upload_response(tenant, purpose, filename, content)
            .await;
        json(response, 200).await
    }

    /// Create a batch over `input_file_id`.
    pub async fn create_batch(&self, tenant: &str, input_file_id: &str) -> Value {
        let response = self
            .post(tenant, "/v1/batches")
            .json(&serde_json::json!({
                "input_file_id": input_file_id,
                "endpoint": "/v1/chat/completions",
                "completion_window": "24h",
            }))
            .send()
            .await
            .unwrap();
        json(response, 200).await
    }

    /// Run SQL against the gateway database.
    pub async fn sql(postgres: &Postgres, sql: &str) {
        let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }

    /// The Prometheus exposition.
    pub async fn metrics(&self) -> String {
        self.client
            .get(format!("{}/metrics", self.obs))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    }
}

/// A batch JSONL line.
pub fn batch_line(custom_id: &str) -> String {
    format!(
        "{{\"custom_id\":\"{custom_id}\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{{\"model\":\"m\",\"messages\":[{{\"role\":\"user\",\"content\":\"hi\"}}]}}}}\n"
    )
}

/// The JSON body of `response`, asserting its status.
pub async fn json(response: Response, status: u16) -> Value {
    let actual = response.status().as_u16();
    let text = response.text().await.unwrap();
    assert_eq!(actual, status, "unexpected status, body: {text}");
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{error}: {text}"))
}

/// Assert `response` is exactly the OpenAI error envelope given.
pub async fn assert_error(
    response: Response,
    status: u16,
    error_type: &str,
    message: &str,
    param: Option<&str>,
) {
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body = json(response, status).await;
    assert_eq!(
        body,
        serde_json::json!({
            "error": {
                "message": message,
                "type": error_type,
                "param": param,
                "code": null,
            }
        })
    );
}

/// The OpenAI error envelope of `response` as `(status, body)`.
pub async fn error_of(response: Response) -> (u16, Value) {
    let status = response.status().as_u16();
    let body = response.json().await.unwrap();
    (status, body)
}

/// An OpenAI error envelope.
pub fn envelope(error_type: &str, message: &str, param: Option<&str>) -> Value {
    serde_json::json!({
        "error": {"message": message, "type": error_type, "param": param, "code": null}
    })
}

/// Poll `check` every 200ms for up to 30s.
pub async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..150 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("timed out waiting for {what}");
}
