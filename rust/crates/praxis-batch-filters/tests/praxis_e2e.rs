//! End-to-end tests of the filters inside a praxis-ai server binary linking
//! this crate, over a disposable Postgres container and a filesystem byte
//! store. `tests/praxis-ai.sh test` builds the binary and runs them with
//! `PRAXIS_AI_BIN` set.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use batch_gateway_core::{
    api::owner::Tenancy,
    files::{
        contracts::FilePurpose,
        service::{
            FileService as _, NewFileContent,
            default::{DefaultFileService, FileServiceConfig},
        },
        store::{FileStore as _, object_store_adapter::ObjectStoreFileStore},
    },
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    secret::Secret,
};
use batch_gateway_postgres::{
    files::{PostgresFileCatalog, schema::files_table},
    pool::{PostgresSettings, SslMode},
};
use bytes::Bytes;
use reqwest::{Client, Method, Response, StatusCode, multipart};
use serde_json::{Value, json};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::process::{Child, Command};

const TENANT_HEADER: &str = "x-tenant";
const MAX_JSON_BODY_BYTES: usize = 4096;
const FILES_TABLE: &str = "e2e_files";

struct Postgres {
    _container: ContainerAsync<GenericImage>,
    url: String,
}

impl Postgres {
    async fn start() -> Self {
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
        Self {
            _container: container,
            url,
        }
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "praxis-batch-filters-e2e-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn praxis_ai_bin() -> PathBuf {
    match std::env::var_os("PRAXIS_AI_BIN") {
        Some(path) => PathBuf::from(path),
        None => panic!(
            "PRAXIS_AI_BIN must name a praxis-ai binary built with this crate; run tests/praxis-ai.sh test"
        ),
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn filter_entry(filter: &str, prefix: &str, postgres_url: &str, root: &Path) -> String {
    format!(
        r#"      - filter: {filter}
        conditions:
          - when:
              path_prefix: "{prefix}"
        api:
          max_json_body_bytes: {MAX_JSON_BODY_BYTES}
        tenancy:
          header: {TENANT_HEADER}
        postgres:
          url: "{postgres_url}"
          ssl_mode: disable
          acquire_timeout: 2
        store:
          filesystem:
            root: "{root}"
        files:
          table: {FILES_TABLE}
          max_file_bytes: 1048576
          default_expires_after: 86400
        sealing:
          enabled: false
"#,
        root = root.display(),
    )
}

fn praxis_config(port: u16, admin_port: u16, postgres_url: &str, root: &Path) -> String {
    format!(
        r#"admin:
  metrics_address: "127.0.0.1:{admin_port}"
body_limits:
  max_request_bytes: 2097152
  max_response_bytes: 10485760
listeners:
  - name: api
    address: "127.0.0.1:{port}"
    filter_chains:
      - main
filter_chains:
  - name: main
    filters:
      - filter: request_id
{files}{batches}      - filter: static_response
        status: 404
        headers:
          - name: Content-Type
            value: application/json
        body: '{{"error": "not found"}}'
"#,
        files = filter_entry("batch_gateway_files", "/v1/files", postgres_url, root),
        batches = filter_entry("batch_gateway_batches", "/v1/batches", postgres_url, root),
    )
}

struct Praxis {
    _child: Child,
    base: String,
    log: PathBuf,
    client: Client,
}

impl Praxis {
    async fn start(dir: &Path, postgres_url: &str) -> Self {
        let port = free_port();
        let root = dir.join("store");
        let config = dir.join("praxis.yaml");
        std::fs::write(
            &config,
            praxis_config(port, free_port(), postgres_url, &root),
        )
        .unwrap();
        let log = dir.join("praxis.log");
        let output = std::fs::File::create(&log).unwrap();
        let child = Command::new(praxis_ai_bin())
            .arg("-c")
            .arg(&config)
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let praxis = Self {
            _child: child,
            base: format!("http://127.0.0.1:{port}"),
            log,
            client: Client::new(),
        };
        for _ in 0..120 {
            if praxis
                .client
                .get(format!("{}/ready-probe", praxis.base))
                .send()
                .await
                .is_ok()
            {
                return praxis;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        panic!("praxis-ai did not start:\n{}", praxis.log_text());
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn request(&self, method: Method, path: &str, tenant: Option<&str>) -> reqwest::RequestBuilder {
        let builder = self.client.request(method, format!("{}{path}", self.base));
        match tenant {
            Some(tenant) => builder.header(TENANT_HEADER, tenant),
            None => builder,
        }
    }
}

async fn json_of(response: Response) -> (StatusCode, reqwest::header::HeaderMap, Value) {
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.bytes().await.unwrap();
    let value = serde_json::from_slice(&body).unwrap_or_else(|error| {
        panic!(
            "{status}: not JSON ({error}): {}",
            String::from_utf8_lossy(&body)
        )
    });
    (status, headers, value)
}

fn owner(tenant: &str) -> StateOwner {
    Tenancy::new(TENANT_HEADER, None)
        .unwrap()
        .resolve(&[(TENANT_HEADER, tenant.as_bytes())])
        .unwrap()
}

async fn seed_batch_input(
    postgres_url: &str,
    root: &Path,
    tenant: &str,
    content: &'static [u8],
) -> String {
    let settings = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(postgres_url))
    };
    let db = settings.connect().await.unwrap();
    let config = FileServiceConfig::default();
    let store =
        Arc::new(ObjectStoreFileStore::local(root, config.stale_write_after().unwrap()).unwrap());
    let catalog = PostgresFileCatalog::new(
        db,
        files_table(FILES_TABLE).unwrap(),
        10 * 1024 * 1024 * 1024,
        store.identity(),
    )
    .await
    .unwrap();
    let files =
        DefaultFileService::new(Arc::new(catalog), store, Arc::new(OpensslRandom), config).unwrap();
    let info = files
        .create_file(
            &owner(tenant),
            NewFileContent {
                filename: "input.jsonl".to_owned(),
                purpose: FilePurpose::Batch,
                expires_after: None,
                size: Some(u64::try_from(content.len()).unwrap()),
            },
            Box::pin(futures::stream::iter([Ok::<_, std::io::Error>(
                Bytes::from_static(content),
            )])),
        )
        .await
        .unwrap();
    info.id.to_string()
}

const INPUT: &[u8] = b"{\"custom_id\":\"r1\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}}\n";

#[tokio::test]
async fn files_and_batches_are_served_inside_praxis() {
    let postgres = Postgres::start().await;
    let dir = TempDir::new();
    let praxis = Praxis::start(dir.path(), &postgres.url).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/models", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body,
        json!({"error": "not found"}),
        "unknown routes continue down the chain"
    );

    let (status, headers, body) = json_of(
        praxis
            .request(Method::PUT, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET, POST");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, headers, _body) = json_of(
        praxis
            .request(Method::PATCH, "/v1/batches/batch_x", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", None)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        body["error"]["message"],
        "Missing tenant header 'x-tenant'."
    );

    let (status, headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}\n{}", praxis.log_text());
    assert_eq!(body["object"], "list");
    assert_eq!(body["data"], json!([]));
    assert_eq!(headers["content-type"], "application/json");
    assert!(headers.contains_key("x-request-id"), "{headers:?}");

    let response = praxis
        .request(Method::GET, "/v1/batches", Some("acme"))
        .header("x-request-id", "client-chosen-1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-request-id"], "client-chosen-1");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files?limit=abc", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let file_id = seed_batch_input(&postgres.url, &dir.path().join("store"), "acme", INPUT).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"][0]["id"], file_id.as_str());

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, &format!("/v1/files/{file_id}"), Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], file_id.as_str());
    assert_eq!(body["bytes"], INPUT.len());
    assert_eq!(body["purpose"], "batch");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, &format!("/v1/files/{file_id}"), Some("other"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "tenants are isolated: {body}"
    );

    let download = praxis
        .request(
            Method::GET,
            &format!("/v1/files/{file_id}/content"),
            Some("acme"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(
        download.headers()["content-type"],
        "application/octet-stream"
    );
    assert!(
        download.headers().get("content-length").is_none(),
        "praxis streams terminal responses chunked: {:?}",
        download.headers()
    );
    assert_eq!(download.headers()["transfer-encoding"], "chunked");
    assert_eq!(
        download.headers()["content-disposition"],
        "attachment; filename=\"input.jsonl\"; filename*=UTF-8''input.jsonl"
    );
    assert_eq!(download.bytes().await.unwrap().as_ref(), INPUT);

    let form = multipart::Form::new().text("purpose", "batch").part(
        "file",
        multipart::Part::bytes(INPUT.to_vec()).file_name("x.jsonl"),
    );
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}\n{}", praxis.log_text());
    let uploaded_id = body["id"].as_str().unwrap().to_owned();
    assert!(uploaded_id.starts_with("file-"), "{body}");
    assert_eq!(body["object"], "file");
    assert_eq!(body["filename"], "x.jsonl");
    assert_eq!(body["bytes"], INPUT.len());
    assert_eq!(body["purpose"], "batch");
    assert_eq!(
        body["expires_at"].as_i64().unwrap() - body["created_at"].as_i64().unwrap(),
        86_400,
        "files.default_expires_after applies: {body}"
    );

    let download = praxis
        .request(
            Method::GET,
            &format!("/v1/files/{uploaded_id}/content"),
            Some("acme"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), StatusCode::OK);
    assert_eq!(download.bytes().await.unwrap().as_ref(), INPUT);

    let form = multipart::Form::new()
        .part(
            "file",
            multipart::Part::bytes(INPUT.to_vec()).file_name("late.jsonl"),
        )
        .text("purpose", "batch");
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "purpose may follow the file: {body}"
    );

    let form = multipart::Form::new().text("purpose", "nonsense").part(
        "file",
        multipart::Part::bytes(INPUT.to_vec()).file_name("x.jsonl"),
    );
    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .multipart(form)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["param"], "purpose");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"]["message"],
        "The multipart form is malformed: Invalid `boundary` for `multipart/form-data` request"
    );

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "multipart/form-data; boundary=XyZ")
            .body(
                "--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a\"\r\n\r\nabc",
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "truncated form: {body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/files", Some("acme"))
            .header("content-type", "multipart/form-data; boundary=XyZ")
            .body(vec![b'x'; 1_048_576 + 65_536 + 1])
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body, json!({"error": "request body too large"}));

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files?purpose=batch", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"].as_array().unwrap().len(), 3, "{body}");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .header("content-type", "application/json")
            .body("{")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .header("content-type", "application/json")
            .body(vec![b' '; MAX_JSON_BODY_BYTES + 1])
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        body,
        json!({"error": "request body too large"}),
        "praxis rejects past the declared StreamBuffer limit"
    );

    let create = json!({
        "input_file_id": file_id,
        "endpoint": "/v1/chat/completions",
        "completion_window": "24h",
    });
    let (status, _headers, batch) = json_of(
        praxis
            .request(Method::POST, "/v1/batches", Some("acme"))
            .json(&create)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{batch}");
    let batch_id = batch["id"].as_str().unwrap().to_owned();
    assert_eq!(batch["input_file_id"], file_id.as_str());
    assert_eq!(batch["status"], "validating");

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/batches/{batch_id}"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], batch_id.as_str());

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/batches?limit=1", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"][0]["id"], batch_id.as_str());

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/batches/{batch_id}"),
                Some("other"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::POST,
                &format!("/v1/batches/{batch_id}/cancel"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        matches!(body["status"].as_str(), Some("cancelling" | "cancelled")),
        "{body}"
    );

    let (status, _headers, body) = json_of(
        praxis
            .request(
                Method::DELETE,
                &format!("/v1/files/{file_id}"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"id": file_id, "object": "file", "deleted": true})
    );

    let (status, _headers, _body) = json_of(
        praxis
            .request(
                Method::GET,
                &format!("/v1/files/{file_id}/content"),
                Some("acme"),
            )
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unreachable_postgres_answers_503_without_breaking_other_routes() {
    let dir = TempDir::new();
    let closed = format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres",
        free_port()
    );
    let praxis = Praxis::start(dir.path(), &closed).await;

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/files", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["type"], "server_error");

    let (status, _headers, body) = json_of(
        praxis
            .request(Method::GET, "/v1/models", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "not found"}));

    let (status, headers, _body) = json_of(
        praxis
            .request(Method::PUT, "/v1/batches", Some("acme"))
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::METHOD_NOT_ALLOWED,
        "405 needs no services"
    );
    assert_eq!(headers["allow"], "POST, GET");
}

#[tokio::test]
async fn invalid_filter_configuration_fails_validation() {
    let dir = TempDir::new();
    let config = dir.path().join("praxis.yaml");
    let valid = praxis_config(
        free_port(),
        free_port(),
        "postgres://db/x",
        &dir.path().join("store"),
    );
    std::fs::write(&config, &valid).unwrap();
    let output = Command::new(praxis_ai_bin())
        .arg("-t")
        .arg("-c")
        .arg(&config)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    std::fs::write(
        &config,
        valid.replace("table: e2e_files", "table: 'bad table'"),
    )
    .unwrap();
    let output = Command::new(praxis_ai_bin())
        .arg("-t")
        .arg("-c")
        .arg(&config)
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("batch_gateway_files: invalid files.table"),
        "{stderr}"
    );
}
