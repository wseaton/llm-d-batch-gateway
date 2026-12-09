//! Routing errors, owner resolution, request ids, the observability
//! listener, graceful shutdown and the command line.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{process::Command, time::Duration};

use futures::StreamExt as _;
use reqwest::Method;

use crate::common::{
    Gateway, Options, Postgres, TENANT_HEADER, TempDir, assert_error, config_text, json,
};

#[tokio::test(flavor = "multi_thread")]
async fn routing_and_owner_errors_are_openai_envelopes() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = "file-0123456789abcdef0123456789abcdef";

    for (method, path) in [
        (Method::GET, "/v1/nope"),
        (Method::GET, "/v1/files/a/b/c"),
        (Method::GET, "/"),
        (Method::POST, "/v2/files"),
    ] {
        assert_error(
            gateway
                .request(method.clone(), "t1", path)
                .send()
                .await
                .unwrap(),
            404,
            "invalid_request_error",
            &format!("Invalid URL ({method} {path})"),
            None,
        )
        .await;
    }

    for (method, path, allow) in [
        (Method::PUT, "/v1/files".to_owned(), "GET, POST"),
        (Method::DELETE, "/v1/batches".to_owned(), "POST, GET"),
        (Method::POST, format!("/v1/files/{file_id}"), "GET, DELETE"),
        (
            Method::DELETE,
            format!("/v1/files/{file_id}/content"),
            "GET",
        ),
        (Method::GET, "/v1/batches/batch_1/cancel".to_owned(), "POST"),
        (Method::PATCH, "/v1/batches/batch_1".to_owned(), "GET"),
        (Method::POST, "/health".to_owned(), "GET"),
    ] {
        let response = gateway
            .request(method.clone(), "t1", &path)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.headers()["allow"].to_str().unwrap(),
            allow,
            "{method} {path}"
        );
        assert_error(
            response,
            405,
            "invalid_request_error",
            &format!("Method {method} is not allowed for {path}."),
            None,
        )
        .await;
    }

    assert_error(
        gateway
            .client
            .get(format!("{}/v1/files", gateway.api))
            .send()
            .await
            .unwrap(),
        401,
        "invalid_request_error",
        &format!("Missing tenant header '{TENANT_HEADER}'."),
        None,
    )
    .await;
    assert_error(
        gateway
            .client
            .get(format!("{}/v1/files", gateway.api))
            .header(TENANT_HEADER, "a")
            .header(TENANT_HEADER, "b")
            .send()
            .await
            .unwrap(),
        401,
        "invalid_request_error",
        &format!("The tenant header '{TENANT_HEADER}' must appear once."),
        None,
    )
    .await;

    for (path, message) in [
        (
            "/v1/files/not-an-id".to_owned(),
            "No such File object: not-an-id",
        ),
        (
            "/v1/batches/batch_nothex".to_owned(),
            "No such Batch object: batch_nothex",
        ),
    ] {
        assert_error(
            gateway.get("t1", &path).send().await.unwrap(),
            404,
            "invalid_request_error",
            message,
            Some("id"),
        )
        .await;
    }
    let undecodable = gateway.get("t1", "/v1/files/%FF").send().await.unwrap();
    let body = json(undecodable, 400).await;
    assert_eq!(body["error"]["param"], "file_id");

    let health = gateway
        .client
        .get(format!("{}/health", gateway.api))
        .send()
        .await
        .unwrap();
    assert_eq!(json(health, 200).await, serde_json::json!({"status": "ok"}));

    let echoed = gateway
        .get("t1", "/v1/files")
        .header("x-request-id", "req-123")
        .send()
        .await
        .unwrap();
    assert_eq!(echoed.headers()["x-request-id"], "req-123");
    let generated = gateway.get("t1", "/v1/nope").send().await.unwrap();
    let id = generated.headers()["x-request-id"].to_str().unwrap();
    assert_eq!(id.len(), 32);
    assert!(id.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_tenant_admits_requests_without_the_header() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            default_tenant: Some("anonymous"),
            ..Options::default()
        },
    )
    .await;
    let form = reqwest::multipart::Form::new()
        .text("purpose", "batch")
        .part(
            "file",
            reqwest::multipart::Part::bytes(b"x".to_vec()).file_name("a.jsonl"),
        );
    let created = json(
        gateway
            .client
            .post(format!("{}/v1/files", gateway.api))
            .multipart(form)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let listed = json(
        gateway.get("anonymous", "/v1/files").send().await.unwrap(),
        200,
    )
    .await;
    assert_eq!(listed["data"][0]["id"], created["id"]);
    let other = json(
        gateway.get("someone", "/v1/files").send().await.unwrap(),
        200,
    )
    .await;
    assert_eq!(other["data"], serde_json::json!([]));
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn observability_reports_health_readiness_and_metrics() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let get = |path: &str| gateway.client.get(format!("{}{path}", gateway.obs)).send();

    assert_eq!(
        json(get("/health").await.unwrap(), 200).await,
        serde_json::json!({"status": "ok"})
    );
    assert_eq!(
        json(get("/ready").await.unwrap(), 200).await,
        serde_json::json!({"status": "ready"})
    );
    assert_error(
        get("/nope").await.unwrap(),
        404,
        "invalid_request_error",
        "Invalid URL (GET /nope)",
        None,
    )
    .await;

    json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    gateway.get("t1", "/v1/nope").send().await.unwrap();
    let metrics = get("/metrics").await.unwrap();
    assert!(
        metrics.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain; version=0.0.4")
    );
    let text = metrics.text().await.unwrap();
    for series in [
        "http_requests_total{method=\"GET\",route=\"/v1/files\",status=\"200\"} 1",
        "http_requests_total{method=\"GET\",route=\"unmatched\",status=\"404\"} 1",
        "http_request_duration_seconds_count{method=\"GET\",route=\"/v1/files\",status=\"200\"} 1",
        "http_requests_in_flight{method=\"GET\",route=\"/v1/files\"} 0",
    ] {
        assert!(text.contains(series), "missing {series} in\n{text}");
    }

    postgres.container.stop().await.unwrap();
    let not_ready = json(get("/ready").await.unwrap(), 503).await;
    assert_eq!(not_ready["status"], "not_ready");
    assert!(
        ["postgres is unavailable", "postgres did not answer in time"]
            .contains(&not_ready["reason"].as_str().unwrap()),
        "{not_ready}"
    );
    assert_eq!(
        json(get("/health").await.unwrap(), 200).await,
        serde_json::json!({"status": "ok"})
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_an_in_flight_download_finish() {
    const SIZE: usize = 16 * 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            max_file_bytes: 32 * 1024 * 1024,
            ..Options::default()
        },
    )
    .await;
    let content: Vec<u8> = (0..SIZE).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let file = gateway
        .upload("t1", "batch", "big.jsonl", content.clone())
        .await;
    let id = file["id"].as_str().unwrap();
    let response = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut stream = response.bytes_stream();
    let mut received = stream.next().await.unwrap().unwrap().to_vec();

    let running = gateway.running.take().unwrap();
    let stopping = tokio::spawn(running.shutdown());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopping.is_finished(),
        "shutdown did not wait for the download"
    );
    assert!(
        reqwest::Client::new()
            .get(format!("{}/health", gateway.api))
            .send()
            .await
            .is_err(),
        "the API listener accepted a connection after shutdown started"
    );
    let ready = gateway
        .client
        .get(format!("{}/ready", gateway.obs))
        .send()
        .await
        .unwrap();
    let ready = json(ready, 503).await;
    assert_eq!(ready["reason"], "shutting down");

    while let Some(chunk) = stream.next().await {
        received.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(received.len(), SIZE);
    assert!(received == content);
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// Run the binary with `args` and the configuration `text`.
fn run_binary(text: &str, args: &[&str]) -> std::process::Output {
    let dir = TempDir::new();
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, text).unwrap();
    Command::new(env!("CARGO_BIN_EXE_batch-gateway"))
        .args(args)
        .env("BATCH_GATEWAY_CONFIG", &path)
        .env_remove("BATCH_GATEWAY_POSTGRES_URL")
        .env_remove("BATCH_GATEWAY_POSTGRES_URL_FILE")
        .output()
        .unwrap()
}

#[test]
fn check_validates_the_configuration_and_exits() {
    let dir = TempDir::new();
    let valid = config_text(
        "postgres://u:p@127.0.0.1:1/x",
        dir.path(),
        &Options::default(),
    );
    let output = run_binary(&valid, &["--check"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());

    for (text, expected) in [
        (
            valid.replace("roles: [api]", "roles: [api, worker]"),
            "worker role is not available in this build",
        ),
        (
            valid.replace("roles: [api]", "roles: []"),
            "roles must name at least one of api, worker, gc",
        ),
        (
            format!("{valid}surprise: true\n"),
            "unknown field `surprise`",
        ),
        (
            valid.replace("max_file_bytes: 1048576", "max_file_bytes: 0"),
            "invalid files settings",
        ),
        (
            valid.replace("header: x-tenant", "header: \"x tenant\""),
            "invalid tenancy",
        ),
        (
            valid[..valid.find("sealing:").unwrap()].to_owned(),
            "sealing is enabled with scheme symmetric but no symmetric key is configured",
        ),
        (
            valid.replace("sealing.key", "missing.key"),
            "configure sealing",
        ),
    ] {
        let output = run_binary(&text, &["--check"]);
        assert_eq!(output.status.code(), Some(1), "{text}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(expected), "{expected} not in {stderr}");
    }

    let output = Command::new(env!("CARGO_BIN_EXE_batch-gateway"))
        .args(["--check", "--config", "/nonexistent/config.yaml"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("load /nonexistent/config.yaml")
    );
}
