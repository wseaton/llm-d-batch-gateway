//! The worker role in the binary's own `app`, with the api and gc roles,
//! against Postgres, Redis, vllm-vcr and the Go llm-d-async worker: a batch
//! from upload to downloaded output over HTTP, cancel mid-flight, and a
//! graceful shutdown that releases an in-progress batch to a second process.
//! The tables are migrated by a role with DDL grants, and both processes
//! serve as a role that can only read and write rows.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;
#[path = "../../batch-gateway-worker/tests/common/mod.rs"]
mod harness;

use std::{collections::BTreeSet, time::Duration};

use batch_gateway::{
    app::{self, Running},
    config::Config,
    migrate::{self, Mode, Outcome},
};
use batch_gateway_postgres::migrations::HISTORY_TABLE;
use reqwest::{Client, multipart};
use serde_json::Value;

use crate::{
    common::{TempDir, json, sealing_section},
    harness::{MODEL, Recorder, chat, line, one_line},
};

const TENANT: &str = "tenant-worker-role";
const TENANT_HEADER: &str = "x-tenant";
const WAIT: Duration = Duration::from_secs(90);

/// Shared configuration of both gateway processes.
struct Setup {
    postgres_url: String,
    redis_port: u16,
    dir: TempDir,
    sealing: String,
}

impl Setup {
    fn config_text(&self) -> String {
        let store = self.dir.path().join("store");
        format!(
            "roles: [api, worker, gc]
api:
  listen: 127.0.0.1:0
  shutdown_delay: 0
  shutdown_timeout: 20
observability:
  listen: 127.0.0.1:0
tenancy:
  header: {TENANT_HEADER}
postgres:
  url: {postgres_url}
  ssl_mode: disable
store:
  filesystem:
    root: {store}
batches:
  pass_through_headers: [X-Batch-Pass]
gc:
  interval: 1
worker:
  claim_interval_ms: 200
  lease_ttl_ms: 120000
  lease_renew_interval_ms: 1000
  poll_interval_ms: 200
  retry_backoff_ms: 200
  results:
    receive_wait_ms: 200
    spill_threshold_bytes: 64
  routing:
    models:
      {MODEL}:
        queue: {queue}
        inference_objective: worker-role
  transport:
    kind: redis
    url: redis://127.0.0.1:{redis_port}/0
    result_queue: results-worker-role
    result_lease_ms: 3000
    reclaim_interval_ms: 100
logging:
  format: text
{sealing}",
            postgres_url = self.postgres_url,
            store = store.display(),
            queue = harness::REQUEST_QUEUE,
            redis_port = self.redis_port,
            sealing = self.sealing,
        )
    }

    fn spill_dir(&self) -> std::path::PathBuf {
        self.dir.path().join("store").join("batch-results")
    }
}

/// One running gateway process.
struct Process {
    api: String,
    obs: String,
    running: Option<Running>,
    client: Client,
}

impl Process {
    async fn start(setup: &Setup) -> Self {
        let config = Config::parse(&setup.config_text(), common::env).unwrap();
        let validated = config.validate().unwrap();
        let running = app::start(&config, validated).await.unwrap();
        Self {
            api: format!("http://{}", running.api_address().unwrap()),
            obs: format!("http://{}", running.observability_address()),
            running: Some(running),
            client: Client::new(),
        }
    }

    async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            tokio::time::timeout(Duration::from_secs(20), running.shutdown())
                .await
                .expect("shutdown finished within the grace period")
                .unwrap();
        }
    }

    async fn get(&self, path: &str) -> Value {
        let response = self
            .client
            .get(format!("{}{path}", self.api))
            .header(TENANT_HEADER, TENANT)
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .send()
            .await
            .unwrap();
        json(response, 200).await
    }

    async fn post(&self, path: &str, body: &Value) -> Value {
        let response = self
            .client
            .post(format!("{}{path}", self.api))
            .header(TENANT_HEADER, TENANT)
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .json(body)
            .send()
            .await
            .unwrap();
        json(response, 200).await
    }

    async fn download(&self, file_id: &str) -> String {
        let response = self
            .client
            .get(format!("{}/v1/files/{file_id}/content", self.api))
            .header(TENANT_HEADER, TENANT)
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        response.text().await.unwrap()
    }

    /// Upload `bodies` as `(custom_id, body)` lines and create a batch.
    async fn create_batch(&self, bodies: &[(String, String)]) -> String {
        let text: String = bodies
            .iter()
            .map(|(custom_id, body)| format!("{}\n", line(custom_id, body)))
            .collect();
        let form = multipart::Form::new().text("purpose", "batch").part(
            "file",
            multipart::Part::bytes(text.into_bytes()).file_name("input.jsonl"),
        );
        let response = self
            .client
            .post(format!("{}/v1/files", self.api))
            .header(TENANT_HEADER, TENANT)
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .multipart(form)
            .send()
            .await
            .unwrap();
        let file = json(response, 200).await;
        let batch = self
            .client
            .post(format!("{}/v1/batches", self.api))
            .header(TENANT_HEADER, TENANT)
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .header("x-batch-pass", "through-the-binary")
            .header("traceparent", CLIENT_TRACEPARENT)
            .json(&serde_json::json!({
                "input_file_id": file["id"],
                "endpoint": "/v1/chat/completions",
                "completion_window": "24h",
            }))
            .send()
            .await
            .unwrap();
        let batch = json(batch, 200).await;
        assert_eq!(batch["status"], "validating");
        batch["id"].as_str().unwrap().to_owned()
    }

    async fn until(&self, batch_id: &str, statuses: &[&str]) -> Value {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let batch = self.get(&format!("/v1/batches/{batch_id}")).await;
            if statuses.iter().any(|status| batch["status"] == *status) {
                return batch;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "batch {batch_id} stuck: {batch}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn terminal(&self, batch_id: &str) -> Value {
        self.until(batch_id, &["completed", "failed", "expired", "cancelled"])
            .await
    }

    async fn observability(&self, path: &str) -> (u16, String) {
        let response = self
            .client
            .get(format!("{}{path}", self.obs))
            .send()
            .await
            .unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    /// The value of the unlabelled or exactly labelled series `series`.
    async fn metric(&self, series: &str) -> f64 {
        let (status, text) = self.observability("/metrics").await;
        assert_eq!(status, 200);
        text.lines()
            .find_map(|line| line.strip_prefix(&format!("{series} ")))
            .unwrap_or_else(|| panic!("{series} missing in\n{text}"))
            .parse()
            .unwrap()
    }
}

/// `count` chat requests forcing `max_tokens` tokens each.
fn requests(prefix: &str, count: usize, max_tokens: u32) -> Vec<(String, String)> {
    (0..count)
        .map(|index| {
            (
                format!("{prefix}-{index}"),
                chat(&format!("{prefix} line {index}"), max_tokens),
            )
        })
        .collect()
}

/// The `traceparent` every batch is created under.
const CLIENT_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// The JSON lines of a file.
fn lines(text: &str) -> Vec<Value> {
    assert!(text.ends_with('\n'), "{text}");
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Every custom ID of `lines`.
fn custom_ids(lines: &[Value]) -> Vec<String> {
    lines
        .iter()
        .map(|line| line["custom_id"].as_str().unwrap().to_owned())
        .collect()
}

async fn happy_path(process: &Process, recorder: &Recorder, setup: &Setup) {
    let bodies = requests("happy", 4, 8);
    let batch_id = process.create_batch(&bodies).await;
    let batch = process.terminal(&batch_id).await;
    assert_eq!(batch["status"], "completed", "{batch}");
    assert_eq!(
        batch["request_counts"],
        serde_json::json!({"total": 4, "completed": 4, "failed": 0})
    );
    assert!(batch["error_file_id"].is_null());
    let output_id = batch["output_file_id"].as_str().unwrap();
    let file = process.get(&format!("/v1/files/{output_id}")).await;
    assert_eq!(file["purpose"], "batch_output");
    assert_eq!(file["filename"], format!("batch_output_{batch_id}.jsonl"));
    let output = lines(&process.download(output_id).await);
    assert_eq!(
        custom_ids(&output),
        bodies.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
        "output lines keep the input order"
    );
    for ((_, body), line) in bodies.iter().zip(&output) {
        let exchanges = recorder.for_body(body.as_bytes());
        assert_eq!(exchanges.len(), 1, "dispatched once, byte for byte");
        let exchange = &exchanges[0];
        assert_eq!(
            exchange.header("x-llm-d-inference-objective").as_deref(),
            Some("worker-role")
        );
        assert_eq!(
            exchange.header("traceparent").as_deref(),
            Some(CLIENT_TRACEPARENT),
            "without span export the client's trace context reaches the server"
        );
        assert_eq!(
            exchange.header("x-batch-pass").as_deref(),
            Some("through-the-binary"),
            "pass-through headers are sealed, opened and forwarded"
        );
        assert_eq!(
            exchange.header("x-llm-d-inference-fairness-id").as_deref(),
            Some(TENANT)
        );
        assert_eq!(line["response"]["status_code"], 200);
        assert!(line["error"].is_null());
        assert_eq!(
            line["response"]["body"].to_string(),
            serde_json::from_str::<Value>(&one_line(exchange.response_body.as_ref().unwrap()))
                .unwrap()
                .to_string()
        );
    }
    assert_eq!(
        TempDir::files_in(&setup.spill_dir()),
        Vec::<String>::new(),
        "spilled bodies are deleted once the batch is final"
    );
    assert!(
        process
            .metric("batch_gateway_worker_bodies_spilled_total")
            .await
            >= 4.0
    );
    assert!(
        process
            .metric("batch_job_e2e_latency_seconds_count{status=\"completed\"}")
            .await
            >= 1.0
    );
    assert!(
        process
            .metric("batch_gateway_worker_results_recorded_total")
            .await
            >= 4.0
    );
}

async fn cancel_mid_flight(process: &Process, recorder: &Recorder) {
    let bodies = requests("cancel", 3, 3_000);
    let batch_id = process.create_batch(&bodies).await;
    tokio::time::timeout(WAIT, async {
        while recorder.for_body(bodies[0].1.as_bytes()).is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the first request reached the inference server");
    let cancelling = process
        .post(&format!("/v1/batches/{batch_id}/cancel"), &Value::Null)
        .await;
    assert_eq!(cancelling["status"], "cancelling", "{cancelling}");
    let batch = process.terminal(&batch_id).await;
    assert_eq!(batch["status"], "cancelled", "{batch}");
    assert_eq!(
        batch["request_counts"],
        serde_json::json!({"total": 3, "completed": 0, "failed": 3})
    );
    assert!(batch["output_file_id"].is_null());
    let errors = lines(
        &process
            .download(batch["error_file_id"].as_str().unwrap())
            .await,
    );
    assert_eq!(
        errors
            .iter()
            .map(|line| (
                line["custom_id"].as_str().unwrap(),
                line["error"]["code"].as_str().unwrap()
            ))
            .collect::<Vec<_>>(),
        [
            ("cancel-0", "batch_cancelled"),
            ("cancel-1", "batch_cancelled"),
            ("cancel-2", "batch_cancelled")
        ]
    );
    assert!(
        process
            .metric("batch_cancellation_total{phase=\"in_progress\"}")
            .await
            >= 1.0
    );
}

/// `(worker_id, status)` of a batch row.
async fn ownership(postgres_url: &str, batch_id: &str) -> (Option<String>, String) {
    let pool = sqlx::PgPool::connect(postgres_url).await.unwrap();
    let row = sqlx::query_as("SELECT worker_id, status FROM batch_gateway_batches WHERE id = $1")
        .bind(batch_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    row
}

fn worker_sweeps_ran(text: &str) -> bool {
    ["stranded_ledgers", "orphaned_outputs"]
        .iter()
        .all(|sweep| {
            text.contains(&format!(
                "batch_gateway_gc_runs_total{{result=\"ok\",sweep=\"{sweep}\"}}"
            ))
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_worker_role_runs_batches_end_to_end() {
    let (vcr, postgres, redis) = tokio::join!(
        harness::start_vcr(),
        harness::start_postgres(),
        harness::start_redis()
    );
    let ((_vcr, vcr_port), (_postgres, pg_port), (_redis, redis_port)) = (vcr, postgres, redis);
    let recorder = Recorder::default();
    let (recorder_port, proxy) = harness::start_recorder(vcr_port, recorder.clone()).await;
    let _go_worker = harness::start_go_worker(
        "redis-sortedset",
        serde_json::json!({
            "url": format!("redis://{}:{redis_port}/0", harness::HOST),
            "result_queue_name": "results-unrouted",
            "poll_interval_ms": 100,
            "batch_size": 10,
        }),
        recorder_port,
    )
    .await;
    let admin_url = harness::postgres_url(pg_port);
    for _ in 0..100 {
        if sqlx::PgPool::connect(&admin_url).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let admin = sqlx::PgPool::connect(&admin_url).await.unwrap();
    sqlx::raw_sql(
        "CREATE ROLE bg_migrate LOGIN PASSWORD 'migrate';
         CREATE ROLE bg_app LOGIN PASSWORD 'app';
         GRANT USAGE, CREATE ON SCHEMA public TO bg_migrate;
         GRANT USAGE ON SCHEMA public TO bg_app;
         ALTER DEFAULT PRIVILEGES FOR ROLE bg_migrate IN SCHEMA public
           GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO bg_app;",
    )
    .execute(&admin)
    .await
    .unwrap();
    let role_url = |user: &str, password: &str| {
        admin_url.replacen(
            &format!("postgres:{}@", harness::POSTGRES_PASSWORD),
            &format!("{user}:{password}@"),
            1,
        )
    };
    let postgres_url = role_url("bg_app", "app");
    let dir = TempDir::new();
    let sealing = sealing_section(dir.path());
    let setup = Setup {
        postgres_url: postgres_url.clone(),
        redis_port,
        dir,
        sealing,
    };
    let migrate_config = Config::parse(
        &setup
            .config_text()
            .replace(&postgres_url, &role_url("bg_migrate", "migrate")),
        common::env,
    )
    .unwrap();
    let mut report = Vec::new();
    assert_eq!(
        migrate::run(&migrate_config, Mode::Apply, &mut report)
            .await
            .unwrap(),
        Outcome::Current
    );
    let report = String::from_utf8(report).unwrap();
    assert!(report.contains("applied 0001 baseline"), "{report}");
    let app = sqlx::PgPool::connect(&postgres_url).await.unwrap();
    assert!(
        sqlx::raw_sql("CREATE TABLE bg_app_ddl (x INT)")
            .execute(&app)
            .await
            .is_err(),
        "the serving role cannot run DDL"
    );
    app.close().await;

    let mut first = Process::start(&setup).await;
    let (status, ready) = first.observability("/ready").await;
    assert_eq!((status, ready.as_str()), (200, "{\"status\":\"ready\"}"));

    happy_path(&first, &recorder, &setup).await;
    cancel_mid_flight(&first, &recorder).await;
    common::eventually("the worker gc sweeps", || async {
        worker_sweeps_ran(&first.observability("/metrics").await.1)
    })
    .await;

    let bodies = requests("handover", 3, 150);
    let batch_id = first.create_batch(&bodies).await;
    first.until(&batch_id, &["in_progress"]).await;
    tokio::time::timeout(WAIT, async {
        while bodies
            .iter()
            .any(|(_, body)| recorder.for_body(body.as_bytes()).is_empty())
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every handover request reached the inference server");
    first.stop().await;
    assert_eq!(
        ownership(&postgres_url, &batch_id).await,
        (None, "in_progress".to_owned()),
        "shutdown released the batch it owned"
    );

    let mut second = Process::start(&setup).await;
    let batch = second.terminal(&batch_id).await;
    assert_eq!(batch["status"], "completed", "{batch}");
    assert_eq!(
        batch["request_counts"],
        serde_json::json!({"total": 3, "completed": 3, "failed": 0})
    );
    let output = lines(
        &second
            .download(batch["output_file_id"].as_str().unwrap())
            .await,
    );
    assert_eq!(
        custom_ids(&output),
        ["handover-0", "handover-1", "handover-2"],
        "the second process finished every line once"
    );
    let dispatched: BTreeSet<usize> = bodies
        .iter()
        .map(|(_, body)| recorder.for_body(body.as_bytes()).len())
        .collect();
    assert_eq!(
        dispatched,
        BTreeSet::from([1]),
        "lines in flight at the handover are not dispatched again"
    );
    assert!(
        second
            .metric("batch_gateway_worker_batches_claimed_total")
            .await
            >= 1.0
    );

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {HISTORY_TABLE} WHERE number > 1"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let (status, ready) = second.observability("/ready").await;
    assert_eq!(status, 503, "{ready}");
    assert!(ready.contains("run `batch-gateway migrate`"), "{ready}");
    admin.close().await;
    second.stop().await;
    proxy.abort();
}
