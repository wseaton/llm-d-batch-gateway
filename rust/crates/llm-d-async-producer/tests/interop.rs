//! Requests submitted by this crate run through the Go llm-d-async worker v1.1.0 against a
//! vllm-vcr inference server, on both transports.
//!
//! ```text
//!  producer ──submit──▶ redis / postgres ◀──poll── worker ──POST──▶ recorder ──▶ vllm-vcr
//!     ▲                       │                       │                │
//!     └────receive/ack────────┘◀──────result──────────┘                └─ keeps both bodies
//! ```
//!
//! The recorder is a pass-through HTTP proxy on the host, so the test can compare the result
//! body against the exact bytes the inference server sent.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use llm_d_async_producer::clock::{OpensslTokens, SystemClock, TokenSource};
use llm_d_async_producer::producer::{Delivery, Producer};
use llm_d_async_producer::redis_sortedset::{RedisConfig, RedisProducer};
use llm_d_async_producer::sql::{OpenError, SqlConfig, SqlProducer};
use llm_d_async_producer::wire::{
    ErrorCode, QueueName, Request, RequestId, ResultMessage, UnixSeconds,
};
use testcontainers::core::{ContainerPort, Host, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use common::{assert_enqueued, request, request_due};

const WORKER_IMAGE: (&str, &str) = ("ghcr.io/llm-d/llm-d-async", "v1.1.0");
const VCR_IMAGE: (&str, &str) = ("ghcr.io/neuralmagic/vllm-vcr", "0.2.5");
const MODEL: &str = "Qwen/Qwen2.5-0.5B-Instruct";
const HOST: &str = "host.docker.internal";
const REQUEST_QUEUE: &str = "requests";
const RESULT_QUEUE: &str = "results";
const KUBECONFIG: &str = "apiVersion: v1
kind: Config
clusters:
- name: none
  cluster:
    server: http://127.0.0.1:1
contexts:
- name: none
  context:
    cluster: none
current-context: none
";

#[derive(Debug, Clone)]
struct Exchange {
    request_head: String,
    request_body: Vec<u8>,
    response_body: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Exchange>>>);

impl Recorder {
    fn exchanges(&self) -> Vec<Exchange> {
        self.0.lock().unwrap().clone()
    }

    fn for_body(&self, body: &[u8]) -> Vec<Exchange> {
        self.exchanges()
            .into_iter()
            .filter(|exchange| exchange.request_body == body)
            .collect()
    }
}

/// Starts the recording proxy on host loopback and returns its port.
async fn start_recorder(upstream_port: u16, recorder: Recorder) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(relay(client, upstream_port, recorder.clone()));
        }
    });
    port
}

async fn relay(mut client: TcpStream, upstream_port: u16, recorder: Recorder) {
    let Ok(request) = read_http(&mut client).await else {
        return;
    };
    let index = {
        let mut exchanges = recorder.0.lock().unwrap();
        exchanges.push(Exchange {
            request_head: request.head.clone(),
            request_body: request.body.clone(),
            response_body: None,
        });
        exchanges.len() - 1
    };
    let mut upstream = TcpStream::connect(("127.0.0.1", upstream_port))
        .await
        .unwrap();
    let head: Vec<&str> = request
        .head
        .trim_end()
        .split("\r\n")
        .filter(|line| !line.to_ascii_lowercase().starts_with("connection:"))
        .collect();
    let forwarded = format!("{}\r\nConnection: close\r\n\r\n", head.join("\r\n"));
    upstream.write_all(forwarded.as_bytes()).await.unwrap();
    upstream.write_all(&request.body).await.unwrap();
    let Ok(response) = read_http(&mut upstream).await else {
        return;
    };
    recorder.0.lock().unwrap()[index].response_body = Some(response.body.clone());
    let _ = client.write_all(response.head.as_bytes()).await;
    let _ = client.write_all(&response.wire_body).await;
    let _ = client.shutdown().await;
}

struct HttpMessage {
    head: String,
    wire_body: Vec<u8>,
    body: Vec<u8>,
}

async fn read_http(stream: &mut TcpStream) -> std::io::Result<HttpMessage> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16 * 1024];
    let head_end = loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8(buf[..head_end].to_vec()).unwrap();
    let mut wire_body = buf.split_off(head_end);
    let header = |name: &str| {
        head.split("\r\n").find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    if let Some(length) = header("content-length") {
        let length: usize = length.parse().unwrap();
        while wire_body.len() < length {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            wire_body.extend_from_slice(&chunk[..n]);
        }
        wire_body.truncate(length);
        let body = wire_body.clone();
        return Ok(HttpMessage {
            head,
            wire_body,
            body,
        });
    }
    stream.read_to_end(&mut wire_body).await?;
    let body = if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        dechunk(&wire_body)
    } else {
        wire_body.clone()
    };
    Ok(HttpMessage {
        head,
        wire_body,
        body,
    })
}

fn dechunk(mut wire: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let line_end = wire.windows(2).position(|w| w == b"\r\n").unwrap();
        let size_field = std::str::from_utf8(&wire[..line_end]).unwrap();
        let size = usize::from_str_radix(size_field.split(';').next().unwrap().trim(), 16).unwrap();
        wire = &wire[line_end + 2..];
        if size == 0 {
            return body;
        }
        body.extend_from_slice(&wire[..size]);
        wire = &wire[size + 2..];
    }
}

async fn start_vcr() -> (ContainerAsync<GenericImage>, u16) {
    let container = GenericImage::new(VCR_IMAGE.0, VCR_IMAGE.1)
        .with_exposed_port(ContainerPort::Tcp(8000))
        .with_wait_for(WaitFor::message_on_either_std(
            "OpenAI server is ready to accept requests",
        ))
        .with_env_var("MODEL", MODEL)
        .with_env_var(
            "VLLM_EXTRA_ARGS",
            "--reasoning-parser none --tool-call-parser none",
        )
        .with_env_var("MOCK_ITL_MS", "20")
        .with_startup_timeout(Duration::from_secs(180))
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(8000).await.unwrap();
    (container, port)
}

async fn start_worker(transport: &str, config: serde_json::Value) -> ContainerAsync<GenericImage> {
    GenericImage::new(WORKER_IMAGE.0, WORKER_IMAGE.1)
        .with_wait_for(WaitFor::message_on_either_std("Spawning workers"))
        .with_host(HOST, Host::HostGateway)
        .with_copy_to("/tmp/kubeconfig", KUBECONFIG.as_bytes().to_vec())
        .with_env_var("KUBECONFIG", "/tmp/kubeconfig")
        .with_cmd(worker_args(transport, &config))
        .with_startup_timeout(Duration::from_secs(120))
        .start()
        .await
        .unwrap()
}

fn worker_args(transport: &str, config: &serde_json::Value) -> Vec<String> {
    vec![
        "--transport".into(),
        transport.into(),
        "--metrics-endpoint-auth=false".into(),
        "--concurrency".into(),
        "4".into(),
        "--transport-config".into(),
        config.to_string(),
    ]
}

fn queue_config(recorder_port: u16) -> serde_json::Value {
    serde_json::json!({
        "queue_name": REQUEST_QUEUE,
        "igw_base_url": format!("http://{HOST}:{recorder_port}"),
        "request_path_url": "/v1/chat/completions",
    })
}

fn chat(content: &str, max_tokens: u32) -> String {
    format!(
        r#"{{ "model": "{MODEL}",
  "messages": [{{"role":"user", "content":"{content} \u00e9 é"}}],
  "max_tokens": {max_tokens}, "min_tokens":{max_tokens}, "ignore_eos": true }}"#
    )
}

fn minted(mut request: Request) -> Request {
    request.token = OpensslTokens.token().unwrap();
    request
}

async fn submit(producer: &dyn Producer, requests: &[Request]) {
    assert_enqueued(&producer.submit_many(requests).await.unwrap());
}

async fn receive_until(producer: &dyn Producer, ids: &[&RequestId]) -> BTreeMap<String, Delivery> {
    let mut got = BTreeMap::new();
    while ids.iter().any(|id| !got.contains_key(id.as_str())) {
        let received = producer
            .receive(NonZeroUsize::new(8).unwrap(), Duration::from_secs(60))
            .await;
        assert!(received.error.is_none(), "{:?}", received.error);
        assert!(
            !received.deliveries.is_empty(),
            "the worker returned a result"
        );
        for delivery in received.deliveries {
            let result = delivery.result.as_ref().unwrap();
            assert!(ids.contains(&&result.id), "unexpected result {result:?}");
            got.insert(result.id.to_string(), delivery);
        }
    }
    got
}

fn assert_upstream_body(recorder: &Recorder, sent: &Request, result: &ResultMessage) {
    assert_eq!(result.request_token.as_ref(), Some(&sent.token));
    assert_eq!(result.status_code, Some(200), "{result:?}");
    assert_eq!(result.error_code, None);
    assert_eq!(result.content_type.as_deref(), Some("application/json"));
    let sent_body = sent.payload.as_ref().unwrap().get().as_bytes();
    let exchanges = recorder.for_body(sent_body);
    assert_eq!(
        exchanges.len(),
        1,
        "the worker forwarded the payload unchanged, once"
    );
    let upstream = exchanges[0].response_body.as_ref().unwrap();
    assert_eq!(result.body().unwrap().as_ref(), upstream.as_slice());
    let completion: serde_json::Value = serde_json::from_slice(upstream).unwrap();
    assert_eq!(completion["object"], "chat.completion");
}

/// Success through every producer, then one cancelled and one deadline-exceeded request, all
/// against the same running worker.
async fn exercise(producers: &[&dyn Producer], recorder: &Recorder) {
    let receiver = producers[0];

    let mut single = minted(request("single", Some(&chat("single", 8))));
    single
        .headers
        .insert("x-producer-test".into(), "interop".into());
    single.metadata.insert("tenant".into(), "interop".into());
    submit(receiver, std::slice::from_ref(&single)).await;
    let mut submitted = vec![single.clone()];
    for (n, producer) in producers.iter().enumerate() {
        let lines: Vec<Request> = (0..3)
            .map(|i| {
                minted(request(
                    &format!("many-{n}-{i}"),
                    Some(&chat(&format!("many {n} {i}"), 4)),
                ))
            })
            .collect();
        submit(*producer, &lines).await;
        submitted.extend(lines);
    }
    let ids: Vec<&RequestId> = submitted.iter().map(|sent| &sent.id).collect();
    let got = receive_until(receiver, &ids).await;
    for sent in &submitted {
        let delivery = &got[sent.id.as_str()];
        assert_upstream_body(recorder, sent, delivery.result.as_ref().unwrap());
        receiver.ack(&delivery.lease).await.unwrap();
    }
    let forwarded = recorder.for_body(single.payload.as_ref().unwrap().get().as_bytes());
    assert!(
        forwarded[0]
            .request_head
            .contains("\r\nX-Producer-Test: interop\r\n"),
        "{}",
        forwarded[0].request_head
    );

    let slow = minted(request("cancel-me", Some(&chat("cancel me", 4_000))));
    submit(receiver, std::slice::from_ref(&slow)).await;
    let slow_body = slow.payload.as_ref().unwrap().get().as_bytes().to_vec();
    tokio::time::timeout(Duration::from_secs(30), async {
        while recorder.for_body(&slow_body).is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the worker dispatched the slow request");
    receiver
        .cancel(std::slice::from_ref(&slow.id))
        .await
        .unwrap();
    let cancelled = receive_until(receiver, &[&slow.id])
        .await
        .remove("cancel-me")
        .unwrap();
    let result = cancelled.result.as_ref().unwrap();
    assert_eq!(result.error_code, Some(ErrorCode::Cancelled), "{result:?}");
    assert_eq!(result.error_message.as_deref(), Some("cancelled"));
    assert_eq!(result.request_token.as_ref(), Some(&slow.token));
    assert_eq!(result.status_code, None);
    receiver.ack(&cancelled.lease).await.unwrap();
    assert_eq!(
        recorder.for_body(&slow_body)[0].response_body,
        None,
        "inference was cut off"
    );

    let whole_seconds_now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let late = minted(request_due(
        "too-slow",
        UnixSeconds(i64::try_from(whole_seconds_now).unwrap() + 6),
        Some(&chat("too slow", 4_000)),
    ));
    submit(receiver, std::slice::from_ref(&late)).await;
    let expired = receive_until(receiver, &[&late.id])
        .await
        .remove("too-slow")
        .unwrap();
    let result = expired.result.as_ref().unwrap();
    assert_eq!(
        result.error_code,
        Some(ErrorCode::DeadlineExceeded),
        "{result:?}"
    );
    assert_eq!(result.request_token.as_ref(), Some(&late.token));
    receiver.ack(&expired.lease).await.unwrap();
    let late_body = late.payload.as_ref().unwrap().get().as_bytes();
    assert_eq!(
        recorder.for_body(late_body).len(),
        1,
        "the deadline hit while inference ran"
    );

    assert_eq!(receiver.depth().await.unwrap().pending_results, 0);
    for producer in producers {
        producer.close().await.unwrap();
    }
}

#[tokio::test]
async fn redis_sortedset_round_trip_through_the_go_worker() {
    let (_vcr, vcr_port) = start_vcr().await;
    let recorder = Recorder::default();
    let recorder_port = start_recorder(vcr_port, recorder.clone()).await;
    let (_redis, redis_port) = common::start_redis(&[]).await;
    let _worker = start_worker(
        "redis-sortedset",
        serde_json::json!({
            "url": format!("redis://{HOST}:{redis_port}/0"),
            "result_queue_name": RESULT_QUEUE,
            "poll_interval_ms": 100,
            "batch_size": 10,
            "queues": [queue_config(recorder_port)],
        }),
    )
    .await;

    let open = |payload_keys: bool| {
        let mut config = RedisConfig::new(
            format!("redis://127.0.0.1:{redis_port}/0"),
            QueueName::new(RESULT_QUEUE).unwrap(),
        );
        config.request_queue = QueueName::new(REQUEST_QUEUE).unwrap();
        config.reclaim_interval = Duration::from_millis(50);
        config.payload_keys = payload_keys;
        RedisProducer::open(config, Arc::new(SystemClock), Arc::new(OpensslTokens))
    };
    let inline = open(false).await.unwrap();
    let apart = open(true).await.unwrap();
    exercise(&[&inline, &apart], &recorder).await;
}

#[tokio::test]
async fn sql_round_trip_through_the_go_worker() {
    let (_vcr, vcr_port) = start_vcr().await;
    let recorder = Recorder::default();
    let recorder_port = start_recorder(vcr_port, recorder.clone()).await;
    let (_postgres, pg_port, _pool) = common::start_postgres().await;
    let _worker = start_worker(
        "sql",
        serde_json::json!({
            "url": format!(
                "postgres://postgres:{}@{HOST}:{pg_port}/postgres?sslmode=disable",
                common::POSTGRES_PASSWORD
            ),
            "result_queue_name": RESULT_QUEUE,
            "poll_interval_ms": 100,
            "queues": [queue_config(recorder_port)],
        }),
    )
    .await;

    let mut config = SqlConfig::new(
        common::postgres_url(pg_port),
        QueueName::new(RESULT_QUEUE).unwrap(),
    );
    config.request_queue = QueueName::new(REQUEST_QUEUE).unwrap();
    config.poll_interval = Duration::from_millis(50);
    let mut attempts = 0;
    let producer = loop {
        match SqlProducer::open(
            config.clone(),
            Arc::new(SystemClock),
            Arc::new(OpensslTokens),
        )
        .await
        {
            Err(OpenError::SchemaMissing | OpenError::SchemaBehind { .. }) if attempts < 100 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => break other.unwrap(),
        }
    };
    let second = SqlProducer::open(config, Arc::new(SystemClock), Arc::new(OpensslTokens))
        .await
        .unwrap();
    exercise(&[&producer, &second], &recorder).await;
}
