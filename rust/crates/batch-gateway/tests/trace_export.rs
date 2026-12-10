//! Batch creation with spans exported: the stored trace context is the
//! `POST /v1/batches` server span's, a child of the client's
//! `traceparent`. The test installs a process-wide subscriber with an
//! OpenTelemetry layer, so it lives in its own test binary.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use opentelemetry::{Context, trace::TracerProvider as _};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, Span, SpanData, SpanProcessor},
};
use serde_json::json as object;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

use crate::common::{Gateway, Options, Postgres, batch_line, json};

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const CLIENT_SPAN: &str = "00f067aa0ba902b7";

/// Keeps every ended span.
#[derive(Clone, Debug, Default)]
struct Ended(Arc<Mutex<Vec<SpanData>>>);

impl SpanProcessor for Ended {
    fn on_start(&self, _span: &mut Span, _cx: &Context) {}

    fn on_end(&self, span: SpanData) {
        self.0.lock().unwrap().push(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn create_stores_the_server_span_context() {
    let ended = Ended::default();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOff)))
        .with_span_processor(ended.clone())
        .build();
    tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")))
        .init();

    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file = gateway
        .upload("t1", "batch", "input.jsonl", batch_line("1").into_bytes())
        .await;
    let mut created = Vec::new();
    for flags in ["01", "00"] {
        let batch = json(
            gateway
                .post("t1", "/v1/batches")
                .header(
                    "traceparent",
                    format!("00-{TRACE_ID}-{CLIENT_SPAN}-{flags}"),
                )
                .header("tracestate", "vendor=x")
                .json(&object!({
                    "input_file_id": file["id"],
                    "endpoint": "/v1/chat/completions",
                    "completion_window": "24h",
                }))
                .send()
                .await
                .unwrap(),
            200,
        )
        .await;
        created.push((flags, batch["id"].as_str().unwrap().to_owned()));
    }
    gateway.stop().await;

    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let servers: Vec<SpanData> = ended
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|span| span.name == "POST /v1/batches")
        .cloned()
        .collect();
    assert_eq!(servers.len(), 1, "only the sampled request is exported");
    let server = &servers[0];
    assert_eq!(server.parent_span_id.to_string(), CLIENT_SPAN);
    for (flags, id) in created {
        let (traceparent, tracestate): (String, Option<String>) = sqlx::query_as(
            "SELECT traceparent, tracestate FROM batch_gateway_batches WHERE id = $1",
        )
        .bind(&id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let parts: Vec<&str> = traceparent.split('-').collect();
        assert_eq!(parts[1], TRACE_ID, "{traceparent}");
        assert_ne!(parts[2], CLIENT_SPAN, "the server span is the parent");
        assert_eq!(parts[3], flags, "the sampling decision is kept");
        assert_eq!(tracestate.as_deref(), Some("vendor=x"));
        if flags == "01" {
            assert_eq!(parts[2], server.span_context.span_id().to_string());
        }
    }
    pool.close().await;
}
