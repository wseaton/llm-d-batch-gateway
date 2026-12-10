//! Envoy Dynamic Module HTTP filter implementing the nine batch-gateway
//! Files and Batches operations over [`batch_gateway_core::api::service::Api`].

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Instant,
};

use batch_gateway_core::{
    api::{
        owner::{OwnerSource, Tenancy},
        response::{ApiBody, ApiResponse, SECURITY_HEADERS},
        routes::{match_route, route_label, Operation, RouteMatch},
        upload::FormError,
    },
    owner::StateOwner,
    trace_context::TraceContext,
};
use bytes::{Bytes, BytesMut};
use envoy_proxy_dynamic_modules_rust_sdk::{
    abi::{
        envoy_dynamic_module_type_on_http_filter_request_body_status as BodyStatus,
        envoy_dynamic_module_type_on_http_filter_request_headers_status as HeadersStatus,
    },
    EnvoyHttpFilter, EnvoyHttpFilterScheduler, HttpFilter, HttpFilterConfig,
};
use futures::StreamExt as _;

use crate::{
    config::{FilterConfig, Limits},
    metrics::EnvoyMetrics,
    services::Services,
    upload::{parse_boundary, StreamingForm},
};
use tokio::sync::mpsc;

/// Event ID committed to [`EnvoyHttpFilterScheduler`] whenever new outbound
/// response events are ready for Envoy's worker thread.
const EVENT_OUTBOUND: u64 = 1;

/// Shared immutable state across all HTTP streams handled by one Envoy filter
/// configuration.
pub(crate) struct BatchGatewayFilterConfig {
    services: Arc<Services>,
    tenancy: Arc<Tenancy>,
    limits: Limits,
    metrics: EnvoyMetrics,
}

impl BatchGatewayFilterConfig {
    pub(crate) fn new(config: FilterConfig, metrics: EnvoyMetrics) -> Result<Self, std::io::Error> {
        let services = Arc::new(Services::new(config.settings, config.sealer)?);
        Ok(Self {
            services,
            tenancy: Arc::new(config.tenancy),
            limits: config.limits,
            metrics,
        })
    }
}

impl<EHF: EnvoyHttpFilter> HttpFilterConfig<EHF> for BatchGatewayFilterConfig {
    fn new_http_filter(&mut self, _envoy: &mut EHF) -> Box<dyn HttpFilter<EHF>> {
        Box::new(BatchGatewayFilter {
            services: Arc::clone(&self.services),
            tenancy: Arc::clone(&self.tenancy),
            limits: self.limits,
            metrics: self.metrics,
            active_metric: None,
            request_id: None,
            pending: None,
            streaming_upload: None,
            outbound: Arc::new(Mutex::new(VecDeque::new())),
        })
    }
}

/// Active per-request metrics state tracked from headers to response finish.
struct ActiveMetric {
    method: String,
    route: &'static str,
    started: Instant,
    status: Option<u32>,
}

/// Active streaming `POST /v1/files` upload feeding chunks from Envoy's
/// `on_request_body` directly into the background `multer` task.
struct ActiveUpload {
    tx: mpsc::UnboundedSender<Result<Bytes, FormError>>,
    received_bytes: usize,
    limit: usize,
}

/// Request state held while collecting a small JSON body (`CreateBatch`)
/// before dispatching onto the Tokio runtime.
struct PendingRequest {
    operation: Operation,
    owner: StateOwner,
    raw_id: Option<String>,
    query: Option<String>,
    headers: Vec<(String, Vec<u8>)>,
    body: BytesMut,
    body_limit: usize,
}

/// Outbound events produced by the background Tokio task and drained on
/// Envoy's worker thread inside [`HttpFilter::on_scheduled`].
enum OutEvent {
    /// Complete buffered JSON response.
    Full {
        status: u32,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// Opening headers of a streamed file download.
    StreamHeaders {
        status: u32,
        headers: Vec<(String, String)>,
    },
    /// Next body chunk of a streamed file download.
    StreamChunk(Bytes),
    /// End of a streamed file download.
    StreamEnd,
}

/// Per-stream Envoy HTTP filter instance (thread-local to one Envoy worker).
struct BatchGatewayFilter {
    services: Arc<Services>,
    tenancy: Arc<Tenancy>,
    limits: Limits,
    metrics: EnvoyMetrics,
    active_metric: Option<ActiveMetric>,
    request_id: Option<String>,
    pending: Option<PendingRequest>,
    streaming_upload: Option<ActiveUpload>,
    outbound: Arc<Mutex<VecDeque<OutEvent>>>,
}

impl BatchGatewayFilter {
    /// Record request completion once and decrement the in-flight gauge.
    fn finish_metric<EHF: EnvoyHttpFilter>(&mut self, envoy_filter: &EHF, status: Option<u32>) {
        if let Some(mut active) = self.active_metric.take() {
            if let Some(status) = status {
                active.status = Some(status);
            }
            let elapsed_ms = u64::try_from(active.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            self.metrics.request_finished(
                envoy_filter,
                &active.method,
                active.route,
                active.status,
                elapsed_ms,
            );
        }
    }

    /// Synchronously send a buffered [`ApiResponse`] and record its metrics.
    fn respond_now<EHF: EnvoyHttpFilter>(&mut self, envoy_filter: &mut EHF, response: ApiResponse) {
        let status = u32::from(response.status);
        let headers = build_headers(response.headers, self.request_id.as_deref());
        let header_refs: Vec<(&str, &[u8])> = headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_bytes()))
            .collect();
        let body = match response.body {
            ApiBody::Json(bytes) => bytes,
            ApiBody::File(_) => Vec::new(),
        };
        self.finish_metric(envoy_filter, Some(status));
        envoy_filter.send_response(status, header_refs, Some(&body));
    }
    /// Dispatch a non-upload operation onto the shared Tokio runtime and
    /// schedule Envoy's worker thread when response data is ready.
    fn dispatch<EHF: EnvoyHttpFilter>(
        &mut self,
        envoy_filter: &mut EHF,
        req: PendingRequest,
    ) {
        let services = Arc::clone(&self.services);
        let outbound = Arc::clone(&self.outbound);
        let limits = self.limits;
        let request_id = self.request_id.clone();
        let scheduler = envoy_filter.new_scheduler();

        self.services.spawn(async move {
            let response = execute_operation(&services, req, limits).await;
            deliver_response(response, request_id.as_deref(), &outbound, scheduler).await;
        });
    }

    /// Start a streaming `POST /v1/files` upload immediately on the background
    /// Tokio runtime, returning the channel handle for `on_request_body`.
    fn start_streaming_upload<EHF: EnvoyHttpFilter>(
        &mut self,
        envoy_filter: &mut EHF,
        owner: StateOwner,
        boundary: String,
        size_hint: Option<u64>,
        end_of_stream: bool,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let services = Arc::clone(&self.services);
        let outbound = Arc::clone(&self.outbound);
        let request_id = self.request_id.clone();
        let scheduler = envoy_filter.new_scheduler();

        self.services.spawn(async move {
            let response = match services.api().await {
                Ok(api) => {
                    let form = StreamingForm::new(boundary, rx);
                    api.create_file(&owner, size_hint, form).await
                }
                Err(error) => {
                    tracing::error!(error = %error, "batch gateway services unavailable");
                    service_unavailable()
                }
            };
            deliver_response(response, request_id.as_deref(), &outbound, scheduler).await;
        });

        if !end_of_stream {
            self.streaming_upload = Some(ActiveUpload {
                tx,
                received_bytes: 0,
                limit: self.limits.upload_body_limit,
            });
        }
    }
}

impl<EHF: EnvoyHttpFilter> HttpFilter<EHF> for BatchGatewayFilter {
    fn on_request_headers(
        &mut self,
        envoy_filter: &mut EHF,
        end_of_stream: bool,
    ) -> HeadersStatus {
        let Some(method_buf) = envoy_filter.get_request_header_value(":method") else {
            return HeadersStatus::Continue;
        };
        let Some(path_buf) = envoy_filter.get_request_header_value(":path") else {
            return HeadersStatus::Continue;
        };
        let Ok(method) = std::str::from_utf8(method_buf.as_slice()) else {
            return HeadersStatus::Continue;
        };
        let Ok(full_path) = std::str::from_utf8(path_buf.as_slice()) else {
            return HeadersStatus::Continue;
        };
        let (path, query) = match full_path.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (full_path, None),
        };

        // Only intercept `/v1/files*` and `/v1/batches*`; let all other
        // traffic (e.g. `/v1/chat/completions`) pass through Envoy untouched.
        if !is_batch_gateway_path(path) {
            return HeadersStatus::Continue;
        }

        let route = route_label(path).unwrap_or("/");
        self.metrics.request_started(envoy_filter, method, route);
        self.active_metric = Some(ActiveMetric {
            method: method.to_owned(),
            route,
            started: Instant::now(),
            status: None,
        });

        let raw_headers = envoy_filter.get_request_headers();
        let mut owned_headers = Vec::with_capacity(raw_headers.len());
        let mut content_type = None;
        let mut content_length = None;
        for (name, value) in &raw_headers {
            if let Ok(name_str) = std::str::from_utf8(name.as_slice()) {
                if name_str.starts_with(':') {
                    continue;
                }
                if name_str.eq_ignore_ascii_case("content-type") {
                    content_type = std::str::from_utf8(value.as_slice())
                        .ok()
                        .map(str::to_owned);
                } else if name_str.eq_ignore_ascii_case("content-length") {
                    content_length = std::str::from_utf8(value.as_slice())
                        .ok()
                        .and_then(|v| v.parse::<usize>().ok());
                } else if name_str.eq_ignore_ascii_case("x-request-id") {
                    self.request_id = std::str::from_utf8(value.as_slice())
                        .ok()
                        .map(str::to_owned);
                }
                owned_headers.push((name_str.to_owned(), value.as_slice().to_vec()));
            }
        }

        let matched = match match_route(method, path) {
            RouteMatch::Matched(matched) => matched,
            RouteMatch::MethodNotAllowed { allow } => {
                self.respond_now(
                    envoy_filter,
                    ApiResponse::method_not_allowed(method, path, &allow),
                );
                return HeadersStatus::StopIteration;
            }
            RouteMatch::NotFound => {
                self.respond_now(envoy_filter, ApiResponse::unknown_route(method, path));
                return HeadersStatus::StopIteration;
            }
        };

        let header_pairs: Vec<(&str, &[u8])> = owned_headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();

        let owner = match self.tenancy.resolve_with_source(&header_pairs) {
            Ok((owner, OwnerSource::TrustedHeader)) => owner,
            Ok((owner, OwnerSource::DefaultTenant)) => {
                self.metrics.default_tenant_request(envoy_filter);
                owner
            }
            Err(error) => {
                self.respond_now(envoy_filter, ApiResponse::error(error));
                return HeadersStatus::StopIteration;
            }
        };

        let body_limit = match matched.operation {
            Operation::CreateBatch => self.limits.max_json_body_bytes,
            Operation::CreateFile => self.limits.upload_body_limit,
            _ => 0,
        };
        if body_limit > 0 && content_length.is_some_and(|len| len > body_limit) {
            let err = FormError::TooLarge {
                limit: u64::try_from(body_limit).unwrap_or(u64::MAX),
            };
            self.respond_now(envoy_filter, ApiResponse::error(err.to_http_error()));
            return HeadersStatus::StopIteration;
        }

        if matched.operation == Operation::CreateFile {
            let boundary = match parse_boundary(content_type.as_deref()) {
                Ok(boundary) => boundary,
                Err(error) => {
                    self.respond_now(envoy_filter, ApiResponse::error(error.to_http_error()));
                    return HeadersStatus::StopIteration;
                }
            };
            let size_hint = content_length.and_then(|n| u64::try_from(n).ok());
            self.start_streaming_upload(envoy_filter, owner, boundary, size_hint, end_of_stream);
            return HeadersStatus::StopIteration;
        }

        let req = PendingRequest {
            operation: matched.operation,
            owner,
            raw_id: matched.raw_id.map(str::to_owned),
            query: query.map(str::to_owned),
            headers: owned_headers,
            body: BytesMut::with_capacity(content_length.unwrap_or(0).min(body_limit)),
            body_limit,
        };

        if end_of_stream || matched.operation != Operation::CreateBatch {
            self.dispatch(envoy_filter, req);
        } else {
            self.pending = Some(req);
        }
        HeadersStatus::StopIteration
    }

    fn on_request_body(
        &mut self,
        envoy_filter: &mut EHF,
        end_of_stream: bool,
    ) -> BodyStatus {
        if let Some(upload) = self.streaming_upload.as_mut() {
            let mut drained = 0usize;
            let mut overflowed = false;
            if let Some(buffers) = envoy_filter.get_request_body() {
                for buf in &buffers {
                    let slice = buf.as_slice();
                    drained = drained.saturating_add(slice.len());
                    let next_total = upload.received_bytes.saturating_add(slice.len());
                    if next_total > upload.limit {
                        let limit = u64::try_from(upload.limit).unwrap_or(u64::MAX);
                        let _ = upload.tx.send(Err(FormError::TooLarge { limit }));
                        overflowed = true;
                        break;
                    }
                    upload.received_bytes = next_total;
                    if !slice.is_empty() && upload.tx.send(Ok(Bytes::copy_from_slice(slice))).is_err() {
                        break;
                    }
                }
            }
            if drained > 0 {
                let _ = envoy_filter.drain_request_body(drained);
                self.metrics.uploaded(envoy_filter, drained);
            }
            if end_of_stream || overflowed {
                // Dropping `tx` signals EOF (or abort) to `StreamingForm`.
                self.streaming_upload = None;
            }
            return BodyStatus::StopIterationNoBuffer;
        }

        let Some(pending) = self.pending.as_mut() else {
            return BodyStatus::Continue;
        };
        let mut drained = 0usize;
        if let Some(buffers) = envoy_filter.get_request_body() {
            for buf in &buffers {
                let slice = buf.as_slice();
                drained = drained.saturating_add(slice.len());
                if pending.body.len().saturating_add(slice.len()) > pending.body_limit {
                    let limit = u64::try_from(pending.body_limit).unwrap_or(u64::MAX);
                    self.pending = None;
                    let _ = envoy_filter.drain_request_body(drained);
                    self.respond_now(
                        envoy_filter,
                        ApiResponse::error(FormError::TooLarge { limit }.to_http_error()),
                    );
                    return BodyStatus::StopIterationNoBuffer;
                }
                pending.body.extend_from_slice(slice);
            }
        }
        if drained > 0 {
            let _ = envoy_filter.drain_request_body(drained);
        }
        if end_of_stream {
            if let Some(req) = self.pending.take() {
                self.dispatch(envoy_filter, req);
            }
        }
        BodyStatus::StopIterationNoBuffer
    }

    fn on_stream_complete(&mut self, envoy_filter: &mut EHF) {
        self.streaming_upload = None;
        self.pending = None;
        self.finish_metric(envoy_filter, None);
    }

    fn on_scheduled(&mut self, envoy_filter: &mut EHF, event_id: u64) {
        if event_id != EVENT_OUTBOUND {
            return;
        }
        let events: Vec<OutEvent> = {
            let mut queue = self
                .outbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            queue.drain(..).collect()
        };
        for event in events {
            match event {
                OutEvent::Full {
                    status,
                    headers,
                    body,
                } => {
                    let header_refs: Vec<(&str, &[u8])> = headers
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_bytes()))
                        .collect();
                    self.finish_metric(envoy_filter, Some(status));
                    envoy_filter.send_response(status, header_refs, Some(&body));
                }
                OutEvent::StreamHeaders { status, headers } => {
                    if let Some(active) = self.active_metric.as_mut() {
                        active.status = Some(status);
                    }
                    let status_str = status.to_string();
                    let mut header_refs = Vec::with_capacity(headers.len() + 1);
                    header_refs.push((":status", status_str.as_bytes()));
                    for (k, v) in &headers {
                        header_refs.push((k.as_str(), v.as_bytes()));
                    }
                    envoy_filter.send_response_headers(header_refs, false);
                }
                OutEvent::StreamChunk(chunk) => {
                    self.metrics.downloaded(envoy_filter, chunk.len());
                    envoy_filter.send_response_data(&chunk, false);
                }
                OutEvent::StreamEnd => {
                    envoy_filter.send_response_data(&[], true);
                    self.finish_metric(envoy_filter, None);
                }
            }
        }
    }
}

/// Whether `path` belongs to the Files or Batches API namespace.
fn is_batch_gateway_path(path: &str) -> bool {
    path == "/v1/files"
        || path.starts_with("/v1/files/")
        || path == "/v1/batches"
        || path.starts_with("/v1/batches/")
}

fn service_unavailable() -> ApiResponse {
    ApiResponse::error(batch_gateway_core::error::HttpError {
        status: 503,
        body: batch_gateway_core::error::ErrorResponse::new(
            "service unavailable",
            batch_gateway_core::error::ErrorType::ServerError,
            None,
            None,
        ),
    })
}

/// Execute the matched non-upload operation against
/// [`batch_gateway_core::api::service::Api`].
async fn execute_operation(
    services: &Services,
    req: PendingRequest,
    limits: Limits,
) -> ApiResponse {
    let api = match services.api().await {
        Ok(api) => Arc::clone(api),
        Err(error) => {
            tracing::error!(error = %error, "batch gateway services unavailable");
            return service_unavailable();
        }
    };
    let id = req.raw_id.as_deref().unwrap_or_default();
    let query = req.query.as_deref();
    let owner = &req.owner;

    let fut = async {
        match req.operation {
            Operation::ListFiles => api.list_files(owner, query).await,
            Operation::RetrieveFile => api.retrieve_file(owner, id).await,
            Operation::DeleteFile => api.delete_file(owner, id).await,
            Operation::DownloadFile => api.download_file(owner, id).await,
            Operation::ListBatches => api.list_batches(owner, query).await,
            Operation::RetrieveBatch => api.retrieve_batch(owner, id).await,
            Operation::CancelBatch => api.cancel_batch(owner, id).await,
            Operation::CreateBatch => {
                let pairs: Vec<(&str, &[u8])> = req
                    .headers
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();
                let trace = TraceContext::from_headers(&pairs);
                api.create_batch(owner, &req.body, &pairs, trace).await
            }
            Operation::CreateFile => ApiResponse::internal_error(),
        }
    };

    tokio::time::timeout(limits.request_timeout, fut)
        .await
        .unwrap_or_else(|_| ApiResponse::timed_out())
}

/// Push an [`ApiResponse`] into `outbound` and wake Envoy via `scheduler`.
async fn deliver_response(
    response: ApiResponse,
    request_id: Option<&str>,
    outbound: &Mutex<VecDeque<OutEvent>>,
    scheduler: Box<dyn EnvoyHttpFilterScheduler>,
) {
    let status = u32::from(response.status);
    let headers = build_headers(response.headers, request_id);
    match response.body {
        ApiBody::Json(body) => {
            outbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_back(OutEvent::Full {
                    status,
                    headers,
                    body,
                });
            scheduler.commit(EVENT_OUTBOUND);
        }
        ApiBody::File(mut stream) => {
            outbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_back(OutEvent::StreamHeaders { status, headers });
            scheduler.commit(EVENT_OUTBOUND);

            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(bytes) if !bytes.is_empty() => {
                        outbound
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .push_back(OutEvent::StreamChunk(bytes));
                        scheduler.commit(EVENT_OUTBOUND);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "file download stream failed mid-response");
                        break;
                    }
                }
            }
            outbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_back(OutEvent::StreamEnd);
            scheduler.commit(EVENT_OUTBOUND);
        }
    }
}

fn build_headers(
    response_headers: Vec<(batch_gateway_core::api::response::ResponseHeader, String)>,
    request_id: Option<&str>,
) -> Vec<(String, String)> {
    let mut headers = Vec::with_capacity(
        response_headers.len() + SECURITY_HEADERS.len() + usize::from(request_id.is_some()),
    );
    for (name, value) in response_headers {
        headers.push((name.as_str().to_owned(), value));
    }
    for (name, value) in SECURITY_HEADERS {
        headers.push((name.to_owned(), value.to_owned()));
    }
    if let Some(id) = request_id {
        headers.push(("x-request-id".to_owned(), id.to_owned()));
    }
    headers
}

#[cfg(test)]
mod tests {
    use envoy_proxy_dynamic_modules_rust_sdk::{
        abi::envoy_dynamic_module_type_on_http_filter_request_headers_status as HeadersStatus,
        EnvoyBuffer, MockEnvoyHttpFilter,
    };

    use super::*;

    fn test_config(tenancy_yaml: &str) -> BatchGatewayFilterConfig {
        let yaml = format!(
            r#"
postgres:
  url: "postgres://user:pass@127.0.0.1:5432/unused"
store:
  filesystem:
    root: "/tmp/envoy-batch-filters-test"
{tenancy_yaml}
sealing:
  enabled: false
"#
        );
        let parsed = FilterConfig::from_slice(yaml.as_bytes()).unwrap();
        BatchGatewayFilterConfig::new(parsed, EnvoyMetrics::noop()).unwrap()
    }

    #[test]
    fn non_batch_paths_pass_through_untouched() {
        let mut cfg = test_config(
            r#"tenancy:
  default_tenant: "default""#,
        );
        let mut mock = MockEnvoyHttpFilter::new();
        let mut filter = cfg.new_http_filter(&mut mock);

        mock.expect_get_request_header_value()
            .withf(|k| k == ":method")
            .returning(|_| Some(EnvoyBuffer::new("POST")));
        mock.expect_get_request_header_value()
            .withf(|k| k == ":path")
            .returning(|_| Some(EnvoyBuffer::new("/v1/chat/completions")));

        assert_eq!(
            filter.on_request_headers(&mut mock, true),
            HeadersStatus::Continue
        );
    }

    #[test]
    fn method_not_allowed_short_circuits_with_405_and_security_headers() {
        let mut cfg = test_config(
            r#"tenancy:
  default_tenant: "default""#,
        );
        let mut mock = MockEnvoyHttpFilter::new();
        let mut filter = cfg.new_http_filter(&mut mock);

        mock.expect_get_request_header_value()
            .withf(|k| k == ":method")
            .returning(|_| Some(EnvoyBuffer::new("PUT")));
        mock.expect_get_request_header_value()
            .withf(|k| k == ":path")
            .returning(|_| Some(EnvoyBuffer::new("/v1/files")));
        mock.expect_get_request_headers().returning(Vec::new);
        mock.expect_send_response()
            .times(1)
            .withf(|status, headers, body| {
                *status == 405
                    && headers.iter().any(|(k, _)| *k == "allow")
                    && headers.iter().any(|(k, _)| *k == "x-content-type-options")
                    && body.is_some()
            })
            .return_const(());

        assert_eq!(
            filter.on_request_headers(&mut mock, true),
            HeadersStatus::StopIteration
        );
    }

    #[test]
    fn missing_tenant_header_under_strict_tenancy_returns_401() {
        let mut cfg = test_config(
            r#"tenancy:
  default_tenant: "default""#,
        );
        cfg.tenancy = Arc::new(
            Tenancy::new(
                "x-tenant-id",
                None,
                Some(
                    batch_gateway_core::api::owner::ProxyToken::new("x-proxy-token", "secret")
                        .unwrap(),
                ),
            )
            .unwrap(),
        );
        let mut mock = MockEnvoyHttpFilter::new();
        let mut filter = cfg.new_http_filter(&mut mock);

        mock.expect_get_request_header_value()
            .withf(|k| k == ":method")
            .returning(|_| Some(EnvoyBuffer::new("GET")));
        mock.expect_get_request_header_value()
            .withf(|k| k == ":path")
            .returning(|_| Some(EnvoyBuffer::new("/v1/batches")));
        mock.expect_get_request_headers().returning(Vec::new);
        mock.expect_send_response()
            .times(1)
            .withf(|status, _, _| *status == 401)
            .return_const(());

        assert_eq!(
            filter.on_request_headers(&mut mock, true),
            HeadersStatus::StopIteration
        );
    }
}
