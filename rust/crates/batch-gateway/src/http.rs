//! The `api` role's axum adapter over [`batch_gateway_core::api`]: request
//! ids, spans and metrics, owner resolution, body limits, streamed uploads
//! and downloads, and conversion of neutral responses.

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Body, Bytes, HttpBody as _},
    extract::{DefaultBodyLimit, FromRequest as _, Multipart, Request, State, multipart::Field},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::Response,
};
use batch_gateway_config::services::PostgresApi;
use batch_gateway_core::{
    api::{
        owner::{OwnerSource, Tenancy},
        response::{ApiBody, ApiResponse, ResponseHeader, SECURITY_HEADERS},
        routes::{
            HttpMethod, MatchedRoute, Operation, RouteMatch, match_route, method_label, route_label,
        },
        upload::{FormError, FormPart, FormSource},
    },
    files::store::observed::ObservedFileStore,
    ids::{OpensslRandom, random_token},
    owner::StateOwner,
    trace_context::TraceContext,
};
use batch_gateway_worker::trace::span_trace_context;
use futures::{StreamExt as _, TryStreamExt as _};
use tokio::sync::watch;
use tower_http::request_id::{
    MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer,
};
use tracing::Instrument as _;

use crate::{
    metrics::{Metrics, UNMATCHED_ROUTE},
    telemetry::set_remote_parent,
};

/// Path of the liveness probe served on every listener.
pub const HEALTH_PATH: &str = "/health";

/// Request id header.
const REQUEST_ID_HEADER: &str = "x-request-id";

/// Longest request id accepted from a client.
const MAX_REQUEST_ID_LEN: usize = 128;

/// Everything the API handlers share, owned once by the router.
pub struct ApiState {
    /// The operations.
    pub api: PostgresApi<ObservedFileStore<Metrics>>,
    /// Owner resolution.
    pub tenancy: Tenancy,
    /// Metrics.
    pub metrics: Metrics,
    /// Deadline for producing the response head of a non-upload request.
    pub request_timeout: Duration,
    /// Largest JSON body in bytes.
    pub max_json_body_bytes: u64,
    /// Largest upload request body in bytes.
    pub upload_body_limit: u64,
    /// Upload tasks in progress.
    pub uploads: UploadTasks,
}

/// Counts upload tasks in progress, so shutdown can wait for those whose
/// client went away. Cheap to clone; every clone counts the same tasks.
#[derive(Clone, Debug)]
pub struct UploadTasks(watch::Sender<usize>);

impl Default for UploadTasks {
    fn default() -> Self {
        Self(watch::Sender::new(0))
    }
}

/// One counted upload task; uncounts it when dropped.
#[derive(Debug)]
struct UploadGuard(watch::Sender<usize>);

impl UploadTasks {
    /// Count a task until the returned guard is dropped.
    fn start(&self) -> UploadGuard {
        self.0.send_modify(|count| *count = count.saturating_add(1));
        UploadGuard(self.0.clone())
    }

    /// Resolve once no upload task is in progress.
    pub async fn idle(&self) {
        if self
            .0
            .subscribe()
            .wait_for(|count| *count == 0)
            .await
            .is_err()
        {
            tracing::debug!("upload task counter dropped");
        }
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count = count.saturating_sub(1));
    }
}

/// The API router: every request is matched against the core route table.
pub fn router(state: ApiState) -> Router {
    let limit = usize::try_from(state.upload_body_limit).unwrap_or(usize::MAX);
    let metrics = state.metrics.clone();
    Router::new()
        .fallback(dispatch)
        .with_state(Arc::new(state))
        .layer(DefaultBodyLimit::max(limit))
        .layer(middleware::from_fn_with_state(metrics, observe))
        .layer(middleware::map_response(security_headers))
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(SetRequestIdLayer::x_request_id(RequestIds(OpensslRandom)))
        .layer(middleware::from_fn(drop_unusable_request_id))
}

/// Set [`SECURITY_HEADERS`] on `response`.
async fn security_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    for (name, value) in SECURITY_HEADERS {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    }
    response
}

/// Whether a client's request id is kept: 1 to 128 characters of
/// `[A-Za-z0-9._-]`.
fn usable_request_id(value: &[u8]) -> bool {
    !value.is_empty()
        && value.len() <= MAX_REQUEST_ID_LEN
        && value
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Remove a client request id that is not usable, so one is generated.
async fn drop_unusable_request_id(mut request: Request, next: Next) -> Response {
    let headers = request.headers_mut();
    let values = headers.get_all(REQUEST_ID_HEADER);
    let mut values = values.iter();
    let keep = matches!(
        (values.next(), values.next()),
        (Some(value), None) if usable_request_id(value.as_bytes())
    );
    if !keep {
        headers.remove(REQUEST_ID_HEADER);
    }
    next.run(request).await
}

/// Generates 32 hex character request ids for requests without one.
#[derive(Clone)]
struct RequestIds(OpensslRandom);

impl MakeRequestId for RequestIds {
    fn make_request_id<B>(&mut self, _request: &axum::http::Request<B>) -> Option<RequestId> {
        let token = random_token(&self.0)
            .inspect_err(|error| tracing::warn!(error = %error, "failed to generate a request id"))
            .ok()?;
        HeaderValue::from_str(&token).ok().map(RequestId::new)
    }
}

/// Wrap a request in a span carrying its request id and remote trace
/// parent, and record its metrics. A request whose response body is
/// streamed counts as finished when the body ends.
pub async fn observe(State(metrics): State<Metrics>, request: Request, next: Next) -> Response {
    let method = method_label(request.method().as_str());
    let path = request.uri().path();
    let route = if path == HEALTH_PATH {
        HEALTH_PATH
    } else {
        route_label(path).unwrap_or(UNMATCHED_ROUTE)
    };
    let request_id = request
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let span = tracing::info_span!(
        "http_request",
        otel.name = %format_args!("{method} {route}"),
        otel.kind = "server",
        http.request.method = method,
        http.route = route,
        request_id = %request_id,
        http.response.status_code = tracing::field::Empty,
    );
    set_remote_parent(&span, request.headers());
    let mut guard = metrics.request_started(method, route);
    let response = next.run(request).instrument(span.clone()).await;
    let status = response.status().as_u16();
    guard.respond(status);
    span.record("http.response.status_code", status);
    tracing::info!(
        parent: &span,
        status,
        elapsed_ms = u64::try_from(guard.elapsed().as_millis()).unwrap_or(u64::MAX),
        "request finished"
    );
    if response.body().size_hint().exact().is_some() {
        return response;
    }
    response.map(|body| {
        Body::from_stream(body.into_data_stream().map(move |chunk| {
            let _guard = &guard;
            chunk
        }))
    })
}

/// Route a request through the core route table.
async fn dispatch(State(state): State<Arc<ApiState>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let method = parts.method.as_str();
    let path = parts.uri.path();
    if path == HEALTH_PATH {
        return to_response(health(method), &state.metrics);
    }
    let route = match match_route(method, path) {
        RouteMatch::Matched(route) => route,
        RouteMatch::MethodNotAllowed { allow } => {
            let response = ApiResponse::method_not_allowed(method, path, &allow);
            return to_response(response, &state.metrics);
        }
        RouteMatch::NotFound => {
            return to_response(ApiResponse::unknown_route(method, path), &state.metrics);
        }
    };
    let headers = header_pairs(&parts.headers);
    let owner = match state.tenancy.resolve_with_source(&headers) {
        Ok((owner, OwnerSource::TrustedHeader)) => owner,
        Ok((owner, OwnerSource::DefaultTenant)) => {
            state.metrics.default_tenant_request();
            owner
        }
        Err(error) => return to_response(ApiResponse::error(error), &state.metrics),
    };
    let operation = route.operation;
    if operation == Operation::CreateFile {
        drop(headers);
        let request = Request::from_parts(parts, body);
        let response = create_file(&state, owner, request).await;
        return to_response(response, &state.metrics);
    }
    let response = serve(&state, &owner, route, &parts, &headers, body);
    let response = tokio::time::timeout(state.request_timeout, response)
        .await
        .unwrap_or_else(|_elapsed| ApiResponse::timed_out());
    to_response(response, &state.metrics)
}

/// Serve a matched non-upload operation.
async fn serve(
    state: &Arc<ApiState>,
    owner: &StateOwner,
    route: MatchedRoute<'_>,
    parts: &axum::http::request::Parts,
    headers: &[(&str, &[u8])],
    body: Body,
) -> ApiResponse {
    let api = &state.api;
    let id = route.raw_id.unwrap_or_default();
    match route.operation {
        Operation::ListFiles => api.list_files(owner, parts.uri.query()).await,
        Operation::RetrieveFile => api.retrieve_file(owner, id).await,
        Operation::DeleteFile => api.delete_file(owner, id).await,
        Operation::DownloadFile => api.download_file(owner, id).await,
        Operation::ListBatches => api.list_batches(owner, parts.uri.query()).await,
        Operation::RetrieveBatch => api.retrieve_batch(owner, id).await,
        Operation::CancelBatch => api.cancel_batch(owner, id).await,
        Operation::CreateBatch => {
            match read_body(body, &parts.headers, state.max_json_body_bytes).await {
                Ok(bytes) => {
                    let trace = span_trace_context(&tracing::Span::current())
                        .or_else(|| TraceContext::from_headers(headers));
                    api.create_batch(owner, &bytes, headers, trace).await
                }
                Err(error) => ApiResponse::error(error.to_http_error()),
            }
        }
        Operation::CreateFile => ApiResponse::internal_error(),
    }
}

/// The liveness answer: `GET` only.
fn health(method: &str) -> ApiResponse {
    if method == "GET" {
        ApiResponse {
            status: 200,
            headers: vec![(
                ResponseHeader::ContentType,
                batch_gateway_core::api::response::JSON_CONTENT_TYPE.to_owned(),
            )],
            body: ApiBody::Json(br#"{"status":"ok"}"#.to_vec()),
        }
    } else {
        ApiResponse::method_not_allowed(method, HEALTH_PATH, &[HttpMethod::Get])
    }
}

/// Stream a multipart upload into the Files service. The upload runs in its
/// own task, so a client that goes away fails the body read and the
/// session is aborted rather than dropped.
async fn create_file(state: &Arc<ApiState>, owner: StateOwner, request: Request) -> ApiResponse {
    let limit = state.upload_body_limit;
    let size_hint = content_length(request.headers());
    if size_hint.is_some_and(|length| length > limit) {
        return ApiResponse::payload_too_large(limit);
    }
    let multipart = match Multipart::from_request(request, &()).await {
        Ok(multipart) => multipart,
        Err(rejection) => {
            return ApiResponse::error(FormError::Malformed(rejection.body_text()).to_http_error());
        }
    };
    let state = Arc::clone(state);
    let counted = state.uploads.start();
    let form = AxumForm {
        multipart,
        metrics: state.metrics.clone(),
        limit,
    };
    let upload = tokio::spawn(
        async move {
            let _counted = counted;
            state.api.create_file(&owner, size_hint, form).await
        }
        .in_current_span(),
    );
    upload.await.unwrap_or_else(|error| {
        tracing::error!(error = %error, "upload task failed");
        ApiResponse::internal_error()
    })
}

/// An axum multipart body as a [`FormSource`].
struct AxumForm {
    /// The parser.
    multipart: Multipart,
    /// Counts uploaded file bytes.
    metrics: Metrics,
    /// The body limit, for error messages.
    limit: u64,
}

/// One part of an [`AxumForm`].
struct AxumPart<'a> {
    /// The part.
    field: Field<'a>,
    /// Counts uploaded file bytes.
    metrics: &'a Metrics,
    /// The body limit, for error messages.
    limit: u64,
}

impl FormSource for AxumForm {
    type Part<'a> = AxumPart<'a>;

    async fn next_part(&mut self) -> Result<Option<Self::Part<'_>>, FormError> {
        let limit = self.limit;
        let field = self
            .multipart
            .next_field()
            .await
            .map_err(|error| form_error(&error, limit))?;
        Ok(field.map(|field| AxumPart {
            field,
            metrics: &self.metrics,
            limit,
        }))
    }
}

impl FormPart for AxumPart<'_> {
    fn name(&self) -> Option<&str> {
        self.field.name()
    }

    fn file_name(&self) -> Option<&str> {
        self.field.file_name()
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FormError> {
        let chunk = self
            .field
            .chunk()
            .await
            .map_err(|error| form_error(&error, self.limit))?;
        if let Some(bytes) = &chunk
            && self.field.file_name().is_some()
        {
            self.metrics.uploaded(bytes.len());
        }
        Ok(chunk)
    }
}

/// Classify a multipart failure.
fn form_error(error: &axum::extract::multipart::MultipartError, limit: u64) -> FormError {
    match error.status() {
        StatusCode::PAYLOAD_TOO_LARGE => FormError::TooLarge { limit },
        StatusCode::BAD_REQUEST => FormError::Malformed(error.body_text()),
        _ => FormError::Interrupted(error.body_text()),
    }
}

/// Read a body of at most `limit` bytes.
async fn read_body(body: Body, headers: &HeaderMap, limit: u64) -> Result<Vec<u8>, FormError> {
    let hint = content_length(headers);
    if hint.is_some_and(|length| length > limit) {
        return Err(FormError::TooLarge { limit });
    }
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::with_capacity(hint.and_then(|n| usize::try_from(n).ok()).unwrap_or(0));
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| FormError::Interrupted(error.to_string()))?;
        let total = u64::try_from(bytes.len().saturating_add(chunk.len())).unwrap_or(u64::MAX);
        if total > limit {
            return Err(FormError::TooLarge { limit });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// The `Content-Length` of a request, if present and numeric.
fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

/// Request headers as `(name, value)` pairs.
fn header_pairs(headers: &HeaderMap) -> Vec<(&str, &[u8])> {
    headers
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_bytes()))
        .collect()
}

/// The axum response of a neutral response.
pub fn to_response(response: ApiResponse, metrics: &Metrics) -> Response {
    let body = match response.body {
        ApiBody::Json(bytes) => Body::from(bytes),
        ApiBody::File(content) => {
            let metrics = metrics.clone();
            Body::from_stream(content.inspect_ok(move |chunk| metrics.downloaded(chunk.len())))
        }
    };
    let mut out = Response::new(body);
    *out.status_mut() =
        StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for (name, value) in response.headers {
        match HeaderValue::from_str(&value) {
            Ok(value) => {
                out.headers_mut().insert(header_name(name), value);
            }
            Err(error) => {
                tracing::error!(header = name.as_str(), error = %error, "dropped an invalid response header");
            }
        }
    }
    out
}

/// The axum name of a response header.
const fn header_name(name: ResponseHeader) -> HeaderName {
    match name {
        ResponseHeader::ContentType => header::CONTENT_TYPE,
        ResponseHeader::ContentLength => header::CONTENT_LENGTH,
        ResponseHeader::ContentDisposition => header::CONTENT_DISPOSITION,
        ResponseHeader::Allow => header::ALLOW,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::http::{UploadTasks, usable_request_id};

    #[tokio::test]
    async fn idle_waits_for_every_upload_task() {
        let tasks = UploadTasks::default();
        tasks.idle().await;
        let first = tasks.start();
        let second = tasks.clone().start();
        let waiting = tokio::spawn({
            let tasks = tasks.clone();
            async move { tasks.idle().await }
        });
        drop(first);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        drop(second);
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn client_request_ids_are_restricted() {
        for id in ["a", "req-123", "A.b_c-9", &"x".repeat(128)] {
            assert!(usable_request_id(id.as_bytes()), "{id}");
        }
        for id in [
            "",
            "a b",
            "a/b",
            "a\u{e9}",
            "a:b",
            "<script>",
            &"x".repeat(129),
        ] {
            assert!(!usable_request_id(id.as_bytes()), "{id}");
        }
    }
}
