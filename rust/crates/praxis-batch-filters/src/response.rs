//! Conversion of neutral [`ApiResponse`]s into praxis terminal actions: JSON
//! bodies as a [`TerminalResponse`], file downloads as a
//! [`StreamingTerminalResponse`] pulled chunk by chunk from the byte store.
//! A request is finished, for its metrics, once its JSON response is built
//! or its download ends.

use async_trait::async_trait;
use batch_gateway_core::{
    api::response::{ApiBody, ApiResponse, ResponseHeader, SECURITY_HEADERS},
    files::{model::FileStream, service::FileServiceError},
};
use bytes::Bytes;
use futures::StreamExt as _;
use http::{HeaderMap, HeaderName, HeaderValue, header};
use praxis_filter::{
    FilterAction, FilterError, StreamingResponseBody, StreamingTerminalResponse, TerminalResponse,
};

use crate::instrumentation::{RequestGuard, downloaded};

/// Header echoing the praxis request id on every response.
const REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-request-id");

/// The terminal action answering `request` with `response`, carrying
/// `request_id` in `x-request-id` when it is a valid header value.
pub(crate) fn terminal(
    response: ApiResponse,
    request_id: Option<&str>,
    mut request: RequestGuard,
) -> FilterAction {
    let status = if (200..=599).contains(&response.status) {
        response.status
    } else {
        tracing::error!(
            status = response.status,
            "replaced a response status outside 200..=599"
        );
        500
    };
    request.respond(status);
    let mut headers = header_map(
        response.headers,
        SECURITY_HEADERS.len() + usize::from(request_id.is_some()),
    );
    for (name, value) in SECURITY_HEADERS {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    }
    if let Some(id) = request_id.and_then(|id| HeaderValue::from_str(id).ok()) {
        headers.insert(REQUEST_ID_HEADER, id);
    }
    match response.body {
        ApiBody::Json(bytes) => FilterAction::TerminalResponse(Box::new(TerminalResponse {
            status,
            headers,
            body: Some(Bytes::from(bytes)),
        })),
        ApiBody::File(content) => {
            FilterAction::StreamingTerminalResponse(Box::new(StreamingTerminalResponse {
                status,
                headers,
                body: Box::new(FileBody {
                    content: Some(content),
                    request: Some(request),
                }),
            }))
        }
    }
}

/// Response headers as a header map. A value that is not a valid header
/// value is dropped and logged.
fn header_map(headers: Vec<(ResponseHeader, String)>, extra_capacity: usize) -> HeaderMap {
    let mut map = HeaderMap::with_capacity(headers.len() + extra_capacity);
    for (name, value) in headers {
        match HeaderValue::from_str(&value) {
            Ok(value) => {
                map.insert(header_name(name), value);
            }
            Err(error) => {
                tracing::error!(header = name.as_str(), error = %error, "dropped an invalid response header");
            }
        }
    }
    map
}

/// The `http` name of a response header.
const fn header_name(name: ResponseHeader) -> HeaderName {
    match name {
        ResponseHeader::ContentType => header::CONTENT_TYPE,
        ResponseHeader::ContentLength => header::CONTENT_LENGTH,
        ResponseHeader::ContentDisposition => header::CONTENT_DISPOSITION,
        ResponseHeader::Allow => header::ALLOW,
    }
}

/// A file download pulled from the byte store one chunk at a time.
struct FileBody {
    /// The remaining content; `None` once finished, suppressed or cancelled.
    content: Option<FileStream<FileServiceError>>,
    /// The request being answered; `None` once finished.
    request: Option<RequestGuard>,
}

impl FileBody {
    /// Drop the remaining content and finish the request.
    fn finish(&mut self) {
        self.content = None;
        self.request = None;
    }
}

#[async_trait]
impl StreamingResponseBody for FileBody {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, FilterError> {
        while let Some(content) = self.content.as_mut() {
            match content.next().await {
                Some(Ok(chunk)) if chunk.is_empty() => {}
                Some(Ok(chunk)) => {
                    downloaded(chunk.len());
                    return Ok(Some(chunk));
                }
                Some(Err(error)) => {
                    self.finish();
                    return Err(Box::new(error));
                }
                None => self.finish(),
            }
        }
        Ok(None)
    }

    async fn suppress(&mut self) -> Result<(), FilterError> {
        self.finish();
        Ok(())
    }

    async fn cancel(&mut self) {
        self.finish();
    }
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::{
        api::{
            response::{ApiBody, ApiResponse, ResponseHeader},
            routes::HttpMethod,
        },
        files::service::FileServiceError,
    };
    use bytes::Bytes;
    use futures::stream;
    use praxis_filter::FilterAction;

    use crate::{instrumentation::RequestGuard, response::terminal};

    fn request() -> RequestGuard {
        RequestGuard::start("GET", "/v1/files")
    }

    #[test]
    fn json_responses_keep_status_headers_and_body() {
        let response = ApiResponse::method_not_allowed(
            "PUT",
            "/v1/files",
            &[HttpMethod::Get, HttpMethod::Post],
        );
        let FilterAction::TerminalResponse(terminal) = terminal(response, Some("req-1"), request())
        else {
            panic!("expected a terminal response");
        };
        assert_eq!(terminal.status, 405);
        assert_eq!(terminal.headers["allow"], "GET, POST");
        assert_eq!(terminal.headers["x-request-id"], "req-1");
        assert_eq!(terminal.headers["content-type"], "application/json");
        assert_eq!(terminal.headers["x-content-type-options"], "nosniff");
        assert_eq!(terminal.headers["x-frame-options"], "DENY");
        assert_eq!(terminal.headers["x-xss-protection"], "1; mode=block");
        let body: serde_json::Value =
            serde_json::from_slice(terminal.body.as_ref().unwrap()).unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(
            terminal.headers["content-length"],
            terminal.body.unwrap().len().to_string()
        );
    }

    #[test]
    fn out_of_range_statuses_and_bad_headers_do_not_reach_the_client() {
        let response = ApiResponse {
            status: 99,
            headers: vec![
                (ResponseHeader::ContentType, "text/plain".to_owned()),
                (ResponseHeader::ContentDisposition, "bad\nvalue".to_owned()),
            ],
            body: ApiBody::Json(b"{}".to_vec()),
        };
        let FilterAction::TerminalResponse(terminal) =
            terminal(response, Some("bad\nid"), request())
        else {
            panic!("expected a terminal response");
        };
        assert_eq!(terminal.status, 500);
        assert_eq!(terminal.headers.len(), 4);
        assert_eq!(terminal.headers["content-type"], "text/plain");
        assert!(terminal.headers.get("x-request-id").is_none());
        assert!(terminal.headers.get("content-disposition").is_none());
    }

    #[tokio::test]
    async fn downloads_stream_chunks_and_end_on_errors() {
        let chunks: Vec<Result<Bytes, FileServiceError>> = vec![
            Ok(Bytes::from_static(b"ab")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"c")),
        ];
        let response = ApiResponse {
            status: 200,
            headers: vec![(ResponseHeader::ContentLength, "3".to_owned())],
            body: ApiBody::File(Box::pin(stream::iter(chunks))),
        };
        let FilterAction::StreamingTerminalResponse(mut streaming) =
            terminal(response, None, request())
        else {
            panic!("expected a streaming response");
        };
        assert_eq!(streaming.status, 200);
        assert_eq!(streaming.headers["content-length"], "3");
        assert_eq!(streaming.headers["x-content-type-options"], "nosniff");
        let mut body = Vec::new();
        while let Some(chunk) = streaming.body.next_chunk().await.unwrap() {
            assert!(!chunk.is_empty());
            body.extend_from_slice(&chunk);
        }
        assert_eq!(body, b"abc");
        assert!(streaming.body.next_chunk().await.unwrap().is_none());

        let failing: Vec<Result<Bytes, FileServiceError>> = vec![
            Ok(Bytes::from_static(b"x")),
            Err(FileServiceError::NotFound),
            Ok(Bytes::from_static(b"never")),
        ];
        let response = ApiResponse {
            status: 200,
            headers: Vec::new(),
            body: ApiBody::File(Box::pin(stream::iter(failing))),
        };
        let FilterAction::StreamingTerminalResponse(mut streaming) =
            terminal(response, None, request())
        else {
            panic!("expected a streaming response");
        };
        assert_eq!(
            streaming.body.next_chunk().await.unwrap(),
            Some(Bytes::from_static(b"x"))
        );
        assert!(streaming.body.next_chunk().await.is_err());
        assert!(streaming.body.next_chunk().await.unwrap().is_none());

        let response = ApiResponse {
            status: 200,
            headers: Vec::new(),
            body: ApiBody::File(Box::pin(stream::iter(vec![Ok::<_, FileServiceError>(
                Bytes::from_static(b"x"),
            )]))),
        };
        let FilterAction::StreamingTerminalResponse(mut streaming) =
            terminal(response, None, request())
        else {
            panic!("expected a streaming response");
        };
        streaming.body.suppress().await.unwrap();
        assert!(streaming.body.next_chunk().await.unwrap().is_none());
        streaming.body.cancel().await;
        streaming.body.cancel().await;
        assert!(streaming.body.next_chunk().await.unwrap().is_none());
    }
}
