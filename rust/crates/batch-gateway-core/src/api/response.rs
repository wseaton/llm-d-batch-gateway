//! The neutral response every operation returns, and the error envelopes
//! adapters send for requests that never reach an operation.

use std::fmt;

use serde::Serialize;

use crate::{
    api::routes::{HttpMethod, allow_header},
    error::{ErrorResponse, ErrorType, HttpError},
    files::{model::FileStream, service::FileServiceError},
};

/// `Content-Type` of JSON responses.
pub const JSON_CONTENT_TYPE: &str = "application/json";

/// `Content-Type` of file downloads.
pub const BINARY_CONTENT_TYPE: &str = "application/octet-stream";

/// Headers set on every API response: `nosniff`, framing denied, and the
/// legacy XSS filter in blocking mode, as `(lowercase name, value)` pairs.
pub const SECURITY_HEADERS: [(&str, &str); 3] = [
    ("x-content-type-options", "nosniff"),
    ("x-frame-options", "DENY"),
    ("x-xss-protection", "1; mode=block"),
];

/// A response header name. Names are lowercase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseHeader {
    /// `content-type`.
    ContentType,
    /// `content-length`.
    ContentLength,
    /// `content-disposition`.
    ContentDisposition,
    /// `allow`.
    Allow,
}

impl ResponseHeader {
    /// The lowercase header name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ContentType => "content-type",
            Self::ContentLength => "content-length",
            Self::ContentDisposition => "content-disposition",
            Self::Allow => "allow",
        }
    }
}

/// The body of an [`ApiResponse`].
pub enum ApiBody {
    /// A serialized JSON document.
    Json(Vec<u8>),
    /// File bytes streamed from the byte store. A failure after the first
    /// chunk arrives as a stream item; the adapter then aborts the response.
    File(FileStream<FileServiceError>),
}

impl fmt::Debug for ApiBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(bytes) => f
                .debug_tuple("Json")
                .field(&String::from_utf8_lossy(bytes))
                .finish(),
            Self::File(_) => f.write_str("File(..)"),
        }
    }
}

/// A complete response: status, headers in order, and body.
#[derive(Debug)]
pub struct ApiResponse {
    /// HTTP status code.
    pub status: u16,
    /// Headers to send. Every value is visible ASCII.
    pub headers: Vec<(ResponseHeader, String)>,
    /// Body to send.
    pub body: ApiBody,
}

impl ApiResponse {
    /// A JSON response serializing `body`. A serialization failure, which
    /// the wire types cannot produce, becomes a 500 envelope.
    #[must_use]
    pub fn json<T: Serialize>(status: u16, body: &T) -> Self {
        match serde_json::to_vec(body) {
            Ok(bytes) => Self::json_bytes(status, bytes),
            Err(error) => {
                tracing::error!(error = %error, "failed to serialize response body");
                Self::error(internal_error())
            }
        }
    }

    /// The JSON envelope of `error` with its status.
    #[must_use]
    pub fn error(error: HttpError) -> Self {
        match serde_json::to_vec(&error.body) {
            Ok(bytes) => Self::json_bytes(error.status, bytes),
            Err(_unreachable) => Self::json_bytes(500, INTERNAL_ERROR_BODY.as_bytes().to_vec()),
        }
    }

    /// Answer for a path outside the route table: 404.
    #[must_use]
    pub fn unknown_route(method: &str, path: &str) -> Self {
        Self::error(invalid_request(
            404,
            format!("Invalid URL ({method} {path})"),
            None,
        ))
    }

    /// Answer for a known path with an unsupported method: 405 with an
    /// `Allow` header.
    #[must_use]
    pub fn method_not_allowed(method: &str, path: &str, allow: &[HttpMethod]) -> Self {
        let mut response = Self::error(invalid_request(
            405,
            format!("Method {method} is not allowed for {path}."),
            None,
        ));
        response
            .headers
            .push((ResponseHeader::Allow, allow_header(allow)));
        response
    }

    /// Answer for a request body over `limit` bytes: 413.
    #[must_use]
    pub fn payload_too_large(limit: u64) -> Self {
        Self::error(invalid_request(
            413,
            format!("The request body exceeds the limit of {limit} bytes."),
            None,
        ))
    }

    /// Answer for a request that did not finish within its deadline: 408.
    #[must_use]
    pub fn timed_out() -> Self {
        Self::error(invalid_request(
            408,
            "The request did not complete in time.".to_owned(),
            None,
        ))
    }

    /// Answer for a failure outside any operation, such as a panicked task:
    /// 500.
    #[must_use]
    pub fn internal_error() -> Self {
        Self::error(internal_error())
    }

    /// The value of a header, if present.
    #[must_use]
    pub fn header(&self, name: ResponseHeader) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _value)| *header == name)
            .map(|(_header, value)| value.as_str())
    }

    /// A JSON response from serialized bytes.
    fn json_bytes(status: u16, bytes: Vec<u8>) -> Self {
        Self {
            status,
            headers: vec![
                (ResponseHeader::ContentType, JSON_CONTENT_TYPE.to_owned()),
                (ResponseHeader::ContentLength, bytes.len().to_string()),
            ],
            body: ApiBody::Json(bytes),
        }
    }
}

/// Body of the 500 envelope, used if serializing an envelope ever fails.
const INTERNAL_ERROR_BODY: &str = r#"{"error":{"code":null,"message":"Internal server error.","param":null,"type":"server_error"}}"#;

/// A 400-class `invalid_request_error` envelope.
pub(crate) fn invalid_request(status: u16, message: String, param: Option<&str>) -> HttpError {
    HttpError {
        status,
        body: ErrorResponse::new(message, ErrorType::InvalidRequestError, None, param),
    }
}

/// The generic 500 envelope.
fn internal_error() -> HttpError {
    HttpError {
        status: 500,
        body: ErrorResponse::new("Internal server error.", ErrorType::ServerError, None, None),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::api::{
        response::{ApiBody, ApiResponse, INTERNAL_ERROR_BODY, ResponseHeader},
        routes::HttpMethod,
    };

    fn body(response: &ApiResponse) -> Value {
        match &response.body {
            ApiBody::Json(bytes) => serde_json::from_slice(bytes).unwrap(),
            ApiBody::File(_) => panic!("not json"),
        }
    }

    #[test]
    fn routing_errors_are_openai_envelopes() {
        let unknown = ApiResponse::unknown_route("GET", "/v1/nope");
        assert_eq!(unknown.status, 404);
        assert_eq!(
            body(&unknown),
            json!({"error": {"code": null, "message": "Invalid URL (GET /v1/nope)",
                             "param": null, "type": "invalid_request_error"}})
        );
        assert_eq!(
            unknown.header(ResponseHeader::ContentType),
            Some("application/json")
        );
        let length: usize = unknown
            .header(ResponseHeader::ContentLength)
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(length, serde_json::to_vec(&body(&unknown)).unwrap().len());

        let wrong = ApiResponse::method_not_allowed(
            "PUT",
            "/v1/files",
            &[HttpMethod::Get, HttpMethod::Post],
        );
        assert_eq!(wrong.status, 405);
        assert_eq!(wrong.header(ResponseHeader::Allow), Some("GET, POST"));
        assert_eq!(body(&wrong)["error"]["type"], "invalid_request_error");

        let large = ApiResponse::payload_too_large(10);
        assert_eq!(large.status, 413);
        assert_eq!(
            body(&large)["error"]["message"],
            "The request body exceeds the limit of 10 bytes."
        );
        assert_eq!(ApiResponse::timed_out().status, 408);
        let internal = ApiResponse::internal_error();
        assert_eq!(internal.status, 500);
        assert_eq!(body(&internal)["error"]["type"], "server_error");
        assert_eq!(
            body(&internal),
            serde_json::from_str::<Value>(INTERNAL_ERROR_BODY).unwrap()
        );
        assert_eq!(
            ResponseHeader::ContentDisposition.as_str(),
            "content-disposition"
        );
        assert!(format!("{:?}", internal.body).contains("server_error"));
    }
}
