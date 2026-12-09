//! HTTP calls against one gateway and the capture of their responses.

use std::collections::BTreeMap;
use std::time::Duration;

use reqwest::Method;
use reqwest::multipart::{Form, Part};
use serde_json::{Value, json};

/// Header the runner sends on every request and checks for an echo.
pub const REQUEST_ID_HEADER: &str = "x-request-id";
/// Captured `x-request-id` value when the gateway echoed the id the runner sent.
pub const REQUEST_ID_ECHOED: &str = "<echoed>";
/// Captured `x-request-id` value when the gateway answered with an id of its own.
pub const REQUEST_ID_GENERATED: &str = "<generated>";

const CAPTURED_HEADERS: [&str; 2] = ["content-type", "content-disposition"];

/// Which tenant of a scenario a call is made as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tenant {
    /// The scenario's main tenant.
    Primary,
    /// A second tenant, used to check isolation.
    Secondary,
}

/// One field of a multipart form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormField {
    /// A plain text field.
    Text {
        /// Field name.
        name: String,
        /// Field value.
        value: String,
    },
    /// A file field.
    File {
        /// Field name.
        name: String,
        /// File name sent in the part headers.
        filename: String,
        /// File content.
        content: Vec<u8>,
    },
}

/// Request body of a call.
#[derive(Debug, Clone, PartialEq)]
pub enum CallBody {
    /// No body.
    Empty,
    /// A JSON document.
    Json(Value),
    /// Bytes sent verbatim with `content-type: application/json`.
    RawJson(String),
    /// A multipart form.
    Multipart(Vec<FormField>),
}

/// How the response body is decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseShape {
    /// One JSON document.
    Json,
    /// JSON Lines, as served by file downloads.
    JsonLines,
}

/// How a call is recorded in the transcript.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recording {
    /// Step name.
    pub step: String,
    /// Pointers of arrays compared as multisets.
    pub unordered: Vec<String>,
    /// Pointers whose values are not compared.
    pub masked: Vec<String>,
}

/// One HTTP call made by a scenario.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    /// HTTP method.
    pub method: Method,
    /// Path below the gateway base URL, starting with `/`.
    pub path: String,
    /// Query parameters.
    pub query: Vec<(String, String)>,
    /// Tenant the call is made as.
    pub tenant: Tenant,
    /// Request body.
    pub body: CallBody,
    /// Response decoding.
    pub shape: ResponseShape,
    /// Recording, or `None` for calls that are not compared.
    pub record: Option<Recording>,
}

impl Call {
    /// A call with any method.
    pub fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            query: Vec::new(),
            tenant: Tenant::Primary,
            body: CallBody::Empty,
            shape: ResponseShape::Json,
            record: None,
        }
    }

    /// A `GET` call.
    pub fn get(path: impl Into<String>) -> Self {
        Self::new(Method::GET, path)
    }

    /// A `POST` call.
    pub fn post(path: impl Into<String>) -> Self {
        Self::new(Method::POST, path)
    }

    /// A `DELETE` call.
    pub fn delete(path: impl Into<String>) -> Self {
        Self::new(Method::DELETE, path)
    }

    /// Adds a query parameter.
    pub fn query(mut self, name: &str, value: impl Into<String>) -> Self {
        self.query.push((name.to_owned(), value.into()));
        self
    }

    /// Makes the call as `tenant`.
    pub fn tenant(mut self, tenant: Tenant) -> Self {
        self.tenant = tenant;
        self
    }

    /// Sends `body` as JSON.
    pub fn json(mut self, body: Value) -> Self {
        self.body = CallBody::Json(body);
        self
    }

    /// Sends `body` verbatim as JSON.
    pub fn raw_json(mut self, body: impl Into<String>) -> Self {
        self.body = CallBody::RawJson(body.into());
        self
    }

    /// Sends a multipart form.
    pub fn multipart(mut self, fields: Vec<FormField>) -> Self {
        self.body = CallBody::Multipart(fields);
        self
    }

    /// Decodes the response as JSON Lines.
    pub fn jsonl(mut self) -> Self {
        self.shape = ResponseShape::JsonLines;
        self
    }

    /// Records the exchange under `step`.
    pub fn record(mut self, step: &str) -> Self {
        self.record = Some(Recording {
            step: step.to_owned(),
            unordered: Vec::new(),
            masked: Vec::new(),
        });
        self
    }

    /// Compares the array at `pointer` as a multiset. Applies to a recorded call.
    pub fn unordered(mut self, pointer: &str) -> Self {
        if let Some(record) = self.record.as_mut() {
            record.unordered.push(pointer.to_owned());
        }
        self
    }

    /// Excludes the value at `pointer` from comparison. Applies to a recorded call.
    pub fn masked(mut self, pointer: &str) -> Self {
        if let Some(record) = self.record.as_mut() {
            record.masked.push(pointer.to_owned());
        }
        self
    }

    /// `METHOD /path` for messages.
    pub fn describe(&self) -> String {
        format!("{} {}", self.method, self.path)
    }
}

/// Decoded response body.
#[derive(Debug, Clone, PartialEq)]
pub enum CapturedBody {
    /// No bytes.
    Empty,
    /// One JSON document.
    Json(Value),
    /// JSON Lines, one value per non-empty line.
    JsonLines(Vec<Value>),
    /// Anything else, decoded lossily as UTF-8.
    Text(String),
}

impl CapturedBody {
    /// The recorded form of the body.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Empty => json!({"$empty": true}),
            Self::Json(value) => value.clone(),
            Self::JsonLines(lines) => json!({"$lines": lines}),
            Self::Text(text) => json!({"$text": text}),
        }
    }
}

/// A response as captured by the runner.
#[derive(Debug, Clone, PartialEq)]
pub struct Exchange {
    /// HTTP status code.
    pub status: u16,
    /// Captured headers, lowercase names.
    pub headers: BTreeMap<String, String>,
    /// Decoded body.
    pub body: CapturedBody,
    /// Raw body bytes.
    pub raw: Vec<u8>,
}

impl Exchange {
    /// The recorded form: `{status, headers, body}`.
    pub fn to_value(&self) -> Value {
        self.with_body(self.body.to_value())
    }

    /// The recorded form with `body` in place of the captured body.
    pub fn with_body(&self, body: Value) -> Value {
        json!({
            "status": self.status,
            "headers": self.headers,
            "body": body,
        })
    }

    /// The JSON body, when the body is one JSON document.
    pub fn json(&self) -> Option<&Value> {
        match &self.body {
            CapturedBody::Json(value) => Some(value),
            CapturedBody::Empty | CapturedBody::JsonLines(_) | CapturedBody::Text(_) => None,
        }
    }

    /// The string at `pointer` in the JSON body.
    pub fn str_at(&self, pointer: &str) -> Option<&str> {
        self.json()?.pointer(pointer)?.as_str()
    }

    /// The JSON Lines of the body, empty for an empty body.
    pub fn lines(&self) -> Option<&[Value]> {
        match &self.body {
            CapturedBody::JsonLines(lines) => Some(lines),
            CapturedBody::Empty => Some(&[]),
            CapturedBody::Json(_) | CapturedBody::Text(_) => None,
        }
    }
}

/// HTTP client bound to one gateway.
#[derive(Debug, Clone)]
pub struct GatewayClient {
    http: reqwest::Client,
    base_url: String,
    tenant_header: String,
}

impl GatewayClient {
    /// A client for the gateway at `base_url` that sends the tenant in `tenant_header`.
    ///
    /// # Errors
    ///
    /// Returns the reqwest error when the HTTP client cannot be built.
    pub fn new(
        base_url: &str,
        tenant_header: &str,
        timeout: Duration,
    ) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder().timeout(timeout).build()?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            tenant_header: tenant_header.to_owned(),
        })
    }

    /// Base URL without a trailing slash.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Executes `call` as `tenant`, sending `request_id` as the request id.
    ///
    /// # Errors
    ///
    /// Returns the reqwest error when the URL is invalid or the request fails before a response is read.
    pub async fn execute(
        &self,
        call: &Call,
        tenant: &str,
        request_id: &str,
    ) -> Result<Exchange, reqwest::Error> {
        let mut request = self
            .http
            .request(
                call.method.clone(),
                format!("{}{}", self.base_url, call.path),
            )
            .header(self.tenant_header.as_str(), tenant)
            .header(REQUEST_ID_HEADER, request_id);
        request = match &call.body {
            CallBody::Empty => request,
            CallBody::Json(value) => request.json(value),
            CallBody::RawJson(raw) => request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(raw.clone()),
            CallBody::Multipart(fields) => request.multipart(form(fields)),
        };
        let mut request = request.build()?;
        if !call.query.is_empty() {
            request
                .url_mut()
                .query_pairs_mut()
                .extend_pairs(&call.query);
        }
        let response = self.http.execute(request).await?;
        let status = response.status().as_u16();
        let headers = capture_headers(response.headers(), request_id);
        let raw = response.bytes().await?.to_vec();
        let shape = if (200..300).contains(&status) {
            call.shape
        } else {
            ResponseShape::Json
        };
        let body = decode(&raw, shape);
        Ok(Exchange {
            status,
            headers,
            body,
            raw,
        })
    }
}

fn form(fields: &[FormField]) -> Form {
    fields.iter().fold(Form::new(), |form, field| match field {
        FormField::Text { name, value } => form.text(name.clone(), value.clone()),
        FormField::File {
            name,
            filename,
            content,
        } => form.part(
            name.clone(),
            Part::bytes(content.clone()).file_name(filename.clone()),
        ),
    })
}

fn capture_headers(
    headers: &reqwest::header::HeaderMap,
    request_id: &str,
) -> BTreeMap<String, String> {
    let mut captured = BTreeMap::new();
    for name in CAPTURED_HEADERS {
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            let value = if name == "content-type" {
                value.to_ascii_lowercase().replace(' ', "")
            } else {
                value.to_owned()
            };
            captured.insert(name.to_owned(), value);
        }
    }
    if let Some(echo) = headers
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
    {
        let marker = if echo == request_id {
            REQUEST_ID_ECHOED
        } else {
            REQUEST_ID_GENERATED
        };
        captured.insert(REQUEST_ID_HEADER.to_owned(), marker.to_owned());
    }
    captured
}

fn decode(raw: &[u8], shape: ResponseShape) -> CapturedBody {
    if raw.is_empty() {
        return CapturedBody::Empty;
    }
    let text = String::from_utf8_lossy(raw);
    match shape {
        ResponseShape::Json => serde_json::from_slice(raw)
            .map(CapturedBody::Json)
            .unwrap_or_else(|_| CapturedBody::Text(text.into_owned())),
        ResponseShape::JsonLines => text
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(serde_json::from_str)
            .collect::<Result<Vec<Value>, _>>()
            .map(CapturedBody::JsonLines)
            .unwrap_or_else(|_| CapturedBody::Text(text.into_owned())),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::client::{CapturedBody, ResponseShape, decode};

    #[test]
    fn decode_by_shape() {
        let cases = [
            ("empty", "", ResponseShape::Json, CapturedBody::Empty),
            (
                "json",
                "{\"a\": 1}",
                ResponseShape::Json,
                CapturedBody::Json(json!({"a": 1})),
            ),
            (
                "text",
                "nope",
                ResponseShape::Json,
                CapturedBody::Text("nope".to_owned()),
            ),
            (
                "lines",
                "{\"a\":1}\n\n{\"b\":2}\n",
                ResponseShape::JsonLines,
                CapturedBody::JsonLines(vec![json!({"a": 1}), json!({"b": 2})]),
            ),
            (
                "error json is not lines",
                "{\"error\": 1}\nnot json",
                ResponseShape::JsonLines,
                CapturedBody::Text("{\"error\": 1}\nnot json".to_owned()),
            ),
        ];
        for (name, raw, shape, expected) in cases {
            assert_eq!(decode(raw.as_bytes(), shape), expected, "{name}");
        }
    }
}
