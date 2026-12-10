//! Wire types shared with the llm-d-async worker: the caller's request, the queued envelope the
//! worker decodes, and the result message the worker writes back.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::base64;

/// Identifier of a request, chosen by the caller and echoed in its result. Never empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct RequestId(String);

impl Serialize for RequestId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl RequestId {
    /// Wraps `id`, rejecting the empty string.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidRequest::EmptyId`] when `id` is empty.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidRequest> {
        let id = id.into();
        if id.is_empty() {
            return Err(InvalidRequest::EmptyId);
        }
        Ok(Self(id))
    }

    /// The identifier as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RequestId {
    type Error = InvalidRequest;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<RequestId> for String {
    fn from(id: RequestId) -> Self {
        id.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifies one submission (generation) of a request. The caller assigns it before submitting
/// and keeps it: resubmitting the same `(id, token)` is idempotent, while a new token for the same
/// [`RequestId`] starts an independent generation. Consumers deduplicate results by
/// `(id, token)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct RequestToken(String);

/// Lowercase hex ASCII byte for a 4-bit nibble (`0..16`).
#[inline]
const fn hex_nibble(nibble: u8) -> u8 {
    if nibble < 10 {
        b'0' + nibble
    } else {
        b'a' + (nibble - 10)
    }
}

/// Append `bytes` as lowercase hex characters to `out`.
pub(crate) fn push_hex(out: &mut String, bytes: &[u8]) {
    out.reserve(bytes.len().saturating_mul(2));
    for &byte in bytes {
        out.push(char::from(hex_nibble(byte >> 4)));
        out.push(char::from(hex_nibble(byte & 0x0f)));
    }
}

impl RequestToken {
    /// Encodes 16 random bytes as the 32 lowercase hex characters the worker expects.
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        let mut out = String::with_capacity(bytes.len() * 2);
        push_hex(&mut out, &bytes);
        Self(out)
    }

    /// The token as it travels on the wire.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn from_wire(token: String) -> Option<Self> {
        (!token.is_empty()).then_some(Self(token))
    }
}

impl FromStr for RequestToken {
    type Err = InvalidRequestToken;

    /// Parses a token as [`RequestToken::from_bytes`] renders it: 32 lowercase hex characters.
    fn from_str(token: &str) -> Result<Self, Self::Err> {
        let well_formed = token.len() == 32
            && token
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if well_formed {
            Ok(Self(token.to_owned()))
        } else {
            Err(InvalidRequestToken)
        }
    }
}

/// A token string is not 32 lowercase hex characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("request token must be 32 lowercase hex characters")]
pub struct InvalidRequestToken;

impl fmt::Display for RequestToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Name of a request queue or result route. Never empty.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct QueueName(Cow<'static, str>);

impl QueueName {
    /// Wraps `name`, rejecting the empty string.
    ///
    /// # Errors
    ///
    /// Returns [`EmptyQueueName`] when `name` is empty.
    pub fn new(name: impl Into<String>) -> Result<Self, EmptyQueueName> {
        let name = name.into();
        if name.is_empty() {
            return Err(EmptyQueueName);
        }
        Ok(Self(Cow::Owned(name)))
    }

    pub(crate) const fn from_static(name: &'static str) -> Self {
        Self(Cow::Borrowed(name))
    }

    /// The name as a string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for QueueName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A queue name was empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("queue name is empty")]
pub struct EmptyQueueName;

/// A point in time as whole seconds since the Unix epoch, the resolution of the wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct UnixSeconds(pub i64);

impl UnixSeconds {
    /// Truncates `time` to whole seconds. Times before the epoch count down from zero, and times
    /// beyond the `i64` range saturate.
    pub fn from_system_time(time: SystemTime) -> Self {
        match time.duration_since(UNIX_EPOCH) {
            Ok(after) => Self(i64::try_from(after.as_secs()).unwrap_or(i64::MAX)),
            Err(before) => {
                Self(i64::try_from(before.duration().as_secs()).map_or(i64::MIN, |s| -s))
            }
        }
    }
}

/// One request for the worker to dispatch to the inference gateway. Its `Debug` output names the
/// header keys but not their values, and leaves the payload and metadata out.
#[derive(Clone)]
pub struct Request {
    /// Caller-chosen identifier, echoed in the result.
    pub id: RequestId,
    /// Generation this submission creates. Keep it to resubmit idempotently.
    pub token: RequestToken,
    /// When the caller created the request.
    pub created: UnixSeconds,
    /// When the request stops being worth executing. Must lie in the future at submit; the
    /// worker reports `DEADLINE_EXCEEDED` once it passes.
    pub deadline: UnixSeconds,
    /// Inference body, forwarded to the gateway byte for byte. Must be a JSON object or `null`.
    pub payload: Option<Box<RawValue>>,
    /// Caller pass-through data, opaque to the worker unless a feature keys on it.
    pub metadata: BTreeMap<String, String>,
    /// HTTP headers the worker sets on the dispatched request.
    pub headers: BTreeMap<String, String>,
    /// Dispatch path, overriding the queue's configured path when set.
    pub endpoint: Option<String>,
    /// Model name the worker reports on traces. It does not change the dispatched body.
    pub model: Option<String>,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("id", &self.id)
            .field("token", &self.token)
            .field("created", &self.created)
            .field("deadline", &self.deadline)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("endpoint", &self.endpoint)
            .field("model", &self.model)
            .finish_non_exhaustive()
    }
}

impl Request {
    /// A request with no metadata, headers, endpoint or model.
    pub fn new(
        id: RequestId,
        token: RequestToken,
        created: UnixSeconds,
        deadline: UnixSeconds,
        payload: Option<Box<RawValue>>,
    ) -> Self {
        Self {
            id,
            token,
            created,
            deadline,
            payload,
            metadata: BTreeMap::new(),
            headers: BTreeMap::new(),
            endpoint: None,
            model: None,
        }
    }

    /// Checks the rules every transport enforces before enqueueing, in order: the deadline is a
    /// positive timestamp, lies after `now`, and the payload is a JSON object or `null`.
    ///
    /// # Errors
    ///
    /// Returns the first [`InvalidRequest`] rule the request breaks.
    pub fn validate(&self, now: SystemTime) -> Result<(), InvalidRequest> {
        if self.deadline.0 <= 0 {
            return Err(InvalidRequest::DeadlineNotPositive(self.deadline));
        }
        if millis_until(self.deadline, now) <= 0 {
            return Err(InvalidRequest::DeadlineExpired(self.deadline));
        }
        if let Some(payload) = &self.payload {
            let text = payload.get();
            if !text.starts_with('{') && text != "null" {
                return Err(InvalidRequest::PayloadNotObject);
            }
        }
        Ok(())
    }
}

/// Milliseconds from `now` until `deadline`, negative once it has passed.
pub(crate) fn millis_until(deadline: UnixSeconds, now: SystemTime) -> i64 {
    let now_millis = match now.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_millis()).unwrap_or(i64::MAX),
        Err(before) => i64::try_from(before.duration().as_millis()).map_or(i64::MIN, |ms| -ms),
    };
    deadline.0.saturating_mul(1000).saturating_sub(now_millis)
}

/// A rule a request broke at submit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRequest {
    /// The request id is empty.
    #[error("request id is empty")]
    EmptyId,
    /// The deadline is zero or negative.
    #[error("deadline {} is not a positive unix timestamp", .0.0)]
    DeadlineNotPositive(UnixSeconds),
    /// The deadline is not in the future.
    #[error("deadline {} has already passed", .0.0)]
    DeadlineExpired(UnixSeconds),
    /// The payload is valid JSON but neither an object nor `null`.
    #[error("payload must be a JSON object or null")]
    PayloadNotObject,
}

/// Where the payload travels relative to the queued envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PayloadPlacement {
    /// The envelope carries the payload bytes.
    Inline,
    /// The envelope carries `"payload":null` and the payload is stored apart.
    Apart,
}

/// Where a queued request goes and comes back, as the producer stamps it on the envelope.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Route<'a> {
    pub(crate) request_queue_name: &'a QueueName,
    pub(crate) result_queue_name: &'a QueueName,
    pub(crate) enqueue_seq: Option<i64>,
    pub(crate) payload_ref: Option<&'a str>,
}

/// The `internal` routing object of the envelope, limited to the fields a producer sets.
#[derive(Debug, Serialize)]
struct InternalRouting<'a> {
    request_token: &'a RequestToken,
    request_queue_name: &'a QueueName,
    result_queue_name: &'a QueueName,
    #[serde(skip_serializing_if = "Option::is_none")]
    enqueue_seq: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_ref: Option<&'a str>,
}

/// The tagged envelope the worker decodes: routing plus a `plain` request.
#[derive(Debug, Serialize)]
pub(crate) struct Envelope<'a> {
    internal: InternalRouting<'a>,
    request_kind: &'static str,
    data: EnvelopeData<'a>,
}

#[derive(Debug, Serialize)]
struct EnvelopeData<'a> {
    id: &'a RequestId,
    created: UnixSeconds,
    deadline: UnixSeconds,
    payload: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    metadata: &'a BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    headers: &'a BTreeMap<String, String>,
    #[serde(skip_serializing_if = "is_unset")]
    endpoint: &'a Option<String>,
    #[serde(skip_serializing_if = "is_unset")]
    model: &'a Option<String>,
}

fn is_unset(value: &&Option<String>) -> bool {
    value.as_deref().is_none_or(str::is_empty)
}

impl<'a> Envelope<'a> {
    pub(crate) fn new(request: &'a Request, route: Route<'a>, placement: PayloadPlacement) -> Self {
        let payload = match placement {
            PayloadPlacement::Inline => request.payload.as_deref(),
            PayloadPlacement::Apart => None,
        };
        Self {
            internal: InternalRouting {
                request_token: &request.token,
                request_queue_name: route.request_queue_name,
                result_queue_name: route.result_queue_name,
                enqueue_seq: route.enqueue_seq,
                payload_ref: route.payload_ref,
            },
            request_kind: "plain",
            data: EnvelopeData {
                id: &request.id,
                created: request.created,
                deadline: request.deadline,
                payload,
                metadata: &request.metadata,
                headers: &request.headers,
                endpoint: &request.endpoint,
                model: &request.model,
            },
        }
    }

    pub(crate) fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}

/// Why the worker produced no HTTP response for a request.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// The deadline passed before the request completed.
    DeadlineExceeded,
    /// The request was cancelled.
    Cancelled,
    /// A dispatch gate dropped the request.
    GateDropped,
    /// A dispatch gate failed.
    GateError,
    /// Inference failed without an HTTP response, or the response was unusable.
    InferenceError,
    /// The worker could not decode the request.
    InvalidRequest,
    /// The payload stored apart from the envelope was gone.
    PayloadUnavailable,
    /// A code this crate does not know yet.
    Unknown(String),
}

impl ErrorCode {
    /// The code as it travels on the wire.
    pub fn as_str(&self) -> &str {
        match self {
            Self::DeadlineExceeded => "DEADLINE_EXCEEDED",
            Self::Cancelled => "CANCELLED",
            Self::GateDropped => "GATE_DROPPED",
            Self::GateError => "GATE_ERROR",
            Self::InferenceError => "INFERENCE_ERROR",
            Self::InvalidRequest => "INVALID_REQUEST",
            Self::PayloadUnavailable => "PAYLOAD_UNAVAILABLE",
            Self::Unknown(code) => code,
        }
    }
}

impl From<String> for ErrorCode {
    fn from(code: String) -> Self {
        match code.as_str() {
            "DEADLINE_EXCEEDED" => Self::DeadlineExceeded,
            "CANCELLED" => Self::Cancelled,
            "GATE_DROPPED" => Self::GateDropped,
            "GATE_ERROR" => Self::GateError,
            "INFERENCE_ERROR" => Self::InferenceError,
            "INVALID_REQUEST" => Self::InvalidRequest,
            "PAYLOAD_UNAVAILABLE" => Self::PayloadUnavailable,
            _ => Self::Unknown(code),
        }
    }
}

/// How [`ResultMessage::payload`] encodes the response body.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PayloadEncoding {
    /// Standard base64 with padding, used for bodies that are not valid UTF-8.
    Base64,
    /// An encoding this crate does not know yet.
    Unknown(String),
}

impl From<String> for PayloadEncoding {
    fn from(encoding: String) -> Self {
        if encoding == "base64" {
            Self::Base64
        } else {
            Self::Unknown(encoding)
        }
    }
}

/// The result the worker writes for one request generation. Unknown fields are ignored.
///
/// When `status_code` is set, an HTTP response arrived and [`ResultMessage::body`] is its body.
/// Otherwise `error_code` and `error_message` describe the failure and `payload` holds a JSON
/// `{"error": ...}` object.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ResultMessage {
    /// The originating request's id.
    pub id: RequestId,
    /// Generation of the request this result answers. Absent from results written by old
    /// workers on the Redis transport; always set on the SQL transport.
    #[serde(default, deserialize_with = "token_or_none")]
    pub request_token: Option<RequestToken>,
    /// HTTP status of the inference response, absent when none arrived.
    #[serde(default, deserialize_with = "status_or_none")]
    pub status_code: Option<u16>,
    /// The response body, encoded as `payload_encoding` says.
    #[serde(default, deserialize_with = "null_as_default")]
    pub payload: String,
    /// Encoding of `payload`; absent when `payload` is the body itself.
    #[serde(default, deserialize_with = "string_or_none")]
    pub payload_encoding: Option<PayloadEncoding>,
    /// The response's `Content-Type`.
    #[serde(default, deserialize_with = "string_or_none")]
    pub content_type: Option<String>,
    /// Forwarded response headers, keyed by lowercase name.
    #[serde(default, deserialize_with = "null_as_default")]
    pub headers: BTreeMap<String, String>,
    /// Why no HTTP response arrived.
    #[serde(default, deserialize_with = "string_or_none")]
    pub error_code: Option<ErrorCode>,
    /// Human-readable companion of `error_code`.
    #[serde(default, deserialize_with = "string_or_none")]
    pub error_message: Option<String>,
}

impl ResultMessage {
    /// Parses a result record as the worker writes it. A key that appears twice keeps its last
    /// value.
    ///
    /// # Errors
    ///
    /// Fails when the record is not a JSON object with a non-empty string `id`, or a known field
    /// has the wrong type.
    pub fn from_json(raw: &[u8]) -> Result<Self, serde_json::Error> {
        use serde::de::{Error as _, IgnoredAny, MapAccess, Visitor};
        use std::borrow::Cow;

        #[derive(Default)]
        struct RawFields<'a> {
            id: Option<&'a RawValue>,
            request_token: Option<&'a RawValue>,
            status_code: Option<&'a RawValue>,
            payload: Option<&'a RawValue>,
            payload_encoding: Option<&'a RawValue>,
            content_type: Option<&'a RawValue>,
            headers: Option<&'a RawValue>,
            error_code: Option<&'a RawValue>,
            error_message: Option<&'a RawValue>,
        }

        struct RawFieldsVisitor;

        impl<'de> Visitor<'de> for RawFieldsVisitor {
            type Value = RawFields<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut fields = RawFields::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "id" => fields.id = Some(map.next_value()?),
                        "request_token" => fields.request_token = Some(map.next_value()?),
                        "status_code" => fields.status_code = Some(map.next_value()?),
                        "payload" => fields.payload = Some(map.next_value()?),
                        "payload_encoding" => fields.payload_encoding = Some(map.next_value()?),
                        "content_type" => fields.content_type = Some(map.next_value()?),
                        "headers" => fields.headers = Some(map.next_value()?),
                        "error_code" => fields.error_code = Some(map.next_value()?),
                        "error_message" => fields.error_message = Some(map.next_value()?),
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(fields)
            }
        }

        struct RawFieldsSeed;

        impl<'de> serde::de::DeserializeSeed<'de> for RawFieldsSeed {
            type Value = RawFields<'de>;

            fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
                d.deserialize_map(RawFieldsVisitor)
            }
        }

        let mut de = serde_json::Deserializer::from_slice(raw);
        let fields = serde::de::DeserializeSeed::deserialize(RawFieldsSeed, &mut de)?;
        de.end()?;

        let id = match fields.id {
            Some(raw) => serde_json::from_str::<RequestId>(raw.get())?,
            None => return Err(serde_json::Error::missing_field("id")),
        };
        let request_token = match fields.request_token {
            Some(raw) => token_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };
        let status_code = match fields.status_code {
            Some(raw) => status_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };
        let payload = match fields.payload {
            Some(raw) => null_as_default(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => String::new(),
        };
        let payload_encoding = match fields.payload_encoding {
            Some(raw) => string_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };
        let content_type = match fields.content_type {
            Some(raw) => string_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };
        let headers = match fields.headers {
            Some(raw) => null_as_default(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => BTreeMap::new(),
        };
        let error_code = match fields.error_code {
            Some(raw) => string_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };
        let error_message = match fields.error_message {
            Some(raw) => string_or_none(&mut serde_json::Deserializer::from_str(raw.get()))?,
            None => None,
        };

        Ok(Self {
            id,
            request_token,
            status_code,
            payload,
            payload_encoding,
            content_type,
            headers,
            error_code,
            error_message,
        })
    }

    /// The decoded response body.
    ///
    /// # Errors
    ///
    /// Fails on an unknown payload encoding or malformed base64.
    pub fn body(&self) -> Result<Cow<'_, [u8]>, BodyError> {
        match &self.payload_encoding {
            None => Ok(Cow::Borrowed(self.payload.as_bytes())),
            Some(PayloadEncoding::Base64) => base64::decode(self.payload.as_bytes())
                .map(Cow::Owned)
                .ok_or(BodyError::InvalidBase64),
            Some(PayloadEncoding::Unknown(encoding)) => {
                Err(BodyError::UnknownEncoding(encoding.clone()))
            }
        }
    }
}

/// A result body could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BodyError {
    /// The payload is not valid standard base64.
    #[error("payload is not valid base64")]
    InvalidBase64,
    /// The payload uses an encoding this crate does not know.
    #[error("unknown payload encoding {0:?}")]
    UnknownEncoding(String),
}

fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn string_or_none<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: From<String>,
{
    Ok(Option::<String>::deserialize(deserializer)?
        .filter(|value| !value.is_empty())
        .map(T::from))
}

fn token_or_none<'de, D>(deserializer: D) -> Result<Option<RequestToken>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.and_then(RequestToken::from_wire))
}

fn status_or_none<'de, D>(deserializer: D) -> Result<Option<u16>, D::Error>
where
    D: Deserializer<'de>,
{
    match Option::<i64>::deserialize(deserializer)? {
        None | Some(0) => Ok(None),
        Some(code) => u16::try_from(code)
            .map(Some)
            .map_err(|_| D::Error::custom(format_args!("status_code {code} is out of range"))),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::wire::*;

    fn raw(json: &str) -> Box<RawValue> {
        RawValue::from_string(json.to_owned()).unwrap()
    }

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn debug_names_header_keys_without_values() {
        let mut request = Request::new(
            RequestId::new("req-1").unwrap(),
            RequestToken::from_bytes([7; 16]),
            UnixSeconds(1),
            UnixSeconds(2),
            Some(raw(r#"{"prompt":"secret prompt"}"#)),
        );
        request
            .headers
            .insert("authorization".to_owned(), "Bearer sk-secret".to_owned());
        request
            .metadata
            .insert("note".to_owned(), "secret note".to_owned());
        let debug = format!("{request:?}");
        assert!(debug.contains("authorization"), "{debug}");
        assert!(debug.contains("req-1"), "{debug}");
        for secret in ["sk-secret", "secret prompt", "secret note"] {
            assert!(!debug.contains(secret), "{debug}");
        }
    }

    const GO_ENVELOPES: &str = include_str!("../tests/fixtures/go_envelopes.jsonl");
    const GO_RESULTS: &str = include_str!("../tests/fixtures/go_results.jsonl");

    fn token() -> RequestToken {
        RequestToken::from_bytes([0xab; 16])
    }

    fn sample_request() -> Request {
        let mut request = Request::new(
            RequestId::new("req-1").unwrap(),
            token(),
            UnixSeconds(1_700_000_000),
            UnixSeconds(1_700_003_600),
            Some(raw(r#"{"model":"m","prompt":"a long prompt"}"#)),
        );
        request.metadata.insert("tenant".into(), "t".into());
        request.headers.insert("x-h".into(), "v".into());
        request.endpoint = Some("/v1/chat/completions".into());
        request.model = Some("m".into());
        request
    }

    #[test]
    fn envelopes_match_the_go_encoder() {
        let requests = QueueName::new("requests").unwrap();
        let results = QueueName::new("results").unwrap();
        let full = sample_request();
        let bare = Request::new(
            RequestId::new("no-ep").unwrap(),
            token(),
            UnixSeconds(1),
            UnixSeconds(2),
            None,
        );
        let route = |enqueue_seq, payload_ref| Route {
            request_queue_name: &requests,
            result_queue_name: &results,
            enqueue_seq,
            payload_ref,
        };
        let ours = [
            Envelope::new(&full, route(Some(-1), None), PayloadPlacement::Inline),
            Envelope::new(
                &full,
                route(Some(-1), Some("request-payload:req-1:abab")),
                PayloadPlacement::Apart,
            ),
            Envelope::new(&bare, route(None, None), PayloadPlacement::Apart),
        ]
        .map(|envelope| envelope.to_json().unwrap());
        let go: Vec<&str> = GO_ENVELOPES.lines().collect();
        assert_eq!(go.len(), ours.len());
        for (ours, go) in ours.iter().zip(go) {
            assert_eq!(ours, go);
        }
    }

    #[test]
    fn parses_results_the_go_worker_wrote() {
        let parsed: Vec<ResultMessage> = GO_RESULTS
            .lines()
            .map(|line| ResultMessage::from_json(line.as_bytes()).unwrap())
            .collect();
        let [success, binary, cancelled] = parsed.as_slice() else {
            panic!("expected three Go results, got {parsed:?}");
        };
        for result in &parsed {
            assert_eq!(result.id.as_str(), "req-1");
            assert_eq!(result.request_token, Some(token()));
        }
        assert_eq!(success.status_code, Some(200));
        assert_eq!(
            success.body().unwrap().as_ref(),
            br#"{"object":"chat.completion"}"#
        );
        assert_eq!(
            success.headers,
            BTreeMap::from([("x-request-id".into(), "abc".into())])
        );
        assert_eq!(binary.payload_encoding, Some(PayloadEncoding::Base64));
        assert_eq!(binary.body().unwrap().as_ref(), [0xff, 0x00, 0xfe]);
        assert_eq!(
            binary.content_type.as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(cancelled.status_code, None);
        assert_eq!(cancelled.error_code, Some(ErrorCode::Cancelled));
        assert_eq!(cancelled.error_message.as_deref(), Some("cancelled"));
        assert_eq!(cancelled.payload, r#"{"error":"cancelled"}"#);
    }

    #[test]
    fn envelope_keeps_payload_bytes_and_sorts_maps() {
        let mut request = Request::new(
            RequestId::new("r").unwrap(),
            RequestToken::from_bytes([0; 16]),
            UnixSeconds(1),
            UnixSeconds(2),
            Some(raw("{ \"b\":2,  \"a\":1 }")),
        );
        request.metadata.insert("z".into(), "1".into());
        request.metadata.insert("a".into(), "2".into());
        request.endpoint = Some(String::new());
        let queue = QueueName::new("q").unwrap();
        let json = Envelope::new(
            &request,
            Route {
                request_queue_name: &queue,
                result_queue_name: &queue,
                enqueue_seq: None,
                payload_ref: None,
            },
            PayloadPlacement::Inline,
        )
        .to_json()
        .unwrap();
        assert!(json.contains(r#""payload":{ "b":2,  "a":1 }"#), "{json}");
        assert!(json.contains(r#""metadata":{"a":"2","z":"1"}"#), "{json}");
        assert!(!json.contains("endpoint"), "{json}");
    }

    #[test]
    fn tokens_parse_back_from_storage() {
        let minted = RequestToken::from_bytes([0x5a; 16]);
        assert_eq!(minted.as_str().parse::<RequestToken>(), Ok(minted.clone()));
        for bad in [
            "",
            "5a5a",
            "5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A",
            "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5g",
            "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a",
            "5a5a5a5a5a5a5a5a 5a5a5a5a5a5a5a5",
        ] {
            assert_eq!(
                bad.parse::<RequestToken>(),
                Err(InvalidRequestToken),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn token_from_bytes_is_lowercase_hex() {
        let mut bytes = [0u8; 16];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::try_from(i).unwrap() * 17;
        }
        assert_eq!(
            RequestToken::from_bytes(bytes).as_str(),
            "00112233445566778899aabbccddeeff"
        );
    }

    #[test]
    fn identifiers_reject_empty() {
        assert_eq!(RequestId::new(""), Err(InvalidRequest::EmptyId));
        assert_eq!(QueueName::new(""), Err(EmptyQueueName));
        assert_eq!(RequestId::new("x").unwrap().as_str(), "x");
        assert_eq!(QueueName::new("q").unwrap().as_str(), "q");
    }

    #[test]
    fn unix_seconds_from_system_time() {
        assert_eq!(UnixSeconds::from_system_time(at(7)), UnixSeconds(7));
        assert_eq!(
            UnixSeconds::from_system_time(UNIX_EPOCH + Duration::from_millis(7_999)),
            UnixSeconds(7)
        );
        assert_eq!(
            UnixSeconds::from_system_time(UNIX_EPOCH - Duration::from_secs(3)),
            UnixSeconds(-3)
        );
    }

    #[test]
    fn validation_rules() {
        let now = at(1_000);
        let request = |deadline: i64, payload: Option<&str>| {
            Request::new(
                RequestId::new("r").unwrap(),
                token(),
                UnixSeconds(900),
                UnixSeconds(deadline),
                payload.map(raw),
            )
        };
        let cases: [(&str, Request, Result<(), InvalidRequest>); 14] = [
            (
                "zero deadline",
                request(0, None),
                Err(InvalidRequest::DeadlineNotPositive(UnixSeconds(0))),
            ),
            (
                "negative deadline",
                request(-5, None),
                Err(InvalidRequest::DeadlineNotPositive(UnixSeconds(-5))),
            ),
            (
                "deadline now",
                request(1_000, None),
                Err(InvalidRequest::DeadlineExpired(UnixSeconds(1_000))),
            ),
            (
                "deadline past",
                request(940, None),
                Err(InvalidRequest::DeadlineExpired(UnixSeconds(940))),
            ),
            (
                "string payload",
                request(2_000, Some(r#""hi""#)),
                Err(InvalidRequest::PayloadNotObject),
            ),
            (
                "number payload",
                request(2_000, Some("42")),
                Err(InvalidRequest::PayloadNotObject),
            ),
            (
                "array payload",
                request(2_000, Some(r#"[{"model":"m"}]"#)),
                Err(InvalidRequest::PayloadNotObject),
            ),
            (
                "bool payload",
                request(2_000, Some("true")),
                Err(InvalidRequest::PayloadNotObject),
            ),
            ("absent payload", request(2_000, None), Ok(())),
            ("null payload", request(2_000, Some("null")), Ok(())),
            (
                "padded null payload",
                request(2_000, Some(" null \n")),
                Ok(()),
            ),
            (
                "object payload",
                request(2_000, Some(r#"{"model":"m"}"#)),
                Ok(()),
            ),
            (
                "indented object payload",
                request(2_000, Some(" \n\t{\"model\":\"m\"}\n")),
                Ok(()),
            ),
            ("empty object payload", request(1_001, Some("{}")), Ok(())),
        ];
        for (name, request, want) in cases {
            assert_eq!(request.validate(now), want, "{name}");
        }
    }

    #[test]
    fn deadline_check_uses_millisecond_precision() {
        let request = Request::new(
            RequestId::new("r").unwrap(),
            token(),
            UnixSeconds(0),
            UnixSeconds(1_000),
            None,
        );
        assert_eq!(
            request.validate(at(999) + Duration::from_millis(999)),
            Ok(())
        );
        assert_eq!(
            request.validate(at(1_000)),
            Err(InvalidRequest::DeadlineExpired(UnixSeconds(1_000)))
        );
        assert_eq!(
            millis_until(UnixSeconds(1_000), at(999) + Duration::from_millis(250)),
            750
        );
    }

    #[test]
    fn parses_a_full_result() {
        let got = ResultMessage::from_json(
            br#"{"id":"result-1","status_code":503,"payload":"{\"error\":\"unavailable\"}","error_code":"INFERENCE_ERROR","error_message":"backend unavailable","content_type":"application/json","headers":{"x-a":"1"},"request_token":"generation-1"}"#,
        )
        .unwrap();
        assert_eq!(
            got,
            ResultMessage {
                id: RequestId::new("result-1").unwrap(),
                request_token: RequestToken::from_wire("generation-1".into()),
                status_code: Some(503),
                payload: r#"{"error":"unavailable"}"#.into(),
                payload_encoding: None,
                content_type: Some("application/json".into()),
                headers: BTreeMap::from([("x-a".into(), "1".into())]),
                error_code: Some(ErrorCode::InferenceError),
                error_message: Some("backend unavailable".into()),
            }
        );
    }

    #[test]
    fn parses_legacy_and_sparse_results() {
        let legacy = ResultMessage::from_json(br#"{"id":"legacy","payload":"done"}"#).unwrap();
        assert_eq!(legacy.id.as_str(), "legacy");
        assert_eq!(legacy.request_token, None);
        assert_eq!(legacy.status_code, None);
        assert_eq!(legacy.payload, "done");

        let bare = ResultMessage::from_json(br#"{"id":"next-call"}"#).unwrap();
        assert_eq!(bare.payload, "");
        assert!(bare.headers.is_empty());

        let zeroed = ResultMessage::from_json(
            br#"{"id":"z","status_code":0,"payload":null,"error_code":"","request_token":"","headers":null,"content_type":null}"#,
        )
        .unwrap();
        assert_eq!(zeroed.status_code, None);
        assert_eq!(zeroed.payload, "");
        assert_eq!(zeroed.error_code, None);
        assert_eq!(zeroed.request_token, None);
        assert_eq!(zeroed.content_type, None);
    }

    #[test]
    fn a_repeated_key_keeps_its_last_value() {
        let got = ResultMessage::from_json(
            br#"{"id":"first","status_code":500,"id":"last","status_code":200,"payload":"a","payload":"b"}"#,
        )
        .unwrap();
        assert_eq!(got.id.as_str(), "last");
        assert_eq!(got.status_code, Some(200));
        assert_eq!(got.payload, "b");
    }

    #[test]
    fn tolerates_unknown_fields_and_codes() {
        let got = ResultMessage::from_json(
            br#"{"id":"r","payload":"{}","error_code":"QUOTA_EXHAUSTED","payload_encoding":"gzip","future":{"nested":[1,2]},"routing":"x"}"#,
        )
        .unwrap();
        assert_eq!(
            got.error_code,
            Some(ErrorCode::Unknown("QUOTA_EXHAUSTED".into()))
        );
        assert_eq!(
            got.payload_encoding,
            Some(PayloadEncoding::Unknown("gzip".into()))
        );
        assert_eq!(got.body(), Err(BodyError::UnknownEncoding("gzip".into())));
    }

    #[test]
    fn error_codes_round_trip() {
        for code in [
            "DEADLINE_EXCEEDED",
            "CANCELLED",
            "GATE_DROPPED",
            "GATE_ERROR",
            "INFERENCE_ERROR",
            "INVALID_REQUEST",
            "PAYLOAD_UNAVAILABLE",
            "SOMETHING_NEW",
        ] {
            let parsed = ErrorCode::from(code.to_owned());
            assert_eq!(parsed.as_str(), code);
            assert_eq!(
                matches!(parsed, ErrorCode::Unknown(_)),
                code == "SOMETHING_NEW",
                "{code}"
            );
        }
    }

    #[test]
    fn rejects_unparsable_results() {
        for (name, raw) in [
            ("not json", "invalid-json{{{"),
            ("missing id", r#"{"payload":"data"}"#),
            ("empty id", r#"{"id":"","payload":"data"}"#),
            ("numeric id", r#"{"id":123,"payload":"invalid"}"#),
            (
                "string status",
                r#"{"id":"schema-skew","status_code":"not-a-number","payload":"invalid"}"#,
            ),
            ("status out of range", r#"{"id":"r","status_code":70000}"#),
            ("numeric token", r#"{"id":"r","request_token":7}"#),
            ("array", r#"[{"id":"r"}]"#),
        ] {
            assert!(ResultMessage::from_json(raw.as_bytes()).is_err(), "{name}");
        }
    }

    #[test]
    fn body_decoding() {
        let result = |payload: &str, encoding: Option<&str>| ResultMessage {
            payload_encoding: encoding.map(|e| PayloadEncoding::from(e.to_owned())),
            ..ResultMessage::from_json(
                format!(
                    r#"{{"id":"r","payload":{}}}"#,
                    serde_json::to_string(payload).unwrap()
                )
                .as_bytes(),
            )
            .unwrap()
        };
        assert_eq!(
            result(r#"{"a":1}"#, None).body().unwrap().as_ref(),
            br#"{"a":1}"#
        );
        assert_eq!(
            result("/wA=", Some("base64")).body().unwrap().as_ref(),
            [0xff, 0x00]
        );
        assert_eq!(
            result("!!", Some("base64")).body(),
            Err(BodyError::InvalidBase64)
        );

        let wire = br#"{"id":"r","payload":"{\"text\":\"h\u00e9llo \u003cb\u003e\"}"}"#;
        assert_eq!(
            ResultMessage::from_json(wire)
                .unwrap()
                .body()
                .unwrap()
                .as_ref(),
            "{\"text\":\"h\u{e9}llo <b>\"}".as_bytes()
        );
    }
}
