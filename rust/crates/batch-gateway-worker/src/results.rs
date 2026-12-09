//! Mapping llm-d-async results to line outcomes.

use batch_gateway_core::batches::ledger::{
    BATCH_EXPIRED, BatchRequestId, LineOutcome, ResponseBody,
};
use bytes::Bytes;
use llm_d_async_producer::wire::{ErrorCode, ResultMessage};
use serde_json::value::RawValue;

use crate::codes::BATCH_EXPIRED_MESSAGE;

/// Code of a line whose result could not be used.
pub(crate) const INVALID_RESPONSE: &str = "invalid_response";

/// Response header naming the upstream request ID.
const REQUEST_ID_HEADER: &str = "x-request-id";

/// HTTP status codes a response may carry.
const HTTP_STATUS: std::ops::RangeInclusive<u16> = 100..=599;

/// A JSON text on one line: surrounding whitespace removed and line breaks
/// between tokens replaced by spaces. `None` unless `bytes` is one JSON
/// value.
pub(crate) fn single_line_json(bytes: &[u8]) -> Option<Bytes> {
    let raw: &RawValue = serde_json::from_slice(bytes).ok()?;
    let text = raw.get();
    Some(if text.contains(['\n', '\r']) {
        Bytes::from(text.replace(['\n', '\r'], " "))
    } else {
        Bytes::copy_from_slice(text.as_bytes())
    })
}

/// The outcome a result records for the line `request_id`.
pub(crate) fn outcome(result: &ResultMessage, request_id: &BatchRequestId) -> LineOutcome {
    let invalid = |message: &str| LineOutcome::Error {
        code: INVALID_RESPONSE.to_owned(),
        message: message.to_owned(),
    };
    let Some(status_code) = result.status_code else {
        return match &result.error_code {
            Some(ErrorCode::DeadlineExceeded) => LineOutcome::Error {
                code: BATCH_EXPIRED.to_owned(),
                message: BATCH_EXPIRED_MESSAGE.to_owned(),
            },
            Some(code) => LineOutcome::Error {
                code: code.as_str().to_owned(),
                message: result.error_message.clone().unwrap_or_default(),
            },
            None => invalid("the inference result carried neither a status nor an error"),
        };
    };
    if !HTTP_STATUS.contains(&status_code) {
        return invalid("the inference response status code is not an HTTP status");
    }
    let Ok(body) = result.body() else {
        return invalid("the inference response body could not be decoded");
    };
    let success = (200..300).contains(&status_code);
    let body = match single_line_json(&body) {
        Some(json) => json,
        None if success => return invalid("the inference response body is not JSON"),
        None => {
            let text = String::from_utf8_lossy(&body);
            let wrapped = serde_json::json!({"error": {"message": text}});
            Bytes::from(wrapped.to_string())
        }
    };
    LineOutcome::Response {
        status_code,
        request_id: result
            .headers
            .get(REQUEST_ID_HEADER)
            .filter(|id| !id.is_empty())
            .cloned()
            .unwrap_or_else(|| request_id.as_str().to_owned()),
        body: ResponseBody::Inline(body),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use batch_gateway_core::batches::{
        ledger::{BatchRequestId, LineOutcome, ResponseBody},
        model::BatchId,
    };
    use bytes::Bytes;
    use llm_d_async_producer::wire::{ErrorCode, ResultMessage};

    use crate::results::{outcome, single_line_json};

    fn request_id() -> BatchRequestId {
        let batch: BatchId = format!("batch_{}", "a".repeat(32)).parse().unwrap();
        BatchRequestId::derive(&batch, "c")
    }

    fn message(json: serde_json::Value) -> ResultMessage {
        ResultMessage::from_json(json.to_string().as_bytes()).unwrap()
    }

    fn response(status_code: u16, request_id: &str, body: &str) -> LineOutcome {
        LineOutcome::Response {
            status_code,
            request_id: request_id.to_owned(),
            body: ResponseBody::Inline(Bytes::copy_from_slice(body.as_bytes())),
        }
    }

    fn error(code: &str, message: &str) -> LineOutcome {
        LineOutcome::Error {
            code: code.to_owned(),
            message: message.to_owned(),
        }
    }

    #[test]
    fn json_bodies_are_kept_byte_for_byte_on_one_line() {
        assert_eq!(
            single_line_json(b" {\"a\" : 1.50,\n\r\n \"b\":\"\\u00e9\"}\n ").unwrap(),
            Bytes::from_static(b"{\"a\" : 1.50,    \"b\":\"\\u00e9\"}")
        );
        assert_eq!(
            single_line_json(b"[1,2]").unwrap(),
            Bytes::from_static(b"[1,2]")
        );
        assert!(single_line_json(b"").is_none());
        assert!(single_line_json(b"{} {}").is_none());
        assert!(single_line_json(b"{\"a\":\"\n\"}").is_none());
    }

    #[test]
    fn http_results_become_responses() {
        let id = request_id();
        let body = r#"{"id":"chatcmpl-1","choices":[{"text":"\u00e9 \ud83d\ude00"}]}"#;
        let ok = message(serde_json::json!({
            "id": id.as_str(), "status_code": 200, "payload": body,
            "headers": {"x-request-id": "upstream-1"},
        }));
        assert_eq!(outcome(&ok, &id), response(200, "upstream-1", body));
        assert!(outcome(&ok, &id).is_completed());

        let no_header = message(serde_json::json!({
            "id": id.as_str(), "status_code": 201, "payload": "{}", "headers": {"x-request-id": ""},
        }));
        assert_eq!(outcome(&no_header, &id), response(201, id.as_str(), "{}"));

        let rejected = message(serde_json::json!({
            "id": id.as_str(), "status_code": 429, "payload": "{\"error\":{\"message\":\"slow down\"}}",
        }));
        let mapped = outcome(&rejected, &id);
        assert_eq!(
            mapped,
            response(429, id.as_str(), "{\"error\":{\"message\":\"slow down\"}}")
        );
        assert!(!mapped.is_completed());
    }

    #[test]
    fn statuses_outside_http_are_invalid() {
        let id = request_id();
        for status_code in [1, 99, 600, 999, 65_535] {
            let result = message(serde_json::json!({
                "id": id.as_str(), "status_code": status_code, "payload": "{}",
            }));
            assert_eq!(
                outcome(&result, &id),
                error(
                    "invalid_response",
                    "the inference response status code is not an HTTP status"
                ),
                "{status_code}"
            );
        }
        for status_code in [100, 599] {
            let result = message(serde_json::json!({
                "id": id.as_str(), "status_code": status_code, "payload": "{}",
            }));
            assert!(
                matches!(outcome(&result, &id), LineOutcome::Response { .. }),
                "{status_code}"
            );
        }
    }

    #[test]
    fn base64_bodies_are_decoded_first() {
        let id = request_id();
        let encoded = message(serde_json::json!({
            "id": id.as_str(), "status_code": 200, "payload": "eyJhIjoxfQ==", "payload_encoding": "base64",
        }));
        assert_eq!(
            outcome(&encoded, &id),
            response(200, id.as_str(), "{\"a\":1}")
        );
        let broken = message(serde_json::json!({
            "id": id.as_str(), "status_code": 200, "payload": "!!!", "payload_encoding": "base64",
        }));
        assert_eq!(
            outcome(&broken, &id),
            error(
                "invalid_response",
                "the inference response body could not be decoded"
            )
        );
        let unknown = message(serde_json::json!({
            "id": id.as_str(), "status_code": 200, "payload": "x", "payload_encoding": "rot13",
        }));
        assert!(matches!(outcome(&unknown, &id), LineOutcome::Error { .. }));
    }

    #[test]
    fn unusable_successes_are_errors() {
        let id = request_id();
        for payload in ["", "not json", "{\"a\":1} trailing"] {
            let result = message(serde_json::json!({
                "id": id.as_str(), "status_code": 200, "payload": payload,
            }));
            assert_eq!(
                outcome(&result, &id),
                error(
                    "invalid_response",
                    "the inference response body is not JSON"
                ),
                "{payload:?}"
            );
        }
    }

    #[test]
    fn non_json_failures_are_wrapped() {
        let id = request_id();
        let result = message(serde_json::json!({
            "id": id.as_str(), "status_code": 502, "payload": "bad \"gateway\"\n",
        }));
        assert_eq!(
            outcome(&result, &id),
            response(
                502,
                id.as_str(),
                r#"{"error":{"message":"bad \"gateway\"\n"}}"#
            )
        );
        let empty = message(serde_json::json!({"id": id.as_str(), "status_code": 503}));
        assert_eq!(
            outcome(&empty, &id),
            response(503, id.as_str(), r#"{"error":{"message":""}}"#)
        );
    }

    #[test]
    fn transport_failures_keep_their_code_except_the_deadline() {
        let id = request_id();
        let cancelled = message(serde_json::json!({
            "id": id.as_str(), "error_code": "CANCELLED", "error_message": "cancelled",
            "payload": "{\"error\":\"cancelled\"}",
        }));
        assert_eq!(cancelled.error_code, Some(ErrorCode::Cancelled));
        assert_eq!(outcome(&cancelled, &id), error("CANCELLED", "cancelled"));
        let late = message(serde_json::json!({
            "id": id.as_str(), "error_code": "DEADLINE_EXCEEDED", "error_message": "deadline exceeded",
        }));
        assert_eq!(
            outcome(&late, &id),
            error(
                "batch_expired",
                "This request could not be executed before the completion window expired."
            ),
            "the request deadline is the batch deadline"
        );
        let future = message(serde_json::json!({"id": id.as_str(), "error_code": "NEW_CODE"}));
        assert_eq!(outcome(&future, &id), error("NEW_CODE", ""));
        let neither = message(
            serde_json::json!({"id": id.as_str(), "headers": BTreeMap::<String, String>::new()}),
        );
        assert_eq!(
            outcome(&neither, &id),
            error(
                "invalid_response",
                "the inference result carried neither a status nor an error"
            )
        );
    }
}
