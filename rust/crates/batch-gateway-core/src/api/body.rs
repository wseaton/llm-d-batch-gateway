//! JSON request bodies and their OpenAI-style 400 envelopes.

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::{api::response::invalid_request, error::HttpError};

/// Message of the envelope for a body that is not JSON.
pub const MALFORMED_JSON_MESSAGE: &str = "We could not parse the JSON body of your request. The API expects a JSON payload, but what was sent was not valid JSON.";

/// Parse a JSON object body into `T`.
///
/// # Errors
///
/// Returns a 400 envelope: with a null `param` when the body is not JSON or
/// not an object; naming the field for an unrecognized field or a field of
/// the wrong type.
pub fn parse_json_body<T: DeserializeOwned>(body: &[u8]) -> Result<T, HttpError> {
    if body
        .iter()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|&b| b == b'{')
        && let Ok(parsed) = serde_json::from_slice::<T>(body)
    {
        return Ok(parsed);
    }
    let value: Value = serde_json::from_slice(body)
        .map_err(|_malformed| invalid_request(400, MALFORMED_JSON_MESSAGE.to_owned(), None))?;
    let Value::Object(fields) = &value else {
        return Err(invalid_request(
            400,
            "The request body must be a JSON object.".to_owned(),
            None,
        ));
    };
    T::deserialize(&value).map_err(|error| rejected::<T>(fields, &error))
}

/// The error for a body serde rejected, naming the first field that fails
/// on its own for a reason other than another field's absence.
fn rejected<T: DeserializeOwned>(
    fields: &Map<String, Value>,
    error: &serde_json::Error,
) -> HttpError {
    let failing = fields.iter().find_map(|(key, value)| {
        let single = Value::Object(Map::from_iter([(key.clone(), value.clone())]));
        T::deserialize(&single)
            .err()
            .filter(|error| !error.to_string().starts_with("missing field"))
            .map(|error| (key, error))
    });
    match failing {
        Some((key, error)) if error.to_string().starts_with("unknown field") => invalid_request(
            400,
            format!("Unrecognized request argument supplied: {key}"),
            Some(key),
        ),
        Some((key, error)) => invalid_request(
            400,
            format!("Invalid value for '{key}': {error}"),
            Some(key),
        ),
        None => invalid_request(400, format!("Invalid request body: {error}"), None),
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use crate::{
        api::body::{MALFORMED_JSON_MESSAGE, parse_json_body},
        batches::contracts::CreateBatchRequest,
    };

    #[test]
    fn valid_bodies_parse() {
        let request: CreateBatchRequest = parse_json_body(
            br#"{"input_file_id": "file-1", "endpoint": "/v1/embeddings",
                 "completion_window": "24h", "metadata": {"k": "v"}}"#,
        )
        .unwrap();
        assert_eq!(request.input_file_id.as_deref(), Some("file-1"));
        assert_eq!(request.metadata.unwrap()["k"], "v");
        let empty: CreateBatchRequest = parse_json_body(b"{}").unwrap();
        assert_eq!(empty, CreateBatchRequest::default());
    }

    #[test]
    fn malformed_and_non_object_bodies_have_no_param() {
        for body in [&b""[..], b"{", b"{\"input_file_id\": ", b"nope", b"\xff"] {
            let error = parse_json_body::<CreateBatchRequest>(body).unwrap_err();
            assert_eq!(error.status, 400);
            assert_eq!(error.body.error.message, MALFORMED_JSON_MESSAGE);
            assert!(error.body.error.param.is_none());
        }
        for body in [&b"[]"[..], b"1", b"null", b"\"x\""] {
            let error = parse_json_body::<CreateBatchRequest>(body).unwrap_err();
            assert_eq!(
                error.body.error.message,
                "The request body must be a JSON object."
            );
            assert!(error.body.error.param.is_none());
        }
    }

    #[test]
    fn field_errors_name_the_field() {
        for (body, param, message) in [
            (
                r#"{"endpoint": "/v1/embeddings", "bogus_field": true}"#,
                "bogus_field",
                "Unrecognized request argument supplied: bogus_field",
            ),
            (
                r#"{"input_file_id": 7}"#,
                "input_file_id",
                "Invalid value for 'input_file_id': invalid type: integer `7`, expected a string",
            ),
            (
                r#"{"metadata": {"k": 1}}"#,
                "metadata",
                "Invalid value for 'metadata': invalid type: integer `1`, expected a string",
            ),
            (
                r#"{"output_expires_after": {"anchor": "created_at", "seconds": "x"}}"#,
                "output_expires_after",
                "Invalid value for 'output_expires_after': invalid type: string \"x\", expected i64",
            ),
            (
                r#"{"completion_window": ["24h"]}"#,
                "completion_window",
                "Invalid value for 'completion_window': invalid type: sequence, expected a string",
            ),
        ] {
            let error = parse_json_body::<CreateBatchRequest>(body.as_bytes()).unwrap_err();
            assert_eq!(error.status, 400, "{body}");
            assert_eq!(error.body.error.param.as_deref(), Some(param), "{body}");
            assert_eq!(error.body.error.message, message, "{body}");
        }
    }

    #[test]
    fn whole_body_errors_without_a_single_failing_field_have_no_param() {
        #[derive(Debug, Deserialize)]
        #[allow(dead_code, reason = "fields are only deserialized")]
        struct Pair {
            a: u8,
            b: u8,
        }
        let error = parse_json_body::<Pair>(br#"{"a": 1}"#).unwrap_err();
        assert!(error.body.error.param.is_none());
        assert_eq!(
            error.body.error.message,
            "Invalid request body: missing field `b`"
        );
    }
}
