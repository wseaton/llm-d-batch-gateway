// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Strict query-string and path-segment decoding, and list query parsing
//! that names the offending parameter.

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::{api::response::invalid_request, error::HttpError};

/// A component that is not valid percent-encoded UTF-8.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DecodeError {
    /// A `%` is not followed by two hex digits.
    #[error("malformed percent escape")]
    MalformedEscape,
    /// The decoded bytes are not UTF-8.
    #[error("not valid UTF-8")]
    InvalidUtf8,
}

/// Strictly decode one query component, including form-style `+` spaces.
///
/// # Errors
///
/// Returns [`DecodeError`] for a malformed escape or non-UTF-8 bytes.
pub fn decode_query_component(value: &str) -> Result<String, DecodeError> {
    percent_decode(value, true)
}

/// Decode a path parameter the way clients encode path segments; `+` stays
/// literal.
///
/// # Errors
///
/// Returns [`DecodeError`] for a malformed escape or non-UTF-8 bytes.
pub fn decode_path_segment(value: &str) -> Result<String, DecodeError> {
    percent_decode(value, false)
}

/// Decode `%XX` escapes, and `+` as a space when `plus_is_space`.
fn percent_decode(value: &str, plus_is_space: bool) -> Result<String, DecodeError> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut rest = value.bytes();
    while let Some(byte) = rest.next() {
        match byte {
            b'%' => {
                let high = rest.next().and_then(hex_value);
                let low = rest.next().and_then(hex_value);
                match (high, low) {
                    (Some(high), Some(low)) => bytes.push((high << 4) | low),
                    _ => return Err(DecodeError::MalformedEscape),
                }
            }
            b'+' if plus_is_space => bytes.push(b' '),
            other => bytes.push(other),
        }
    }
    String::from_utf8(bytes).map_err(|_invalid| DecodeError::InvalidUtf8)
}

/// The value of one hex digit.
fn hex_value(digit: u8) -> Option<u8> {
    char::from(digit)
        .to_digit(16)
        .and_then(|value| u8::try_from(value).ok())
}

/// Parse a list query string into `T`. Parameters other than `known` are
/// ignored and the last occurrence of a repeated parameter wins. `limit`
/// must be an unsigned integer; the bounds are `T`'s to check.
///
/// # Errors
///
/// Returns a 400 envelope naming the offending parameter, or with a null
/// `param` when the query string itself is not decodable.
pub fn parse_list_query<T: DeserializeOwned>(
    query: Option<&str>,
    known: &[&str],
) -> Result<T, HttpError> {
    let fields = Value::Object(collect_fields(query, known)?);
    T::deserialize(&fields).map_err(|error| rejected::<T>(&fields, &error.to_string()))
}

/// Decode the known parameters; the last occurrence of each wins. A
/// non-integer `limit` is rejected here: serde would not name the field.
fn collect_fields(query: Option<&str>, known: &[&str]) -> Result<Map<String, Value>, HttpError> {
    let mut fields = Map::new();
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
    {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_query_component(raw_key).map_err(malformed)?;
        if !known.contains(&key.as_str()) {
            continue;
        }
        let value = decode_query_component(raw_value).map_err(malformed)?;
        fields.insert(key, Value::String(value));
    }
    if let Some(Value::String(raw)) = fields.get("limit") {
        let limit = raw.parse::<u32>().map_err(|_not_a_number| {
            invalid_request(
                400,
                format!("Invalid value for 'limit': '{raw}' is not a valid integer."),
                Some("limit"),
            )
        })?;
        fields.insert("limit".to_owned(), Value::from(limit));
    }
    Ok(fields)
}

/// The error for a query serde rejected, naming the first parameter that
/// fails on its own.
fn rejected<T: DeserializeOwned>(fields: &Value, message: &str) -> HttpError {
    let param = fields
        .as_object()
        .into_iter()
        .flatten()
        .find_map(|(key, value)| {
            let single = Map::from_iter([(key.clone(), value.clone())]);
            T::deserialize(&Value::Object(single))
                .is_err()
                .then_some(key.as_str())
        });
    let message = match param {
        Some(param) => format!("Invalid value for '{param}': {message}"),
        None => message.to_owned(),
    };
    invalid_request(400, message, param)
}

/// The error for an undecodable query string.
fn malformed(error: DecodeError) -> HttpError {
    invalid_request(
        400,
        format!("The query string is malformed: {error}."),
        None,
    )
}

#[cfg(test)]
mod tests {
    use crate::{
        api::query::{DecodeError, decode_path_segment, decode_query_component, parse_list_query},
        batches::contracts::ListBatchesQuery,
        error::ErrorType,
        files::contracts::ListFilesQuery,
        pagination::SortOrder,
    };

    const FILE_KEYS: &[&str] = &["purpose", "limit", "order", "after"];

    #[test]
    fn components_decode_strictly() {
        assert_eq!(decode_query_component("a+b%20c").unwrap(), "a b c");
        assert_eq!(decode_path_segment("a+b%2Fc").unwrap(), "a+b/c");
        assert_eq!(decode_path_segment("%C3%A9").unwrap(), "\u{e9}");
        assert_eq!(decode_path_segment("%c3%a9").unwrap(), "\u{e9}");
        for bad in ["%", "%4", "%zz", "a%g1"] {
            assert_eq!(
                decode_path_segment(bad),
                Err(DecodeError::MalformedEscape),
                "{bad}"
            );
        }
        assert_eq!(decode_query_component("%FF"), Err(DecodeError::InvalidUtf8));
    }

    #[test]
    fn file_query_defaults_and_values() {
        let query: ListFilesQuery = parse_list_query(None, FILE_KEYS).unwrap();
        assert_eq!(query, ListFilesQuery::default());
        let query: ListFilesQuery = parse_list_query(
            Some("limit=5&order=asc&purpose=batch&after=file%2D1&unknown=x&&flag"),
            FILE_KEYS,
        )
        .unwrap();
        assert_eq!(
            query,
            ListFilesQuery {
                purpose: Some("batch".to_owned()),
                limit: Some(5),
                order: SortOrder::Asc,
                after: Some("file-1".to_owned()),
            }
        );
    }

    #[test]
    fn invalid_query_names_the_field() {
        for (query, param) in [
            ("limit=0", Some("limit")),
            ("limit=10001", Some("limit")),
            ("limit=-1", Some("limit")),
            ("limit=abc", Some("limit")),
            ("limit=", Some("limit")),
            ("order=sideways", Some("order")),
            ("purpose=batch&order=up&limit=5", Some("order")),
            ("after=%FF", None),
            ("%zz=1", None),
        ] {
            let error = parse_list_query::<ListFilesQuery>(Some(query), FILE_KEYS).unwrap_err();
            assert_eq!(error.status, 400, "{query}");
            assert_eq!(error.body.error.param.as_deref(), param, "{query}");
            assert_eq!(error.body.error.error_type, ErrorType::InvalidRequestError);
        }
        assert!(parse_list_query::<ListFilesQuery>(Some("limit=abc&limit=5"), FILE_KEYS).is_ok());
        let last_wins =
            parse_list_query::<ListFilesQuery>(Some("limit=5&limit=abc"), FILE_KEYS).unwrap_err();
        assert_eq!(last_wins.body.error.param.as_deref(), Some("limit"));
        assert_eq!(
            last_wins.body.error.message,
            "Invalid value for 'limit': 'abc' is not a valid integer."
        );
        let range = parse_list_query::<ListFilesQuery>(Some("limit=0"), FILE_KEYS).unwrap_err();
        assert_eq!(
            range.body.error.message,
            "Invalid value for 'limit': limit must be between 1 and 10000"
        );
    }

    #[test]
    fn batch_query_bounds() {
        let keys = &["after", "limit"];
        let query: ListBatchesQuery = parse_list_query(Some("limit=100&order=x"), keys).unwrap();
        assert_eq!(query.limit, Some(100));
        assert_eq!(query.effective_limit(), 100);
        let error = parse_list_query::<ListBatchesQuery>(Some("limit=101"), keys).unwrap_err();
        assert_eq!(error.body.error.param.as_deref(), Some("limit"));
        let default: ListBatchesQuery = parse_list_query(Some(""), keys).unwrap();
        assert_eq!(default.effective_limit(), 20);
    }
}
