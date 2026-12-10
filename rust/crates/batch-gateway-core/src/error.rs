// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! The OpenAI JSON error envelope shared by every operation.

use serde::{Deserialize, Serialize};
use utoipa::{
    PartialSchema, ToSchema,
    openapi::{
        RefOr, Schema,
        schema::{AnyOfBuilder, ObjectBuilder, Ref, Type},
    },
};

/// OpenAI error category reported in `error.type`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorType {
    /// The request was rejected because of its content or target.
    InvalidRequestError,
    /// The request did not carry the credentials the gateway requires.
    AuthenticationError,
    /// The server failed to handle a valid request.
    ServerError,
}

/// JSON error envelope `{"error": {...}}`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ErrorResponse {
    /// Structured error information.
    pub error: ErrorBody,
}

/// The pinned OpenAI `Error` fields.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ErrorBody {
    /// Stable machine-readable code, or null when none applies.
    pub code: Option<String>,
    /// Human-readable failure explanation.
    pub message: String,
    /// Request parameter implicated in the error, if any.
    pub param: Option<String>,
    /// OpenAI error category.
    #[serde(rename = "type")]
    pub error_type: ErrorType,
}

impl ErrorResponse {
    /// Build an envelope from its fields.
    #[must_use]
    pub fn new(
        message: impl Into<String>,
        error_type: ErrorType,
        code: Option<&str>,
        param: Option<&str>,
    ) -> Self {
        Self {
            error: ErrorBody {
                code: code.map(str::to_owned),
                message: message.into(),
                param: param.map(str::to_owned),
                error_type,
            },
        }
    }
}

/// An error envelope with the HTTP status code it is served with.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HttpError {
    /// HTTP status code.
    pub status: u16,
    /// JSON body.
    pub body: ErrorResponse,
}

impl PartialSchema for ErrorResponse {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .property("error", Ref::from_schema_name("Error"))
            .required("error")
            .into()
    }
}

impl ToSchema for ErrorResponse {
    fn schemas(schemas: &mut Vec<(String, RefOr<Schema>)>) {
        schemas.push((
            "Error".to_owned(),
            ObjectBuilder::new()
                .property("message", ObjectBuilder::new().schema_type(Type::String))
                .property("type", ObjectBuilder::new().schema_type(Type::String))
                .property("code", nullable_string())
                .property("param", nullable_string())
                .required("type")
                .required("message")
                .required("param")
                .required("code")
                .into(),
        ));
    }
}

/// The pinned string-or-null representation.
fn nullable_string() -> RefOr<Schema> {
    RefOr::T(Schema::AnyOf(
        AnyOfBuilder::new()
            .item(ObjectBuilder::new().schema_type(Type::String))
            .item(ObjectBuilder::new().schema_type(Type::Null))
            .build(),
    ))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use utoipa::{PartialSchema, ToSchema};

    use crate::error::{ErrorResponse, ErrorType};

    #[test]
    fn envelope_serializes_every_pinned_field_with_nulls() {
        let value = serde_json::to_value(ErrorResponse::new(
            "No such File object: file-1",
            ErrorType::InvalidRequestError,
            None,
            Some("id"),
        ))
        .unwrap();
        assert_eq!(
            value,
            json!({"error": {"code": null, "message": "No such File object: file-1",
                             "param": "id", "type": "invalid_request_error"}})
        );
        let server = serde_json::to_value(ErrorResponse::new(
            "Internal server error.",
            ErrorType::ServerError,
            Some("internal"),
            None,
        ))
        .unwrap();
        assert_eq!(server["error"]["type"], "server_error");
        assert_eq!(server["error"]["code"], "internal");
        assert!(server["error"]["param"].is_null());
        let authentication = serde_json::to_value(ErrorResponse::new(
            "denied",
            ErrorType::AuthenticationError,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(authentication["error"]["type"], "authentication_error");
    }

    #[test]
    fn envelope_round_trips() {
        let original =
            ErrorResponse::new("bad", ErrorType::InvalidRequestError, Some("c"), Some("p"));
        let text = serde_json::to_string(&original).unwrap();
        assert_eq!(
            serde_json::from_str::<ErrorResponse>(&text).unwrap(),
            original
        );
    }

    #[test]
    fn schema_matches_the_pinned_error_component() {
        let envelope = serde_json::to_value(ErrorResponse::schema()).unwrap();
        assert_eq!(envelope["required"], json!(["error"]));
        assert_eq!(
            envelope["properties"]["error"]["$ref"],
            "#/components/schemas/Error"
        );
        let mut schemas = Vec::new();
        ErrorResponse::schemas(&mut schemas);
        let (name, error) = schemas.first().unwrap();
        assert_eq!(name, "Error");
        let error = serde_json::to_value(error).unwrap();
        assert_eq!(
            error["required"],
            json!(["type", "message", "param", "code"])
        );
        assert_eq!(
            error["properties"]["code"],
            json!({"anyOf": [{"type": "string"}, {"type": "null"}]})
        );
    }
}
