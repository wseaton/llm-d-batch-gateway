//! Wire contracts for the OpenAI Batch API.
//!
//! Component names match the pinned OpenAI specification. Nullable fields of
//! `Batch` are always written, as `null` when unset; `model` and `usage` are
//! omitted when unknown.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use utoipa::{
    ToSchema,
    openapi::{
        RefOr,
        schema::{Object, ObjectBuilder, Schema, Type},
    },
};

use crate::{
    batches::{
        completion_window::CompletionWindow,
        endpoint::Endpoint,
        model::{BatchId, BatchStatus},
    },
    files::{
        contracts::{ExpirationAnchor, ListObjectType},
        model::FileId,
    },
};

/// Lowest accepted list `limit`.
pub const MIN_LIST_LIMIT: u32 = 1;

/// Highest accepted list `limit`.
pub const MAX_LIST_LIMIT: u32 = 100;

/// List `limit` used when none is given.
pub const DEFAULT_LIST_LIMIT: u32 = 20;

/// The constant `"batch"` object discriminator.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchObjectType {
    /// `"batch"`.
    Batch,
}

/// A batch as returned on the wire.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct Batch {
    /// Batch identifier.
    #[schema(value_type = String)]
    pub id: BatchId,
    /// Object type, always `batch`.
    #[schema(schema_with = batch_object_schema)]
    pub object: BatchObjectType,
    /// Endpoint used by every request of the batch.
    #[schema(value_type = String)]
    pub endpoint: Endpoint,
    /// Model used to process the batch, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    /// Batch-level errors, or null when there are none.
    pub errors: Option<BatchErrors>,
    /// Input file identifier.
    #[schema(value_type = String)]
    pub input_file_id: FileId,
    /// Time frame within which the batch should be processed.
    #[schema(value_type = String)]
    pub completion_window: CompletionWindow,
    /// Current status.
    pub status: BatchStatus,
    /// File holding the outputs of successful requests.
    #[schema(value_type = Option<String>)]
    pub output_file_id: Option<FileId>,
    /// File holding the outputs of failed requests.
    #[schema(value_type = Option<String>)]
    pub error_file_id: Option<FileId>,
    /// Creation timestamp in seconds since the Unix epoch.
    #[schema(format = "unixtime")]
    pub created_at: i64,
    /// When processing started.
    #[schema(format = "unixtime")]
    pub in_progress_at: Option<i64>,
    /// When the batch expires.
    #[schema(format = "unixtime")]
    pub expires_at: Option<i64>,
    /// When finalizing started.
    #[schema(format = "unixtime")]
    pub finalizing_at: Option<i64>,
    /// When the batch completed.
    #[schema(format = "unixtime")]
    pub completed_at: Option<i64>,
    /// When the batch failed.
    #[schema(format = "unixtime")]
    pub failed_at: Option<i64>,
    /// When the batch expired.
    #[schema(format = "unixtime")]
    pub expired_at: Option<i64>,
    /// When cancelling started.
    #[schema(format = "unixtime")]
    pub cancelling_at: Option<i64>,
    /// When the batch was cancelled.
    #[schema(format = "unixtime")]
    pub cancelled_at: Option<i64>,
    /// Request counts by outcome.
    #[serde(default)]
    pub request_counts: BatchRequestCounts,
    /// Token usage, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub usage: Option<BatchUsage>,
    /// Client metadata, or null when none was given.
    pub metadata: Option<BTreeMap<String, String>>,
}

/// The batch-level error list.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchErrors {
    /// Always `list`.
    #[schema(value_type = String)]
    pub object: ListObjectType,
    /// The errors.
    pub data: Vec<BatchError>,
}

/// One batch-level error.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchError {
    /// Error code identifying the error type.
    pub code: String,
    /// Human-readable description.
    pub message: String,
    /// Parameter that caused the error, if any.
    #[serde(default)]
    pub param: Option<String>,
    /// Input file line where the error occurred, if any.
    #[serde(default)]
    pub line: Option<u64>,
}

/// Request counts of a batch.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchRequestCounts {
    /// Requests in the batch.
    pub total: u64,
    /// Requests that completed successfully.
    pub completed: u64,
    /// Requests that failed.
    pub failed: u64,
}

/// Token usage of a batch.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchUsage {
    /// Input tokens.
    pub input_tokens: u64,
    /// Breakdown of the input tokens.
    pub input_tokens_details: BatchInputTokensDetails,
    /// Output tokens.
    pub output_tokens: u64,
    /// Breakdown of the output tokens.
    pub output_tokens_details: BatchOutputTokensDetails,
    /// Input plus output tokens.
    pub total_tokens: u64,
}

/// Breakdown of a batch's input tokens.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchInputTokensDetails {
    /// Tokens retrieved from the prompt cache.
    pub cached_tokens: u64,
}

/// Breakdown of a batch's output tokens.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct BatchOutputTokensDetails {
    /// Reasoning tokens.
    pub reasoning_tokens: u64,
}

/// One page of batches.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct ListBatchesResponse {
    /// Always `list`.
    #[schema(value_type = String)]
    pub object: ListObjectType,
    /// Batches in this page, newest first.
    pub data: Vec<Batch>,
    /// First batch ID; omitted when the page is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, nullable = false)]
    pub first_id: Option<BatchId>,
    /// Last batch ID; omitted when the page is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, nullable = false)]
    pub last_id: Option<BatchId>,
    /// Whether more batches follow this page.
    pub has_more: bool,
}

impl ListBatchesResponse {
    /// Build a page, deriving `first_id` and `last_id` from `data`.
    #[must_use]
    pub fn new(data: Vec<Batch>, has_more: bool) -> Self {
        let first_id = data.first().map(|batch| batch.id.clone());
        let last_id = data.last().map(|batch| batch.id.clone());
        Self {
            object: ListObjectType::List,
            data,
            first_id,
            last_id,
            has_more,
        }
    }
}

/// JSON body of `createBatch`. Unknown fields are rejected; a missing
/// required field is reported by
/// [`BatchService::create`](crate::batches::service::BatchService::create).
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateBatchRequest {
    /// Uploaded file with purpose `batch` holding the requests.
    #[schema(required = true, nullable = false, value_type = String)]
    pub input_file_id: Option<String>,
    /// Endpoint used by every request of the batch.
    #[schema(required = true, nullable = false, value_type = String)]
    pub endpoint: Option<String>,
    /// Time frame within which the batch should be processed, such as `24h`.
    #[schema(required = true, nullable = false, value_type = String)]
    pub completion_window: Option<String>,
    /// Up to 16 key-value pairs.
    #[serde(default)]
    pub metadata: Option<BTreeMap<String, String>>,
    /// Expiration of the output and error files.
    #[serde(default)]
    #[schema(nullable = false)]
    pub output_expires_after: Option<BatchFileExpirationAfter>,
}

/// Expiration policy of a batch's output and error files, as requested.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BatchFileExpirationAfter {
    /// Anchor timestamp, `created_at` of the output file.
    pub anchor: ExpirationAnchor,
    /// Seconds after the anchor; 3600 to 2592000.
    #[schema(format = Int64, minimum = 3600, maximum = 2_592_000)]
    pub seconds: i64,
}

/// Query parameters of `listBatches`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
pub struct ListBatchesQuery {
    /// Cursor: the batch ID to list after.
    pub after: Option<String>,
    /// Page size, 1..=100; defaults to 20.
    #[serde(default, deserialize_with = "deserialize_limit")]
    pub limit: Option<u32>,
}

impl ListBatchesQuery {
    /// Effective page size.
    #[must_use]
    pub fn effective_limit(&self) -> u32 {
        self.limit.unwrap_or(DEFAULT_LIST_LIMIT)
    }
}

/// Reject `limit` values outside the pinned range.
fn deserialize_limit<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
    let limit = Option::<u32>::deserialize(deserializer)?;
    if let Some(value) = limit
        && !(MIN_LIST_LIMIT..=MAX_LIST_LIMIT).contains(&value)
    {
        return Err(serde::de::Error::custom(format!(
            "limit must be between {MIN_LIST_LIMIT} and {MAX_LIST_LIMIT}"
        )));
    }
    Ok(limit)
}

/// The `listBatches` `limit` query schema: integer, default 20.
#[must_use]
pub fn list_batches_limit_schema() -> RefOr<Schema> {
    RefOr::T(Schema::Object(
        ObjectBuilder::new()
            .schema_type(Type::Integer)
            .default(Some(Value::from(DEFAULT_LIST_LIMIT)))
            .build(),
    ))
}

/// Fixed `"batch"` discriminator schema.
fn batch_object_schema() -> Object {
    ObjectBuilder::new()
        .schema_type(Type::String)
        .enum_values(Some(["batch"]))
        .build()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;
    use utoipa::PartialSchema;

    use crate::{
        batches::{
            contracts::{
                Batch, BatchError, BatchErrors, BatchFileExpirationAfter, BatchInputTokensDetails,
                BatchObjectType, BatchOutputTokensDetails, BatchRequestCounts, BatchUsage,
                CreateBatchRequest, ListBatchesQuery, ListBatchesResponse,
                list_batches_limit_schema,
            },
            model::{BatchId, BatchStatus},
        },
        files::contracts::{ExpirationAnchor, ListObjectType},
    };

    fn id(n: u8) -> BatchId {
        format!("batch_{n:032x}").parse().unwrap()
    }

    fn file(n: u8) -> String {
        format!("file-{n:032x}")
    }

    fn validating(n: u8) -> Batch {
        Batch {
            id: id(n),
            object: BatchObjectType::Batch,
            endpoint: "/v1/chat/completions".parse().unwrap(),
            model: None,
            errors: None,
            input_file_id: file(1).parse().unwrap(),
            completion_window: "24h".parse().unwrap(),
            status: BatchStatus::Validating,
            output_file_id: None,
            error_file_id: None,
            created_at: 1_711_471_533,
            in_progress_at: None,
            expires_at: Some(1_711_557_933),
            finalizing_at: None,
            completed_at: None,
            failed_at: None,
            expired_at: None,
            cancelling_at: None,
            cancelled_at: None,
            request_counts: BatchRequestCounts::default(),
            usage: None,
            metadata: None,
        }
    }

    #[test]
    fn a_new_batch_writes_every_nullable_field_as_null() {
        let value = serde_json::to_value(validating(1)).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "batch_00000000000000000000000000000001", "object": "batch",
                "endpoint": "/v1/chat/completions", "errors": null,
                "input_file_id": file(1), "completion_window": "24h", "status": "validating",
                "output_file_id": null, "error_file_id": null, "created_at": 1_711_471_533,
                "in_progress_at": null, "expires_at": 1_711_557_933, "finalizing_at": null,
                "completed_at": null, "failed_at": null, "expired_at": null,
                "cancelling_at": null, "cancelled_at": null,
                "request_counts": {"total": 0, "completed": 0, "failed": 0},
                "metadata": null
            })
        );
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "id",
                "object",
                "endpoint",
                "errors",
                "input_file_id",
                "completion_window",
                "status",
                "output_file_id",
                "error_file_id",
                "created_at",
                "in_progress_at",
                "expires_at",
                "finalizing_at",
                "completed_at",
                "failed_at",
                "expired_at",
                "cancelling_at",
                "cancelled_at",
                "request_counts",
                "metadata"
            ],
            "fields follow the pinned example order"
        );
        assert_eq!(
            serde_json::from_value::<Batch>(value).unwrap(),
            validating(1)
        );
    }

    #[test]
    fn a_fully_populated_completed_batch_round_trips() {
        let completed = Batch {
            model: Some("gpt-6-astra".to_owned()),
            errors: Some(BatchErrors {
                object: ListObjectType::List,
                data: vec![
                    BatchError {
                        code: "invalid_json".to_owned(),
                        message: "line 3 is not JSON".to_owned(),
                        param: Some("body".to_owned()),
                        line: Some(3),
                    },
                    BatchError {
                        code: "too_many_lines".to_owned(),
                        message: "too many lines".to_owned(),
                        param: None,
                        line: None,
                    },
                ],
            }),
            status: BatchStatus::Completed,
            output_file_id: Some(file(2).parse().unwrap()),
            error_file_id: Some(file(3).parse().unwrap()),
            in_progress_at: Some(1_711_471_538),
            finalizing_at: Some(1_711_493_133),
            completed_at: Some(1_711_493_163),
            failed_at: Some(1),
            expired_at: Some(2),
            cancelling_at: Some(3),
            cancelled_at: Some(4),
            request_counts: BatchRequestCounts {
                total: 100,
                completed: 95,
                failed: 5,
            },
            usage: Some(BatchUsage {
                input_tokens: 1_500,
                input_tokens_details: BatchInputTokensDetails {
                    cached_tokens: 1_024,
                },
                output_tokens: 500,
                output_tokens_details: BatchOutputTokensDetails {
                    reasoning_tokens: 300,
                },
                total_tokens: 2_000,
            }),
            metadata: Some(BTreeMap::from([
                (
                    "batch_description".to_owned(),
                    "Nightly eval job".to_owned(),
                ),
                ("customer_id".to_owned(), "user_123456789".to_owned()),
            ])),
            ..validating(7)
        };
        let value = serde_json::to_value(&completed).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "batch_00000000000000000000000000000007", "object": "batch",
                "endpoint": "/v1/chat/completions", "model": "gpt-6-astra",
                "errors": {"object": "list", "data": [
                    {"code": "invalid_json", "message": "line 3 is not JSON", "param": "body", "line": 3},
                    {"code": "too_many_lines", "message": "too many lines", "param": null, "line": null}
                ]},
                "input_file_id": file(1), "completion_window": "24h", "status": "completed",
                "output_file_id": file(2), "error_file_id": file(3), "created_at": 1_711_471_533,
                "in_progress_at": 1_711_471_538, "expires_at": 1_711_557_933,
                "finalizing_at": 1_711_493_133, "completed_at": 1_711_493_163, "failed_at": 1,
                "expired_at": 2, "cancelling_at": 3, "cancelled_at": 4,
                "request_counts": {"total": 100, "completed": 95, "failed": 5},
                "usage": {"input_tokens": 1500, "input_tokens_details": {"cached_tokens": 1024},
                          "output_tokens": 500, "output_tokens_details": {"reasoning_tokens": 300},
                          "total_tokens": 2000},
                "metadata": {"batch_description": "Nightly eval job", "customer_id": "user_123456789"}
            })
        );
        assert_eq!(serde_json::from_value::<Batch>(value).unwrap(), completed);
    }

    #[test]
    fn batch_parses_the_pinned_spec_examples() {
        let create_example = json!({
            "id": "batch_0123456789abcdef0123456789abcdef", "object": "batch",
            "endpoint": "/v1/chat/completions", "errors": null,
            "input_file_id": "file-0123456789abcdef0123456789abcdef", "completion_window": "24h",
            "status": "validating", "output_file_id": null, "error_file_id": null,
            "created_at": 1_711_471_533, "in_progress_at": null, "expires_at": null,
            "finalizing_at": null, "completed_at": null, "failed_at": null, "expired_at": null,
            "cancelling_at": null, "cancelled_at": null,
            "request_counts": {"total": 0, "completed": 0, "failed": 0},
            "metadata": {"customer_id": "user_123456789", "batch_description": "Nightly eval job"}
        });
        let parsed: Batch = serde_json::from_value(create_example.clone()).unwrap();
        assert_eq!(parsed.status, BatchStatus::Validating);
        assert_eq!(parsed.expires_at, None);
        assert_eq!(serde_json::to_value(&parsed).unwrap(), create_example);

        let minimal = json!({
            "id": "batch_0123456789abcdef0123456789abcdef", "object": "batch",
            "endpoint": "/v1/embeddings", "input_file_id": "file-0123456789abcdef0123456789abcdef",
            "completion_window": "24h", "status": "cancelling", "created_at": 1
        });
        let parsed: Batch = serde_json::from_value(minimal).unwrap();
        assert_eq!(parsed.request_counts, BatchRequestCounts::default());
        assert_eq!(parsed.metadata, None);
        assert_eq!(parsed.errors, None);
        assert_eq!(parsed.status, BatchStatus::Cancelling);

        for (field, value) in [
            ("object", json!("file")),
            ("status", json!("done")),
            ("id", json!("batch_abc123")),
            ("endpoint", json!("v1/embeddings")),
            ("completion_window", json!("1d")),
        ] {
            let mut bad = create_example.clone();
            bad[field] = value;
            assert!(serde_json::from_value::<Batch>(bad).is_err(), "{field}");
        }
    }

    #[test]
    fn list_populated_and_empty() {
        let list = ListBatchesResponse::new(vec![validating(3), validating(2)], true);
        let value = serde_json::to_value(&list).unwrap();
        assert_eq!(value["object"], "list");
        assert_eq!(value["first_id"], id(3).as_str());
        assert_eq!(value["last_id"], id(2).as_str());
        assert_eq!(value["has_more"], true);
        assert_eq!(value["data"].as_array().unwrap().len(), 2);
        assert_eq!(
            serde_json::from_value::<ListBatchesResponse>(value).unwrap(),
            list
        );
        let empty = serde_json::to_value(ListBatchesResponse::new(Vec::new(), false)).unwrap();
        assert_eq!(
            empty,
            json!({"object": "list", "data": [], "has_more": false}),
            "first_id and last_id are optional and omitted for an empty page"
        );
        assert_eq!(
            serde_json::from_value::<ListBatchesResponse>(empty).unwrap(),
            ListBatchesResponse::new(Vec::new(), false)
        );
    }

    #[test]
    fn create_request_accepts_the_spec_shape() {
        let request: CreateBatchRequest = serde_json::from_value(json!({
            "input_file_id": "file-abc123", "endpoint": "/v1/chat/completions",
            "completion_window": "24h", "metadata": {"k": "v"},
            "output_expires_after": {"anchor": "created_at", "seconds": 3600}
        }))
        .unwrap();
        assert_eq!(
            request,
            CreateBatchRequest {
                input_file_id: Some("file-abc123".to_owned()),
                endpoint: Some("/v1/chat/completions".to_owned()),
                completion_window: Some("24h".to_owned()),
                metadata: Some(BTreeMap::from([("k".to_owned(), "v".to_owned())])),
                output_expires_after: Some(BatchFileExpirationAfter {
                    anchor: ExpirationAnchor::CreatedAt,
                    seconds: 3_600
                }),
            }
        );
        let empty: CreateBatchRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(empty, CreateBatchRequest::default());
        let nulls: CreateBatchRequest = serde_json::from_value(json!({
            "input_file_id": null, "endpoint": null, "completion_window": null,
            "metadata": null, "output_expires_after": null
        }))
        .unwrap();
        assert_eq!(nulls, CreateBatchRequest::default());
        let empty_metadata: CreateBatchRequest =
            serde_json::from_value(json!({"metadata": {}})).unwrap();
        assert_eq!(empty_metadata.metadata, Some(BTreeMap::new()));
    }

    #[test]
    fn create_request_rejects_unknown_fields_and_wrong_types() {
        for bad in [
            json!({"bogus_field": true}),
            json!({"output_expires_after": {"anchor": "created_at", "seconds": 3600, "x": 1}}),
            json!({"output_expires_after": {"anchor": "created_at"}}),
            json!({"output_expires_after": {"seconds": 3600}}),
            json!({"output_expires_after": {"anchor": "last_active_at", "seconds": 3600}}),
            json!({"output_expires_after": {"anchor": "created_at", "seconds": 3600.5}}),
            json!({"input_file_id": 5}),
            json!({"metadata": {"k": 1}}),
            json!({"metadata": ["k"]}),
            json!({"completion_window": 24}),
            json!([]),
        ] {
            assert!(
                serde_json::from_value::<CreateBatchRequest>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn list_query_defaults_and_bounds() {
        let query: ListBatchesQuery = serde_json::from_value(json!({})).unwrap();
        assert_eq!(query.effective_limit(), 20);
        assert_eq!(query.after, None);
        for limit in [0, 101] {
            assert!(serde_json::from_value::<ListBatchesQuery>(json!({"limit": limit})).is_err());
        }
        for limit in [1, 100] {
            let query: ListBatchesQuery = serde_json::from_value(json!({"limit": limit})).unwrap();
            assert_eq!(query.effective_limit(), limit);
        }
        assert!(serde_json::from_value::<ListBatchesQuery>(json!({"limit": "abc"})).is_err());
        let paged: ListBatchesQuery =
            serde_json::from_value(json!({"after": "batch_x", "limit": 5})).unwrap();
        assert_eq!(paged.after.as_deref(), Some("batch_x"));
    }

    #[test]
    fn schemas_match_the_pinned_shapes() {
        let batch = serde_json::to_value(Batch::schema()).unwrap();
        let mut required: Vec<String> = serde_json::from_value(batch["required"].clone()).unwrap();
        required.sort();
        assert_eq!(
            required,
            [
                "completion_window",
                "created_at",
                "endpoint",
                "id",
                "input_file_id",
                "object",
                "status"
            ]
        );
        let properties = &batch["properties"];
        assert_eq!(properties["object"]["enum"], json!(["batch"]));
        assert_eq!(
            properties["output_file_id"]["type"],
            json!(["string", "null"])
        );
        assert_eq!(properties["expires_at"]["type"], json!(["integer", "null"]));
        assert_eq!(properties["expires_at"]["format"], "unixtime");
        assert_eq!(properties["created_at"]["format"], "unixtime");
        assert_eq!(properties["model"]["type"], "string");

        let status = serde_json::to_value(BatchStatus::schema()).unwrap();
        assert_eq!(
            status["enum"],
            json!([
                "validating",
                "failed",
                "in_progress",
                "finalizing",
                "completed",
                "expired",
                "cancelling",
                "cancelled"
            ])
        );

        let list = serde_json::to_value(ListBatchesResponse::schema()).unwrap();
        let mut required: Vec<String> = serde_json::from_value(list["required"].clone()).unwrap();
        required.sort();
        assert_eq!(required, ["data", "has_more", "object"]);
        assert_eq!(list["properties"]["first_id"]["type"], "string");

        let create = serde_json::to_value(CreateBatchRequest::schema()).unwrap();
        let mut required: Vec<String> = serde_json::from_value(create["required"].clone()).unwrap();
        required.sort();
        assert_eq!(required, ["completion_window", "endpoint", "input_file_id"]);
        assert_eq!(create["properties"]["input_file_id"]["type"], "string");

        let expiration = serde_json::to_value(BatchFileExpirationAfter::schema()).unwrap();
        assert_eq!(expiration["properties"]["seconds"]["minimum"], 3600);
        assert_eq!(expiration["properties"]["seconds"]["maximum"], 2_592_000);

        let counts = serde_json::to_value(BatchRequestCounts::schema()).unwrap();
        let mut required: Vec<String> = serde_json::from_value(counts["required"].clone()).unwrap();
        required.sort();
        assert_eq!(required, ["completed", "failed", "total"]);

        let error = serde_json::to_value(BatchError::schema()).unwrap();
        assert_eq!(
            error["properties"]["line"]["type"],
            json!(["integer", "null"])
        );

        assert_eq!(
            serde_json::to_value(list_batches_limit_schema()).unwrap(),
            json!({"type": "integer", "default": 20})
        );
    }
}
