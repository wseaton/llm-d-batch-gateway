// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Wire contracts for the OpenAI Files API.
//!
//! Component names match the pinned OpenAI specification. `OpenAIFile.purpose`
//! also accepts `evals`, so an `evals` upload round-trips.

use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use utoipa::{
    ToSchema,
    openapi::{
        Deprecated, RefOr,
        schema::{Object, ObjectBuilder, Schema, SchemaType, Type},
    },
};

use crate::{
    files::model::{FileExpiration, FileId},
    pagination::SortOrder,
};

/// Lowest accepted list `limit`.
pub const MIN_LIST_LIMIT: u32 = 1;

/// Highest accepted list `limit`.
pub const MAX_LIST_LIMIT: u32 = 10_000;

/// List `limit` when the request has none, as in the Go gateway.
pub const DEFAULT_LIST_LIMIT: u32 = 20;

/// A request field that violates the Files contract.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid `{field}`: {reason}")]
pub struct InvalidField {
    /// Offending field name.
    pub field: &'static str,
    /// Why the value was rejected.
    pub reason: String,
}

impl InvalidField {
    /// Build a rejection for one field.
    pub(crate) fn new(field: &'static str, reason: impl Into<String>) -> Self {
        Self {
            field,
            reason: reason.into(),
        }
    }
}

/// Purposes accepted when uploading a file.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub enum UploadPurpose {
    /// Used by the Assistants API.
    #[serde(rename = "assistants")]
    Assistants,
    /// Used by the Batch API.
    #[serde(rename = "batch")]
    Batch,
    /// Used for fine-tuning.
    #[serde(rename = "fine-tune")]
    FineTune,
    /// Used for image inputs.
    #[serde(rename = "vision")]
    Vision,
    /// Flexible file type for any purpose.
    #[serde(rename = "user_data")]
    UserData,
    /// Used for eval data sets.
    #[serde(rename = "evals")]
    Evals,
}

impl UploadPurpose {
    /// Wire value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        FilePurpose::from_upload(self).as_str()
    }
}

impl FromStr for UploadPurpose {
    type Err = InvalidField;

    /// Parse a multipart text field. Matching is exact and case-sensitive.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "assistants" => Ok(Self::Assistants),
            "batch" => Ok(Self::Batch),
            "fine-tune" => Ok(Self::FineTune),
            "vision" => Ok(Self::Vision),
            "user_data" => Ok(Self::UserData),
            "evals" => Ok(Self::Evals),
            other => Err(InvalidField::new(
                "purpose",
                format!("unsupported purpose `{other}`"),
            )),
        }
    }
}

/// Purposes reported on stored files: the upload values plus output purposes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub enum FilePurpose {
    /// Used by the Assistants API.
    #[serde(rename = "assistants")]
    Assistants,
    /// Output of the Assistants API.
    #[serde(rename = "assistants_output")]
    AssistantsOutput,
    /// Used by the Batch API.
    #[serde(rename = "batch")]
    Batch,
    /// Output of the Batch API.
    #[serde(rename = "batch_output")]
    BatchOutput,
    /// Used for fine-tuning.
    #[serde(rename = "fine-tune")]
    FineTune,
    /// Fine-tuning results.
    #[serde(rename = "fine-tune-results")]
    FineTuneResults,
    /// Used for image inputs.
    #[serde(rename = "vision")]
    Vision,
    /// Flexible file type for any purpose.
    #[serde(rename = "user_data")]
    UserData,
    /// Used for eval data sets. Not in the pinned `OpenAIFile.purpose` enum.
    #[serde(rename = "evals")]
    Evals,
}

impl FilePurpose {
    /// Wire value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Assistants => "assistants",
            Self::AssistantsOutput => "assistants_output",
            Self::Batch => "batch",
            Self::BatchOutput => "batch_output",
            Self::FineTune => "fine-tune",
            Self::FineTuneResults => "fine-tune-results",
            Self::Vision => "vision",
            Self::UserData => "user_data",
            Self::Evals => "evals",
        }
    }

    /// The stored purpose of an upload purpose.
    #[must_use]
    pub const fn from_upload(purpose: UploadPurpose) -> Self {
        match purpose {
            UploadPurpose::Assistants => Self::Assistants,
            UploadPurpose::Batch => Self::Batch,
            UploadPurpose::FineTune => Self::FineTune,
            UploadPurpose::Vision => Self::Vision,
            UploadPurpose::UserData => Self::UserData,
            UploadPurpose::Evals => Self::Evals,
        }
    }
}

impl FromStr for FilePurpose {
    type Err = InvalidField;

    /// Parse a stored wire value. Matching is exact and case-sensitive.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "assistants" => Ok(Self::Assistants),
            "assistants_output" => Ok(Self::AssistantsOutput),
            "batch" => Ok(Self::Batch),
            "batch_output" => Ok(Self::BatchOutput),
            "fine-tune" => Ok(Self::FineTune),
            "fine-tune-results" => Ok(Self::FineTuneResults),
            "vision" => Ok(Self::Vision),
            "user_data" => Ok(Self::UserData),
            "evals" => Ok(Self::Evals),
            other => Err(InvalidField::new(
                "purpose",
                format!("unsupported purpose `{other}`"),
            )),
        }
    }
}

impl From<UploadPurpose> for FilePurpose {
    fn from(purpose: UploadPurpose) -> Self {
        Self::from_upload(purpose)
    }
}

/// Deprecated file processing status.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileStatus {
    /// The file was uploaded.
    Uploaded,
    /// The file was processed.
    Processed,
    /// Processing failed.
    Error,
}

/// The constant `"file"` object discriminator.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileObjectType {
    /// `"file"`.
    File,
}

/// The constant `"list"` object discriminator.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ListObjectType {
    /// `"list"`.
    List,
}

/// Anchor an expiration is measured from.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExpirationAnchor {
    /// Measured from the file's creation time.
    CreatedAt,
}

/// A stored file as returned on the wire.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
#[schema(as = OpenAIFile)]
pub struct OpenAiFile {
    /// File identifier.
    #[schema(value_type = String)]
    pub id: FileId,
    /// Object type, always `file`.
    #[schema(schema_with = file_object_schema)]
    pub object: FileObjectType,
    /// Size in bytes.
    #[schema(schema_with = file_bytes_schema)]
    pub bytes: u64,
    /// Creation timestamp in seconds since the Unix epoch.
    #[schema(format = "unixtime")]
    pub created_at: i64,
    /// Expiration timestamp in seconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(format = "unixtime", nullable = false)]
    pub expires_at: Option<i64>,
    /// Original file name.
    pub filename: String,
    /// Declared purpose.
    pub purpose: FilePurpose,
    /// Deprecated processing status; still required by the pinned contract.
    #[schema(schema_with = file_status_schema)]
    pub status: FileStatus,
    /// Deprecated status detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(deprecated, nullable = false)]
    pub status_details: Option<String>,
}

/// One page of files.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct ListFilesResponse {
    /// Always `list`.
    #[schema(value_type = String)]
    pub object: ListObjectType,
    /// Files in this page.
    pub data: Vec<OpenAiFile>,
    /// First file ID, or the empty string when the page is empty.
    pub first_id: String,
    /// Last file ID, or the empty string when the page is empty.
    pub last_id: String,
    /// Whether more files follow this page.
    pub has_more: bool,
}

impl ListFilesResponse {
    /// Build a page, deriving `first_id` and `last_id` from `data`. The pinned
    /// schema requires both as strings, so an empty page reports `""`.
    #[must_use]
    pub fn new(data: Vec<OpenAiFile>, has_more: bool) -> Self {
        let first_id = data
            .first()
            .map(|file| file.id.to_string())
            .unwrap_or_default();
        let last_id = data
            .last()
            .map(|file| file.id.to_string())
            .unwrap_or_default();
        Self {
            object: ListObjectType::List,
            data,
            first_id,
            last_id,
            has_more,
        }
    }
}

/// Result of deleting a file.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct DeleteFileResponse {
    /// Deleted file identifier.
    #[schema(value_type = String)]
    pub id: FileId,
    /// Object type, always `file`.
    #[schema(schema_with = file_object_schema)]
    pub object: FileObjectType,
    /// Whether the file was deleted.
    pub deleted: bool,
}

impl DeleteFileResponse {
    /// Report a successful deletion of `id`.
    #[must_use]
    pub const fn deleted(id: FileId) -> Self {
        Self {
            id,
            object: FileObjectType::File,
            deleted: true,
        }
    }
}

/// Raw file bytes returned by `downloadFile` as `application/octet-stream`.
#[derive(ToSchema)]
#[schema(value_type = String, format = Binary)]
pub struct FileContent(pub Vec<u8>);

/// Expiration policy for an uploaded file.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ToSchema)]
pub struct FileExpirationAfter {
    /// Anchor timestamp, always `created_at`.
    pub anchor: ExpirationAnchor,
    /// Seconds after the anchor; 3600 to 2592000.
    #[schema(value_type = i64, format = Int64, minimum = 3600, maximum = 2_592_000)]
    pub seconds: FileExpiration,
}

impl FileExpirationAfter {
    /// Build from the multipart form fields `expires_after[anchor]` and
    /// `expires_after[seconds]`, which SDKs send instead of JSON.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidField`] for an unknown anchor, a non-integer, or an
    /// out-of-range `seconds`.
    pub fn from_form_fields(anchor: &str, seconds: &str) -> Result<Self, InvalidField> {
        if anchor != "created_at" {
            return Err(InvalidField::new(
                "expires_after[anchor]",
                format!("unsupported anchor `{anchor}`"),
            ));
        }
        let seconds = seconds.parse::<u32>().map_err(|err| {
            InvalidField::new(
                "expires_after[seconds]",
                format!("must be an integer ({err})"),
            )
        })?;
        Ok(Self {
            anchor: ExpirationAnchor::CreatedAt,
            seconds: FileExpiration::try_from(seconds)?,
        })
    }
}

/// Multipart body of `createFile`. Schema only: the form is parsed
/// incrementally rather than deserialized.
#[derive(ToSchema)]
pub struct CreateFileRequest {
    /// The file to upload.
    #[schema(value_type = String, format = Binary)]
    pub file: Vec<u8>,
    /// Intended purpose.
    pub purpose: UploadPurpose,
    /// Optional expiration policy.
    #[schema(nullable = false)]
    pub expires_after: Option<FileExpirationAfter>,
}

/// Query parameters of `listFiles`.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
pub struct ListFilesQuery {
    /// Only return files with this purpose; a plain string in the pinned spec.
    pub purpose: Option<String>,
    /// Page size, 1..=10000; defaults to 10000.
    #[serde(default, deserialize_with = "deserialize_limit")]
    pub limit: Option<u32>,
    /// Sort order by creation time.
    #[serde(default)]
    pub order: SortOrder,
    /// Cursor: the file ID to list after.
    pub after: Option<String>,
}

impl ListFilesQuery {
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

/// The `listFiles` `limit` query schema: integer, default
/// [`DEFAULT_LIST_LIMIT`].
#[must_use]
pub fn list_files_limit_schema() -> RefOr<Schema> {
    RefOr::T(Schema::Object(
        ObjectBuilder::new()
            .schema_type(Type::Integer)
            .default(Some(Value::from(DEFAULT_LIST_LIMIT)))
            .build(),
    ))
}

/// The `listFiles` `order` query schema: `asc` or `desc`, default `desc`.
#[must_use]
pub fn list_files_order_schema() -> RefOr<Schema> {
    RefOr::T(Schema::Object(
        ObjectBuilder::new()
            .schema_type(Type::String)
            .enum_values(Some(["asc", "desc"]))
            .default(Some(Value::from("desc")))
            .build(),
    ))
}

/// Inline deprecated `status` schema.
fn file_status_schema() -> Object {
    ObjectBuilder::new()
        .schema_type(Type::String)
        .enum_values(Some(["uploaded", "processed", "error"]))
        .deprecated(Some(Deprecated::True))
        .build()
}

/// The pinned `["integer", "null"]` schema for `bytes`.
fn file_bytes_schema() -> Object {
    ObjectBuilder::new()
        .schema_type(SchemaType::from_iter([Type::Integer, Type::Null]))
        .build()
}

/// Fixed `"file"` discriminator schema.
fn file_object_schema() -> Object {
    ObjectBuilder::new()
        .schema_type(Type::String)
        .enum_values(Some(["file"]))
        .build()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use utoipa::PartialSchema;

    use crate::{
        files::{
            contracts::{
                DeleteFileResponse, FileExpirationAfter, FileObjectType, FilePurpose, FileStatus,
                ListFilesQuery, ListFilesResponse, OpenAiFile, UploadPurpose,
                list_files_limit_schema, list_files_order_schema,
            },
            model::FileId,
        },
        pagination::SortOrder,
    };

    fn id(n: u8) -> FileId {
        format!("file-{n:032x}").parse().unwrap()
    }

    fn file(n: u8) -> OpenAiFile {
        OpenAiFile {
            id: id(n),
            object: FileObjectType::File,
            bytes: 3,
            created_at: 1_700_000_000,
            expires_at: None,
            filename: "a.txt".to_owned(),
            purpose: FilePurpose::UserData,
            status: FileStatus::Processed,
            status_details: None,
        }
    }

    #[test]
    fn file_full_golden_round_trips() {
        let full = OpenAiFile {
            expires_at: Some(1_700_003_600),
            status_details: Some("detail".to_owned()),
            ..file(1)
        };
        let value = serde_json::to_value(&full).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "file-00000000000000000000000000000001", "object": "file", "bytes": 3,
                "created_at": 1_700_000_000, "expires_at": 1_700_003_600, "filename": "a.txt",
                "purpose": "user_data", "status": "processed", "status_details": "detail"
            })
        );
        assert_eq!(serde_json::from_value::<OpenAiFile>(value).unwrap(), full);
    }

    #[test]
    fn file_minimal_omits_optionals_but_keeps_status() {
        let value = serde_json::to_value(file(1)).unwrap();
        let object = value.as_object().unwrap();
        assert!(!object.contains_key("expires_at"));
        assert!(!object.contains_key("status_details"));
        assert_eq!(object["status"], "processed");
        assert_eq!(object["object"], "file");
        assert_eq!(
            serde_json::from_value::<OpenAiFile>(value).unwrap(),
            file(1)
        );
    }

    #[test]
    fn file_parses_the_pinned_spec_example() {
        let example = json!({
            "id": "file-0123456789abcdef0123456789abcdef", "object": "file", "bytes": 120_000,
            "created_at": 1_677_610_602, "expires_at": 1_680_202_602,
            "filename": "salesOverview.pdf", "purpose": "assistants", "status": "processed"
        });
        let parsed: OpenAiFile = serde_json::from_value(example.clone()).unwrap();
        assert_eq!(parsed.purpose, FilePurpose::Assistants);
        assert_eq!(serde_json::to_value(parsed).unwrap(), example);
    }

    #[test]
    fn list_populated_derives_first_and_last_ids() {
        let list = ListFilesResponse::new(vec![file(1), file(2), file(3)], true);
        let value = serde_json::to_value(&list).unwrap();
        assert_eq!(value["object"], "list");
        assert_eq!(value["first_id"], "file-00000000000000000000000000000001");
        assert_eq!(value["last_id"], "file-00000000000000000000000000000003");
        assert_eq!(value["has_more"], true);
        assert_eq!(value["data"].as_array().unwrap().len(), 3);
        assert_eq!(
            serde_json::from_value::<ListFilesResponse>(value).unwrap(),
            list
        );
    }

    #[test]
    fn list_empty_keeps_id_keys_as_empty_strings() {
        let value = serde_json::to_value(ListFilesResponse::new(Vec::new(), false)).unwrap();
        assert_eq!(
            value,
            json!({"object": "list", "data": [], "first_id": "", "last_id": "", "has_more": false})
        );
    }

    #[test]
    fn delete_golden() {
        let value = serde_json::to_value(DeleteFileResponse::deleted(id(1))).unwrap();
        assert_eq!(
            value,
            json!({"id": "file-00000000000000000000000000000001", "object": "file", "deleted": true})
        );
        assert_eq!(
            serde_json::from_value::<DeleteFileResponse>(value).unwrap(),
            DeleteFileResponse::deleted(id(1))
        );
    }

    #[test]
    fn upload_purpose_accepts_every_value_and_rejects_others() {
        for value in [
            "assistants",
            "batch",
            "fine-tune",
            "vision",
            "user_data",
            "evals",
        ] {
            let parsed = value.parse::<UploadPurpose>().unwrap();
            assert_eq!(parsed.as_str(), value);
            assert_eq!(
                serde_json::from_value::<UploadPurpose>(json!(value)).unwrap(),
                parsed
            );
            assert_eq!(serde_json::to_value(parsed).unwrap(), value);
            assert_eq!(FilePurpose::from(parsed).as_str(), value);
        }
        for value in [
            "",
            "unknown",
            "Assistants",
            "USER_DATA",
            "assistants_output",
            "batch_output",
        ] {
            assert!(
                value.parse::<UploadPurpose>().is_err(),
                "{value} must be rejected"
            );
            assert!(serde_json::from_value::<UploadPurpose>(json!(value)).is_err());
        }
        assert_eq!(
            "nope".parse::<UploadPurpose>().unwrap_err().field,
            "purpose"
        );
    }

    #[test]
    fn file_purpose_round_trips_every_value() {
        for value in [
            "assistants",
            "assistants_output",
            "batch",
            "batch_output",
            "fine-tune",
            "fine-tune-results",
            "vision",
            "user_data",
            "evals",
        ] {
            let parsed = value.parse::<FilePurpose>().unwrap();
            assert_eq!(parsed.as_str(), value);
            assert_eq!(serde_json::to_value(parsed).unwrap(), value);
            assert_eq!(
                serde_json::from_value::<FilePurpose>(json!(value)).unwrap(),
                parsed
            );
        }
        assert!("Batch".parse::<FilePurpose>().is_err());
    }

    #[test]
    fn expiration_form_fields() {
        for (seconds, ok) in [
            (3_599, false),
            (3_600, true),
            (2_592_000, true),
            (2_592_001, false),
        ] {
            let result = FileExpirationAfter::from_form_fields("created_at", &seconds.to_string());
            assert_eq!(result.is_ok(), ok, "{seconds}");
        }
        let anchor = FileExpirationAfter::from_form_fields("updated_at", "3600").unwrap_err();
        assert_eq!(anchor.field, "expires_after[anchor]");
        for bad in ["abc", "", "-1", "3600.5"] {
            let err = FileExpirationAfter::from_form_fields("created_at", bad).unwrap_err();
            assert_eq!(err.field, "expires_after[seconds]", "{bad}");
        }
        let ok = FileExpirationAfter::from_form_fields("created_at", "7200").unwrap();
        assert_eq!(ok.seconds.seconds(), 7_200);
        assert_eq!(
            serde_json::to_value(ok).unwrap(),
            json!({"anchor": "created_at", "seconds": 7200})
        );
    }

    #[test]
    fn expiration_json_is_validated() {
        let ok: FileExpirationAfter =
            serde_json::from_value(json!({"anchor": "created_at", "seconds": 3600})).unwrap();
        assert_eq!(ok.seconds.seconds(), 3_600);
        for bad in [
            json!({"anchor": "created_at", "seconds": 60}),
            json!({"anchor": "created_at", "seconds": 2_592_001}),
            json!({"anchor": "updated_at", "seconds": 3600}),
            json!({"anchor": "created_at"}),
        ] {
            assert!(
                serde_json::from_value::<FileExpirationAfter>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn list_query_defaults() {
        let query: ListFilesQuery = serde_json::from_value(json!({})).unwrap();
        assert_eq!(query.effective_limit(), 20);
        assert_eq!(query.order, SortOrder::Desc);
        assert!(query.purpose.is_none() && query.after.is_none());
    }

    #[test]
    fn list_query_limit_and_order_validation() {
        for limit in [0, 10_001] {
            assert!(serde_json::from_value::<ListFilesQuery>(json!({"limit": limit})).is_err());
        }
        for limit in [1, 10_000] {
            let query: ListFilesQuery = serde_json::from_value(json!({"limit": limit})).unwrap();
            assert_eq!(query.effective_limit(), limit);
        }
        assert!(serde_json::from_value::<ListFilesQuery>(json!({"order": "sideways"})).is_err());
        let asc: ListFilesQuery =
            serde_json::from_value(json!({"order": "asc", "purpose": "batch", "after": "x"}))
                .unwrap();
        assert_eq!(asc.order, SortOrder::Asc);
        assert_eq!(asc.purpose.as_deref(), Some("batch"));
        assert_eq!(asc.after.as_deref(), Some("x"));
    }

    #[test]
    fn schemas_match_the_pinned_shapes() {
        let file = serde_json::to_value(OpenAiFile::schema()).unwrap();
        assert_eq!(
            file["properties"]["bytes"]["type"],
            json!(["integer", "null"])
        );
        assert_eq!(file["properties"]["object"]["enum"], json!(["file"]));
        assert_eq!(file["properties"]["status"]["deprecated"], true);
        let required = file["required"].as_array().unwrap();
        for field in [
            "id",
            "object",
            "bytes",
            "created_at",
            "filename",
            "purpose",
            "status",
        ] {
            assert!(required.contains(&json!(field)), "{field}");
        }
        assert!(!required.contains(&json!("expires_at")));
        let limit = serde_json::to_value(list_files_limit_schema()).unwrap();
        assert_eq!(limit, json!({"type": "integer", "default": 20}));
        let order = serde_json::to_value(list_files_order_schema()).unwrap();
        assert_eq!(order["enum"], json!(["asc", "desc"]));
        assert_eq!(order["default"], "desc");
    }
}
