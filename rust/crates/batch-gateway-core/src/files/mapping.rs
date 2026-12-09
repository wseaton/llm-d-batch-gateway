// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Conversions between the Files domain model and the wire contract,
//! including the HTTP rendering of service errors.

use crate::{
    error::{ErrorResponse, ErrorType, HttpError},
    files::{
        catalog::{BackendFailure, CatalogBackendError, CatalogError},
        contracts::{FileObjectType, FileStatus, ListFilesQuery, ListFilesResponse, OpenAiFile},
        model::{FileId, FileInfo, FileListQuery, FilePage},
        service::FileServiceError,
    },
};

impl From<FileInfo> for OpenAiFile {
    fn from(info: FileInfo) -> Self {
        Self {
            id: info.id,
            object: FileObjectType::File,
            bytes: info.bytes,
            created_at: info.created_at,
            expires_at: info.expires_at,
            filename: info.filename,
            purpose: info.purpose,
            status: FileStatus::Processed,
            status_details: None,
        }
    }
}

impl From<FilePage> for ListFilesResponse {
    fn from(page: FilePage) -> Self {
        Self::new(
            page.data.into_iter().map(OpenAiFile::from).collect(),
            page.has_more,
        )
    }
}

impl TryFrom<ListFilesQuery> for FileListQuery {
    type Error = FileServiceError;

    /// A malformed `after` cursor can name no file, so it maps to
    /// [`FileServiceError::CursorNotFound`] like an unknown one.
    fn try_from(query: ListFilesQuery) -> Result<Self, Self::Error> {
        let limit = query.effective_limit();
        let after = query
            .after
            .map(|after| after.parse::<FileId>())
            .transpose()
            .map_err(|_malformed| FileServiceError::CursorNotFound)?;
        Ok(Self {
            purpose: query.purpose,
            limit,
            order: query.order,
            after,
        })
    }
}

impl FileServiceError {
    /// The HTTP status and OpenAI error envelope for this failure. `file_id`
    /// is the requested file of a retrieve, download or delete.
    #[must_use]
    pub fn to_http_error(&self, file_id: Option<&str>) -> HttpError {
        let (status, message, error_type, param) = match self {
            Self::NotFound => (
                404,
                file_id.map_or_else(
                    || "No such File object.".to_owned(),
                    |id| format!("No such File object: {id}"),
                ),
                ErrorType::InvalidRequestError,
                Some("id"),
            ),
            Self::CursorNotFound => (
                404,
                "No such File object for the 'after' cursor.".to_owned(),
                ErrorType::InvalidRequestError,
                Some("after"),
            ),
            Self::InvalidField(field) => (
                400,
                field.to_string(),
                ErrorType::InvalidRequestError,
                Some(field.field),
            ),
            Self::UploadTooLarge => (
                400,
                "File exceeds the maximum upload size.".to_owned(),
                ErrorType::InvalidRequestError,
                Some("file"),
            ),
            Self::QuotaExceeded => (
                400,
                "File storage limit exceeded.".to_owned(),
                ErrorType::InvalidRequestError,
                Some("file"),
            ),
            Self::UploadTimedOut => (
                408,
                "The upload did not complete in time.".to_owned(),
                ErrorType::InvalidRequestError,
                Some("file"),
            ),
            Self::Catalog(CatalogError::Backend(CatalogBackendError {
                failure: BackendFailure::Unavailable,
                ..
            })) => (
                503,
                "The service is temporarily unavailable.".to_owned(),
                ErrorType::ServerError,
                None,
            ),
            Self::SessionClosed
            | Self::IdGeneration(_)
            | Self::Content(_)
            | Self::Catalog(_)
            | Self::Store(_) => (
                500,
                "Internal server error.".to_owned(),
                ErrorType::ServerError,
                None,
            ),
        };
        HttpError {
            status,
            body: ErrorResponse::new(message, error_type, None, param),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::{
        error::ErrorType,
        files::{
            catalog::{BackendFailure, CatalogBackendError, CatalogError},
            contracts::{FilePurpose, InvalidField, ListFilesQuery, ListFilesResponse, OpenAiFile},
            model::{FileId, FileInfo, FileListQuery},
            service::FileServiceError,
            store::FileStoreError,
        },
        pagination::{Page, SortOrder},
    };

    fn id(n: u8) -> FileId {
        format!("file-{n:032x}").parse().unwrap()
    }

    fn info(n: u8, expires_at: Option<i64>) -> FileInfo {
        FileInfo {
            id: id(n),
            bytes: 7,
            created_at: 100,
            expires_at,
            filename: "in.jsonl".to_owned(),
            purpose: FilePurpose::Batch,
        }
    }

    #[test]
    fn file_info_maps_to_a_processed_wire_file() {
        let wire = OpenAiFile::from(info(1, Some(3_700)));
        assert_eq!(
            serde_json::to_value(wire).unwrap(),
            json!({"id": "file-00000000000000000000000000000001", "object": "file", "bytes": 7,
                   "created_at": 100, "expires_at": 3700, "filename": "in.jsonl",
                   "purpose": "batch", "status": "processed"})
        );
        let unexpiring = serde_json::to_value(OpenAiFile::from(info(1, None))).unwrap();
        assert!(unexpiring.get("expires_at").is_none());
    }

    #[test]
    fn page_maps_to_a_list_with_boundary_ids() {
        let page = Page {
            data: vec![info(1, None), info(2, None)],
            has_more: true,
        };
        let list = ListFilesResponse::from(page);
        assert_eq!(list.first_id, id(1).to_string());
        assert_eq!(list.last_id, id(2).to_string());
        assert!(list.has_more);
        assert_eq!(list.data.len(), 2);
    }

    #[test]
    fn list_query_maps_defaults_and_cursor() {
        let query = FileListQuery::try_from(ListFilesQuery::default()).unwrap();
        assert_eq!(
            query,
            FileListQuery {
                purpose: None,
                limit: 10_000,
                order: SortOrder::Desc,
                after: None
            }
        );
        let paged = FileListQuery::try_from(ListFilesQuery {
            purpose: Some("batch".to_owned()),
            limit: Some(5),
            order: SortOrder::Asc,
            after: Some(id(3).to_string()),
        })
        .unwrap();
        assert_eq!(paged.after, Some(id(3)));
        assert_eq!(paged.limit, 5);
        assert_eq!(paged.purpose.as_deref(), Some("batch"));
        assert!(matches!(
            FileListQuery::try_from(ListFilesQuery {
                after: Some("file_bogus".to_owned()),
                ..ListFilesQuery::default()
            }),
            Err(FileServiceError::CursorNotFound)
        ));
    }

    #[test]
    fn service_errors_render_as_openai_envelopes() {
        let not_found = FileServiceError::NotFound.to_http_error(Some("file-x"));
        assert_eq!(not_found.status, 404);
        assert_eq!(
            serde_json::to_value(&not_found.body).unwrap(),
            json!({"error": {"code": null, "message": "No such File object: file-x",
                             "param": "id", "type": "invalid_request_error"}})
        );
        let cursor = FileServiceError::CursorNotFound.to_http_error(None);
        assert_eq!(
            (cursor.status, cursor.body.error.param.as_deref()),
            (404, Some("after"))
        );
        let invalid =
            FileServiceError::InvalidField(InvalidField::new("purpose", "bad")).to_http_error(None);
        assert_eq!(invalid.status, 400);
        assert_eq!(invalid.body.error.param.as_deref(), Some("purpose"));
        assert_eq!(
            invalid.body.error.error_type,
            ErrorType::InvalidRequestError
        );
        for error in [
            FileServiceError::UploadTooLarge,
            FileServiceError::QuotaExceeded,
        ] {
            assert_eq!(error.to_http_error(None).status, 400, "{error}");
        }
        let timed_out = FileServiceError::UploadTimedOut.to_http_error(None);
        assert_eq!(
            (timed_out.status, timed_out.body.error.error_type),
            (408, ErrorType::InvalidRequestError)
        );
        let unavailable = FileServiceError::Catalog(CatalogError::Backend(
            CatalogBackendError::new(BackendFailure::Unavailable, "pool timed out"),
        ))
        .to_http_error(None);
        assert_eq!(unavailable.status, 503);
        assert_eq!(unavailable.body.error.error_type, ErrorType::ServerError);
        assert!(!unavailable.body.error.message.contains("pool"));
        for error in [
            FileServiceError::SessionClosed,
            FileServiceError::Content(std::io::Error::other("x")),
            FileServiceError::Store(FileStoreError::InvalidKey),
            FileServiceError::Store(FileStoreError::NotFound),
            FileServiceError::Catalog(CatalogError::Conflict),
            FileServiceError::Catalog(CatalogError::Backend(CatalogBackendError::new(
                BackendFailure::Retryable,
                "rolled back",
            ))),
            FileServiceError::Catalog(CatalogError::Backend(CatalogBackendError::new(
                BackendFailure::NonRetryable,
                "broken",
            ))),
        ] {
            let rendered = error.to_http_error(Some("file-x"));
            assert_eq!(rendered.status, 500, "{error}");
            assert_eq!(rendered.body.error.error_type, ErrorType::ServerError);
            assert_eq!(rendered.body.error.message, "Internal server error.");
        }
    }

    #[test]
    fn catalog_errors_map_to_service_errors() {
        assert!(matches!(
            FileServiceError::from(CatalogError::InvalidCursor),
            FileServiceError::CursorNotFound
        ));
        assert!(matches!(
            FileServiceError::from(CatalogError::Conflict),
            FileServiceError::Catalog(CatalogError::Conflict)
        ));
    }
}
