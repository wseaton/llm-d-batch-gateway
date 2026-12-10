//! The nine operations over the Files and Batch services, each returning a
//! complete [`ApiResponse`].

use std::{fmt::Write as _, time::Duration};

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _};
use tokio::time::{Instant, timeout_at};

use crate::{
    api::{
        body::parse_json_body,
        query::{decode_path_segment, parse_list_query},
        response::{ApiBody, ApiResponse, BINARY_CONTENT_TYPE, ResponseHeader, invalid_request},
        routes::Operation,
        upload::{
            FormError, FormPart, FormSource, MAX_TEXT_FIELD_BYTES, UploadField, UploadForm,
            invalid_text,
        },
    },
    batches::{
        contracts::{Batch, CreateBatchRequest, ListBatchesQuery, ListBatchesResponse},
        headers::{AllowlistError, HeaderAllowlist, PassThroughHeaders},
        model::{BatchId, BatchListQuery},
        service::{BatchService, BatchServiceError},
    },
    error::HttpError,
    files::{
        contracts::{DeleteFileResponse, ListFilesQuery, ListFilesResponse, OpenAiFile},
        model::{FileExpiration, FileId, FileInfo, FileListQuery, FileStream},
        service::{FileDownload, FileService, FileServiceError, FileUploadSession},
    },
    owner::StateOwner,
    trace_context::TraceContext,
};

/// Query parameters `listFiles` reads.
const LIST_FILES_PARAMETERS: &[&str] = &["purpose", "limit", "order", "after"];

/// Query parameters `listBatches` reads.
const LIST_BATCHES_PARAMETERS: &[&str] = &["after", "limit"];

/// Request-level settings of [`Api`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApiSettings {
    /// Request headers captured at batch creation and forwarded on every
    /// request dispatched for the batch. Matched case-insensitively.
    pub pass_through_headers: Vec<String>,
    /// Expiration of uploads that do not send `expires_after`. When `None`,
    /// the Files service default applies (thirty days for `batch` uploads,
    /// none otherwise).
    pub default_file_expiration: Option<FileExpiration>,
    /// Deadline for reading a whole upload form, from the first part.
    pub upload_timeout: Duration,
}

/// Invalid [`ApiSettings`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ApiSettingsError {
    /// A pass-through header name is empty, not an RFC 9110 token, or
    /// reserved.
    #[error(transparent)]
    PassThroughHeader(AllowlistError),
    /// The upload deadline must allow time for the upload to run.
    #[error("upload_timeout must be greater than zero")]
    ZeroUploadTimeout,
}

/// The HTTP semantics of the Files and Batch operations over the Files
/// service `F` and the Batch service `B`.
#[derive(Debug)]
pub struct Api<F, B> {
    /// Files service.
    files: F,
    /// Batch service.
    batches: B,
    /// Headers captured at batch creation.
    pass_through_headers: HeaderAllowlist,
    /// Expiration of uploads without `expires_after`.
    default_file_expiration: Option<FileExpiration>,
    /// Deadline for reading a whole upload form.
    upload_timeout: Duration,
}

impl<F: FileService, B: BatchService> Api<F, B> {
    /// Serve the operations over `files` and `batches`.
    ///
    /// # Errors
    ///
    /// Returns [`ApiSettingsError`] for an invalid or reserved header name or
    /// a zero upload timeout.
    pub fn new(files: F, batches: B, settings: ApiSettings) -> Result<Self, ApiSettingsError> {
        if settings.upload_timeout.is_zero() {
            return Err(ApiSettingsError::ZeroUploadTimeout);
        }
        let pass_through_headers = HeaderAllowlist::new(&settings.pass_through_headers)
            .map_err(ApiSettingsError::PassThroughHeader)?;
        Ok(Self {
            files,
            batches,
            pass_through_headers,
            default_file_expiration: settings.default_file_expiration,
            upload_timeout: settings.upload_timeout,
        })
    }

    /// `GET /v1/files`: list the tenant's files.
    pub async fn list_files(&self, owner: &StateOwner, query: Option<&str>) -> ApiResponse {
        let result = async {
            let query: ListFilesQuery = parse_list_query(query, LIST_FILES_PARAMETERS)?;
            let query =
                FileListQuery::try_from(query).map_err(file_failure(Operation::ListFiles, None))?;
            self.files
                .list(owner, &query)
                .await
                .map_err(file_failure(Operation::ListFiles, None))
        }
        .await;
        respond(result.map(ListFilesResponse::from))
    }

    /// `POST /v1/files`: stream a multipart upload into a new file.
    /// `size_hint` is the request `Content-Length`, when known. The upload
    /// session starts with the file part and is aborted on any failure,
    /// including a body read failure when the client goes away.
    pub async fn create_file<S: FormSource>(
        &self,
        owner: &StateOwner,
        size_hint: Option<u64>,
        mut form: S,
    ) -> ApiResponse {
        let Some(deadline) = Instant::now().checked_add(self.upload_timeout) else {
            return ApiResponse::internal_error();
        };
        let mut upload = Upload {
            files: &self.files,
            owner,
            size_hint,
            deadline,
            form: UploadForm::default(),
            session: None,
        };
        let result = match upload.read(&mut form).await {
            Ok(()) => upload.complete(self.default_file_expiration).await,
            Err(error) => {
                upload.abort().await;
                Err(error)
            }
        };
        respond(result.map(OpenAiFile::from))
    }

    /// `GET /v1/files/{file_id}`: a file's metadata.
    pub async fn retrieve_file(&self, owner: &StateOwner, raw_id: &str) -> ApiResponse {
        let result = async {
            let (id, decoded) = file_id(raw_id)?;
            self.files
                .retrieve(owner, &id)
                .await
                .map_err(file_failure(Operation::RetrieveFile, Some(&decoded)))
        }
        .await;
        respond(result.map(OpenAiFile::from))
    }

    /// `DELETE /v1/files/{file_id}`: hide a file and schedule its removal.
    pub async fn delete_file(&self, owner: &StateOwner, raw_id: &str) -> ApiResponse {
        let result = async {
            let (id, decoded) = file_id(raw_id)?;
            self.files
                .delete(owner, &id)
                .await
                .map_err(file_failure(Operation::DeleteFile, Some(&decoded)))?;
            Ok(DeleteFileResponse::deleted(id))
        }
        .await;
        respond(result)
    }

    /// `GET /v1/files/{file_id}/content`: stream a file's bytes with
    /// `Content-Type`, `Content-Length` and `Content-Disposition`.
    pub async fn download_file(&self, owner: &StateOwner, raw_id: &str) -> ApiResponse {
        let result = async {
            let (id, decoded) = file_id(raw_id)?;
            self.files
                .content(owner, &id)
                .await
                .map_err(file_failure(Operation::DownloadFile, Some(&decoded)))
        }
        .await;
        match result {
            Ok(FileDownload { info, content }) => ApiResponse {
                status: 200,
                headers: vec![
                    (ResponseHeader::ContentType, BINARY_CONTENT_TYPE.to_owned()),
                    (ResponseHeader::ContentLength, info.bytes.to_string()),
                    (
                        ResponseHeader::ContentDisposition,
                        content_disposition(&info.filename),
                    ),
                ],
                body: ApiBody::File(logged_download(info.id, content)),
            },
            Err(error) => ApiResponse::error(error),
        }
    }

    /// `POST /v1/batches`: validate and record a batch. `headers` are the
    /// request headers as `(name, value)` pairs; the configured pass-through
    /// headers among them are captured with the batch. `trace` is the trace
    /// context of the request the adapter serves, stored with the batch as
    /// the parent of its processing.
    pub async fn create_batch(
        &self,
        owner: &StateOwner,
        body: &[u8],
        headers: &[(&str, &[u8])],
        trace: Option<TraceContext>,
    ) -> ApiResponse {
        let result = async {
            let request: CreateBatchRequest = parse_json_body(body)?;
            let pass_through = self.pass_through(headers)?;
            self.batches
                .create(owner, request, pass_through, trace)
                .await
                .map_err(batch_failure(Operation::CreateBatch, None))
        }
        .await;
        respond(result.map(Batch::from))
    }

    /// `GET /v1/batches`: list the tenant's batches newest first.
    pub async fn list_batches(&self, owner: &StateOwner, query: Option<&str>) -> ApiResponse {
        let result = async {
            let query: ListBatchesQuery = parse_list_query(query, LIST_BATCHES_PARAMETERS)?;
            let query = BatchListQuery::try_from(query)
                .map_err(batch_failure(Operation::ListBatches, None))?;
            self.batches
                .list(owner, &query)
                .await
                .map_err(batch_failure(Operation::ListBatches, None))
        }
        .await;
        respond(result.map(ListBatchesResponse::from))
    }

    /// `GET /v1/batches/{batch_id}`: a batch.
    pub async fn retrieve_batch(&self, owner: &StateOwner, raw_id: &str) -> ApiResponse {
        let result = async {
            let (id, decoded) = batch_id(raw_id)?;
            self.batches
                .retrieve(owner, &id)
                .await
                .map_err(batch_failure(Operation::RetrieveBatch, Some(&decoded)))
        }
        .await;
        respond(result.map(Batch::from))
    }

    /// `POST /v1/batches/{batch_id}/cancel`: request cancellation.
    pub async fn cancel_batch(&self, owner: &StateOwner, raw_id: &str) -> ApiResponse {
        let result = async {
            let (id, decoded) = batch_id(raw_id)?;
            self.batches
                .cancel(owner, &id)
                .await
                .map_err(batch_failure(Operation::CancelBatch, Some(&decoded)))
        }
        .await;
        respond(result.map(Batch::from))
    }

    /// Capture the configured pass-through headers. A repeated header keeps
    /// its last value.
    fn pass_through(&self, headers: &[(&str, &[u8])]) -> Result<PassThroughHeaders, HttpError> {
        let mut captured = PassThroughHeaders::default();
        for (name, value) in headers {
            if !self.pass_through_headers.allows(name) {
                continue;
            }
            let invalid =
                || invalid_request(400, format!("Invalid value for header '{name}'."), None);
            let value = std::str::from_utf8(value).map_err(|_not_utf8| invalid())?;
            captured.insert(name, value).map_err(|_invalid| invalid())?;
        }
        Ok(captured)
    }
}

/// An upload in progress: the form seen so far and the session once the
/// file part has started.
struct Upload<'a> {
    /// Files service starting the session.
    files: &'a dyn FileService,
    /// Owner of the new file.
    owner: &'a StateOwner,
    /// Upper bound on the file size.
    size_hint: Option<u64>,
    /// Deadline for reading the whole form.
    deadline: Instant,
    /// Fields seen so far.
    form: UploadForm,
    /// The session, from the start of the file part until it closes.
    session: Option<Box<dyn FileUploadSession + 'a>>,
}

impl Upload<'_> {
    /// Read every part of `source`, streaming the file part into a session.
    async fn read<S: FormSource>(&mut self, source: &mut S) -> Result<(), HttpError> {
        loop {
            let next = timeout_at(self.deadline, source.next_part()).await;
            let Some(mut part) = within_deadline(next)? else {
                return Ok(());
            };
            let field = UploadField::classify(part.name())?;
            match field {
                UploadField::File => {
                    self.form.file(part.file_name())?;
                    let filename = part.file_name().unwrap_or_default().to_owned();
                    let session = self
                        .files
                        .begin_upload(self.owner, filename, self.size_hint)
                        .await
                        .map_err(file_failure(Operation::CreateFile, None))?;
                    let session = self.session.insert(session);
                    while let Some(chunk) =
                        file_chunk(timeout_at(self.deadline, part.chunk()).await)?
                    {
                        if let Err(error) = session.write_chunk(chunk).await {
                            self.session = None;
                            return Err(file_failure(Operation::CreateFile, None)(error));
                        }
                    }
                }
                text => {
                    let value = read_text(self.deadline, &mut part, text).await?;
                    self.form.text(text, &value)?;
                }
            }
        }
    }

    /// Validate the complete form and finish the session.
    async fn complete(
        mut self,
        default_expiration: Option<FileExpiration>,
    ) -> Result<FileInfo, HttpError> {
        let metadata = match self.form.finish(default_expiration) {
            Ok(metadata) => metadata,
            Err(error) => {
                self.abort().await;
                return Err(error);
            }
        };
        let session = self
            .session
            .take()
            .ok_or(FileServiceError::SessionClosed)
            .map_err(file_failure(Operation::CreateFile, None))?;
        session
            .finish(metadata)
            .await
            .map_err(file_failure(Operation::CreateFile, None))
    }

    /// Abandon the session, if one is open.
    async fn abort(&mut self) {
        if let Some(session) = self.session.take()
            && let Err(error) = session.abort().await
        {
            tracing::warn!(error = %error, "failed to record an aborted upload; the reaper reclaims it");
        }
    }
}

/// Read a text part of at most [`MAX_TEXT_FIELD_BYTES`] before `deadline`.
async fn read_text<P: FormPart>(
    deadline: Instant,
    part: &mut P,
    field: UploadField,
) -> Result<String, HttpError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = within_deadline(timeout_at(deadline, part.chunk()).await)? {
        if bytes.len().saturating_add(chunk.len()) > MAX_TEXT_FIELD_BYTES {
            return Err(invalid_text(field));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|_not_utf8| invalid_text(field))
}

/// The outcome of a file part read within the upload deadline. A body
/// over its limit inside the file part means the file is too large.
fn file_chunk(
    result: Result<Result<Option<Bytes>, FormError>, tokio::time::error::Elapsed>,
) -> Result<Option<Bytes>, HttpError> {
    match result {
        Ok(Err(FormError::TooLarge { .. })) => {
            Err(FileServiceError::UploadTooLarge.to_http_error(None))
        }
        other => within_deadline(other),
    }
}

/// The outcome of a form read within the upload deadline.
fn within_deadline<T>(
    result: Result<Result<T, FormError>, tokio::time::error::Elapsed>,
) -> Result<T, HttpError> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            tracing::debug!(error = %error, "upload form read failed");
            Err(error.to_http_error())
        }
        Err(_elapsed) => Err(FileServiceError::UploadTimedOut.to_http_error(None)),
    }
}

/// Render a Files service failure of `operation` on `file_id`, logging
/// server errors.
fn file_failure(
    operation: Operation,
    file_id: Option<&str>,
) -> impl FnOnce(FileServiceError) -> HttpError {
    move |error| logged(operation, &error, error.to_http_error(file_id))
}

/// Render a Batch service failure of `operation` on `batch_id`, logging
/// server errors.
fn batch_failure(
    operation: Operation,
    batch_id: Option<&str>,
) -> impl FnOnce(BatchServiceError) -> HttpError {
    move |error| logged(operation, &error, error.to_http_error(batch_id))
}

/// Log the cause of `rendered` once when it is a server error: 503 as a
/// warning, any other 5xx as an error. The envelope itself stays generic.
fn logged(operation: Operation, error: &dyn std::error::Error, rendered: HttpError) -> HttpError {
    let operation = operation.operation_id();
    let status = rendered.status;
    match status {
        503 => tracing::warn!(
            operation,
            status,
            error = %chain(error),
            "operation failed: service unavailable"
        ),
        500..=599 => tracing::error!(operation, status, error = %chain(error), "operation failed"),
        _ => {}
    }
    rendered
}

/// `content` of `file_id` with a failure after the response head logged as
/// an error.
fn logged_download(
    file_id: FileId,
    content: FileStream<FileServiceError>,
) -> FileStream<FileServiceError> {
    content
        .inspect_err(move |error| {
            tracing::error!(
                operation = Operation::DownloadFile.operation_id(),
                file_id = %file_id,
                error = %chain(error),
                "file download failed after the response started"
            );
        })
        .boxed()
}

/// `error` and its sources, joined by `: `.
fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// A 200 JSON response for `result`, or its error envelope.
fn respond<T: serde::Serialize>(result: Result<T, HttpError>) -> ApiResponse {
    match result {
        Ok(body) => ApiResponse::json(200, &body),
        Err(error) => ApiResponse::error(error),
    }
}

/// Decode a path identifier segment.
fn decode_id(raw: &str, parameter: &'static str) -> Result<String, HttpError> {
    decode_path_segment(raw).map_err(|error| {
        invalid_request(
            400,
            format!("The {parameter} path segment is malformed: {error}."),
            Some(parameter),
        )
    })
}

/// A file identifier from its path segment, with the decoded text for
/// messages. A malformed identifier names no file and is reported as not
/// found.
fn file_id(raw: &str) -> Result<(FileId, String), HttpError> {
    let decoded = decode_id(raw, "file_id")?;
    match decoded.parse() {
        Ok(id) => Ok((id, decoded)),
        Err(_malformed) => Err(FileServiceError::NotFound.to_http_error(Some(&decoded))),
    }
}

/// A batch identifier from its path segment, with the decoded text for
/// messages. A malformed identifier names no batch and is reported as not
/// found.
fn batch_id(raw: &str) -> Result<(BatchId, String), HttpError> {
    let decoded = decode_id(raw, "batch_id")?;
    match decoded.parse() {
        Ok(id) => Ok((id, decoded)),
        Err(_malformed) => Err(BatchServiceError::NotFound.to_http_error(Some(&decoded))),
    }
}

/// A `Content-Disposition` value naming `filename`: an ASCII fallback with
/// unsafe characters replaced by `_`, and the exact name as an RFC 8187
/// `filename*` parameter.
#[must_use]
pub fn content_disposition(filename: &str) -> String {
    let fallback: String = filename
        .chars()
        .map(|c| {
            if c == ' ' || (c.is_ascii_graphic() && !matches!(c, '"' | '\\')) {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::with_capacity(filename.len());
    for byte in filename.bytes() {
        if byte.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            let _infallible = write!(encoded, "%{byte:02X}");
        }
    }
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::StreamExt as _;

    use crate::{
        api::{
            routes::Operation,
            service::{
                batch_failure, batch_id, content_disposition, file_failure, file_id,
                logged_download,
            },
        },
        batches::{catalog::BatchCatalogError, service::BatchServiceError},
        error::ErrorType,
        files::{
            catalog::{BackendFailure, CatalogBackendError, CatalogError},
            service::FileServiceError,
        },
        test_logs::Logs,
    };

    #[test]
    fn server_errors_are_logged_once_with_their_cause_and_operation() {
        let (logs, _guard) = Logs::capture();
        let corrupt = BatchServiceError::Catalog(BatchCatalogError::Backend(
            CatalogBackendError::new(BackendFailure::NonRetryable, "corrupt row in batches"),
        ));
        let rendered = batch_failure(Operation::RetrieveBatch, Some("batch_x"))(corrupt);
        assert_eq!(rendered.status, 500);
        assert_eq!(rendered.body.error.message, "Internal server error.");
        let errors = logs.lines_with("operation failed");
        assert_eq!(errors.len(), 1, "{}", logs.text());
        for expected in [
            "ERROR",
            "retrieveBatch",
            "status=500",
            "batch catalog error: batch catalog backend failed: NonRetryable catalog backend failure: corrupt row in batches",
        ] {
            assert!(errors[0].contains(expected), "{expected}: {errors:?}");
        }

        let (logs, _guard) = Logs::capture();
        let unavailable = FileServiceError::Catalog(CatalogError::Backend(
            CatalogBackendError::new(BackendFailure::Unavailable, "pool timed out"),
        ));
        let rendered = file_failure(Operation::ListFiles, None)(unavailable);
        assert_eq!(rendered.status, 503);
        assert_eq!(rendered.body.error.error_type, ErrorType::ServerError);
        assert!(!rendered.body.error.message.contains("pool"));
        let warnings = logs.lines_with("service unavailable");
        assert_eq!(warnings.len(), 1, "{}", logs.text());
        for expected in ["WARN", "listFiles", "status=503", "pool timed out"] {
            assert!(warnings[0].contains(expected), "{expected}: {warnings:?}");
        }

        let (logs, _guard) = Logs::capture();
        let upload = file_failure(Operation::CreateFile, None)(FileServiceError::Content(
            std::io::Error::other("disk full"),
        ));
        assert_eq!(upload.status, 500);
        let errors = logs.lines_with("operation failed");
        assert_eq!(errors.len(), 1, "{}", logs.text());
        assert!(errors[0].contains("createFile") && errors[0].contains("disk full"));

        let (logs, _guard) = Logs::capture();
        for rendered in [
            file_failure(Operation::RetrieveFile, Some("file-x"))(FileServiceError::NotFound),
            file_failure(Operation::CreateFile, None)(FileServiceError::UploadTooLarge),
            batch_failure(Operation::CancelBatch, Some("batch_x"))(BatchServiceError::NotFound),
            batch_failure(Operation::ListBatches, None)(BatchServiceError::CursorNotFound),
        ] {
            assert!(rendered.status < 500, "{}", rendered.status);
        }
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[tokio::test]
    async fn a_download_failing_midway_is_logged() {
        let (logs, _guard) = Logs::capture();
        let id: crate::files::model::FileId =
            "file-0123456789abcdef0123456789abcdef".parse().unwrap();
        let content = futures::stream::iter(vec![
            Ok(Bytes::from_static(b"first")),
            Err(FileServiceError::Content(std::io::Error::other(
                "object store reset",
            ))),
        ])
        .boxed();
        let items: Vec<_> = logged_download(id, content).collect().await;
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap().as_ref(), b"first");
        assert!(matches!(items[1], Err(FileServiceError::Content(_))));
        let errors = logs.lines_with("download failed");
        assert_eq!(errors.len(), 1, "{}", logs.text());
        for expected in [
            "ERROR",
            "downloadFile",
            "file-0123456789abcdef0123456789abcdef",
            "object store reset",
        ] {
            assert!(errors[0].contains(expected), "{expected}: {errors:?}");
        }

        let (logs, _guard) = Logs::capture();
        let id: crate::files::model::FileId =
            "file-0123456789abcdef0123456789abcdef".parse().unwrap();
        let clean =
            futures::stream::iter(vec![Ok::<_, FileServiceError>(Bytes::from_static(b"all"))])
                .boxed();
        assert_eq!(
            logged_download(id, clean).collect::<Vec<_>>().await.len(),
            1
        );
        assert!(logs.text().is_empty(), "{}", logs.text());
    }

    #[test]
    fn content_disposition_is_safe_ascii_with_the_exact_name() {
        assert_eq!(
            content_disposition("in.jsonl"),
            "attachment; filename=\"in.jsonl\"; filename*=UTF-8''in.jsonl"
        );
        assert_eq!(
            content_disposition("my \"report\".jsonl"),
            "attachment; filename=\"my _report_.jsonl\"; filename*=UTF-8''my%20%22report%22.jsonl"
        );
        assert_eq!(
            content_disposition("r\u{e9}sum\u{e9}\r\n.txt"),
            "attachment; filename=\"r_sum___.txt\"; filename*=UTF-8''r%C3%A9sum%C3%A9%0D%0A.txt"
        );
        assert_eq!(
            content_disposition("a\\b;c"),
            "attachment; filename=\"a_b;c\"; filename*=UTF-8''a%5Cb%3Bc"
        );
        for name in ["\u{1f600}", "x\u{0}y", "\"", "%41"] {
            let value = content_disposition(name);
            assert!(
                value.bytes().all(|b| b.is_ascii_graphic() || b == b' '),
                "{value}"
            );
        }
    }

    #[test]
    fn path_ids_are_decoded_and_malformed_ids_are_not_found() {
        let (id, decoded) = file_id("file-0123456789abcdef0123456789abcdef").unwrap();
        assert_eq!(id.as_str(), decoded);
        let (id, _decoded) = file_id("file%2D0123456789abcdef0123456789abcdef").unwrap();
        assert_eq!(id.as_str(), "file-0123456789abcdef0123456789abcdef");
        let missing = file_id("does-not-exist").unwrap_err();
        assert_eq!(missing.status, 404);
        assert_eq!(
            missing.body.error.message,
            "No such File object: does-not-exist"
        );
        assert_eq!(missing.body.error.param.as_deref(), Some("id"));
        let undecodable = file_id("%FF").unwrap_err();
        assert_eq!(undecodable.status, 400);
        assert_eq!(undecodable.body.error.param.as_deref(), Some("file_id"));
        let batch = batch_id("batch_x").unwrap_err();
        assert_eq!(batch.status, 404);
        assert_eq!(batch.body.error.message, "No such Batch object: batch_x");
        assert_eq!(
            batch_id("%zz").unwrap_err().body.error.param.as_deref(),
            Some("batch_id")
        );
        assert!(batch_id("batch_0123456789abcdef0123456789abcdef").is_ok());
    }
}
