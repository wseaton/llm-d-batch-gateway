//! Batch operations for HTTP handlers.

pub mod default;

use async_trait::async_trait;

use crate::{
    batches::{
        catalog::BatchCatalogError,
        contracts::CreateBatchRequest,
        headers::PassThroughHeaders,
        model::{BatchId, BatchInfo, BatchListQuery, BatchPage, BatchStatus},
    },
    files::{
        contracts::{FilePurpose, InvalidField},
        model::FileId,
        service::FileServiceError,
    },
    ids::RandomError,
    owner::StateOwner,
    sealing::SealError,
    trace_context::TraceContext,
};

/// Failures of the Batch service.
#[derive(Debug, thiserror::Error)]
pub enum BatchServiceError {
    /// No batch exists in the tenant scope.
    #[error("batch not found")]
    NotFound,
    /// The `after` list cursor names no batch in the tenant scope.
    #[error("batch list cursor not found")]
    CursorNotFound,
    /// A request field is missing or invalid.
    #[error(transparent)]
    InvalidField(InvalidField),
    /// The input file is malformed, missing, expired, deleted or belongs to
    /// another tenant.
    #[error("input file `{input_file_id}` not found")]
    InputFileNotFound {
        /// The requested input file identifier.
        input_file_id: String,
    },
    /// The input file was not uploaded with purpose `batch`.
    #[error("input file `{input_file_id}` has purpose `{}`", .purpose.as_str())]
    InputFileWrongPurpose {
        /// The input file.
        input_file_id: FileId,
        /// Its recorded purpose.
        purpose: FilePurpose,
    },
    /// The batch is finalizing or already completed, failed or expired.
    #[error("a batch with status `{status}` cannot be cancelled")]
    NotCancellable {
        /// The batch's current status.
        status: BatchStatus,
    },
    /// Randomness for the batch identifier was unavailable.
    #[error("could not generate batch identifier")]
    IdGeneration(#[source] RandomError),
    /// The pass-through headers could not be encoded for sealing.
    #[error("could not encode pass-through headers")]
    HeaderEncoding(#[source] serde_json::Error),
    /// The pass-through headers could not be sealed.
    #[error("could not seal pass-through headers")]
    Sealing(#[source] SealError),
    /// Looking up the input file failed.
    #[error("input file lookup failed")]
    InputFile(#[source] FileServiceError),
    /// A catalog operation failed.
    #[error("batch catalog error")]
    Catalog(#[source] BatchCatalogError),
}

impl From<BatchCatalogError> for BatchServiceError {
    fn from(error: BatchCatalogError) -> Self {
        match error {
            BatchCatalogError::InvalidCursor => Self::CursorNotFound,
            BatchCatalogError::NotCancellable { status } => Self::NotCancellable { status },
            other => Self::Catalog(other),
        }
    }
}

/// Validates, records, lists and cancels batches.
///
/// Scoping is per tenant: any subject in a tenant can retrieve, list and
/// cancel that tenant's batches. Input file content is not read at creation;
/// the worker validates it asynchronously.
#[async_trait]
pub trait BatchService: Send + Sync {
    /// Validate `request`, check that its input file is a ready file of the
    /// owner's tenant with purpose `batch`, and record the batch in status
    /// `validating`. `pass_through_headers` are kept for dispatch, and
    /// `trace_context`, when present, is stored as the parent of the
    /// batch's processing.
    ///
    /// # Errors
    ///
    /// Returns [`BatchServiceError::InvalidField`] for the first missing or
    /// invalid field in the order `input_file_id`, `endpoint`,
    /// `completion_window`, `metadata`, `output_expires_after`;
    /// [`BatchServiceError::InputFileNotFound`] or
    /// [`BatchServiceError::InputFileWrongPurpose`] for an unusable input
    /// file; or another [`BatchServiceError`] for a backend failure.
    async fn create(
        &self,
        owner: &StateOwner,
        request: CreateBatchRequest,
        pass_through_headers: PassThroughHeaders,
        trace_context: Option<TraceContext>,
    ) -> Result<BatchInfo, BatchServiceError>;

    /// Retrieve a batch.
    ///
    /// # Errors
    ///
    /// Returns [`BatchServiceError::NotFound`] for missing and other tenants'
    /// batches, or [`BatchServiceError::Catalog`].
    async fn retrieve(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<BatchInfo, BatchServiceError>;

    /// List the tenant's batches newest first.
    ///
    /// # Errors
    ///
    /// Returns [`BatchServiceError::CursorNotFound`] for an unknown cursor, or
    /// [`BatchServiceError::Catalog`].
    async fn list(
        &self,
        owner: &StateOwner,
        query: &BatchListQuery,
    ) -> Result<BatchPage, BatchServiceError>;

    /// Request cancellation, as described by
    /// [`BatchCatalog::request_cancel`](crate::batches::catalog::BatchCatalog::request_cancel).
    ///
    /// # Errors
    ///
    /// Returns [`BatchServiceError::NotFound`] for missing and other tenants'
    /// batches, [`BatchServiceError::NotCancellable`] for a finalizing or
    /// terminal batch other than a cancelled one, or
    /// [`BatchServiceError::Catalog`].
    async fn cancel(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<BatchInfo, BatchServiceError>;
}
