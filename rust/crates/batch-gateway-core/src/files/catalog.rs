// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! The [`FileCatalog`] contract: durable file metadata, lifecycle state,
//! tenant quota and cleanup claims. Timestamps are Unix seconds assigned by
//! the catalog's clock.

use std::time::Duration;

use async_trait::async_trait;

use crate::{
    files::{
        contracts::FilePurpose,
        model::{FileId, FileInfo, FileListQuery, FilePage},
    },
    owner::StateOwner,
};

/// How a pending file is charged against its tenant's quota.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileCharge {
    /// A client upload: reserve `min(max_bytes, remaining quota)` up front;
    /// completion settles the charge to the actual size.
    Reserve {
        /// Most the upload may reserve.
        max_bytes: u64,
    },
    /// A system-created file, or a client upload when the tenant quota is not
    /// enforced: reserve nothing, then charge the actual size at completion
    /// even past the tenant limit.
    OnCompletion,
}

/// Metadata inserted before any upload bytes are written. Purpose and
/// expiration are recorded only when the upload completes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewFile {
    /// New public file identifier, unique across all tenants, never reused.
    pub id: FileId,
    /// Trusted creating owner. The full owner is stored for audit.
    pub owner: StateOwner,
    /// Immutable, globally unique and opaque byte-store key, never reused.
    pub storage_key: String,
    /// Original client filename.
    pub filename: String,
    /// Quota treatment of the file.
    pub charge: FileCharge,
    /// Time after creation at which a still-pending file is abandoned and
    /// may be failed by [`FileCatalog::fail_abandoned_uploads`]. Must exceed
    /// the longest the write can stay in progress.
    pub abandon_after: Duration,
}

/// Final metadata and actual byte count committed with a completed upload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileCompletion {
    /// Bytes persisted in the byte store. Must not exceed the reservation of
    /// a [`FileCharge::Reserve`] file.
    pub bytes: u64,
    /// Recorded purpose.
    pub purpose: FilePurpose,
    /// Expiration measured from the file's creation time, if any. The catalog
    /// computes `expires_at = created_at + expires_after`, rounding up to whole
    /// seconds.
    pub expires_after: Option<Duration>,
}

/// A ready file and the private location of its bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredFile {
    /// Client-visible metadata.
    pub info: FileInfo,
    /// Immutable byte-store key, never returned on the wire.
    pub storage_key: String,
}

/// Lifecycle states eligible for physical cleanup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CleanupState {
    /// A failed upload that may have left bytes behind.
    Failed,
    /// A hidden file awaiting physical deletion.
    DeletionPending,
}

/// A leased cleanup task returned to a reaper.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CleanupClaim {
    /// Public file identifier.
    pub id: FileId,
    /// Creating owner, kept for audit and logging.
    pub owner: StateOwner,
    /// Immutable byte-store key to delete.
    pub storage_key: String,
    /// Cleanup state, checked again by the conditional purge.
    pub state: CleanupState,
    /// Fencing token issued with this claim; the purge must match it.
    pub claim_token: String,
}

/// How a catalog backend failure may be handled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendFailure {
    /// The backend is unreachable or exhausted.
    Unavailable,
    /// The operation was rolled back or its connection lost; a repeat is safe
    /// when the operation is idempotent by state check.
    Retryable,
    /// Repeating cannot change the outcome, including corrupt stored data.
    NonRetryable,
}

/// A classified catalog backend failure with a redacted description.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("{failure:?} catalog backend failure: {message}")]
pub struct CatalogBackendError {
    /// Retry classification of the failure.
    pub failure: BackendFailure,
    /// Redacted human-readable description; never carries credentials.
    pub message: String,
}

impl CatalogBackendError {
    /// Build a classified error from an already-redacted message.
    #[must_use]
    pub fn new(failure: BackendFailure, message: impl Into<String>) -> Self {
        Self {
            failure,
            message: message.into(),
        }
    }
}

/// Failures at the file catalog boundary.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// An ID or key already exists, or a conditional state transition failed.
    #[error("file state conflict")]
    Conflict,
    /// The list cursor names no file in the tenant scope.
    #[error("invalid file list cursor")]
    InvalidCursor,
    /// The metadata backend failed.
    #[error("file catalog backend failed")]
    Backend(#[source] CatalogBackendError),
}

/// Durable file metadata, lifecycle state, tenant quota and cleanup claims.
///
/// Scoping is per tenant. Any subject in a tenant can retrieve, list, download
/// and delete that tenant's files, and all subjects in a tenant share one
/// quota. Files of other tenants behave as if they did not exist. Reaper
/// methods work across tenants.
///
/// Client uploads reserve usage at [`create_pending`](Self::create_pending);
/// system-created files are charged their actual size at
/// [`complete_upload`](Self::complete_upload), even past the tenant limit.
/// Usage is released only at the physical purge
/// ([`complete_cleanup`](Self::complete_cleanup)). Failing, abandoning,
/// deleting and expiring never touch usage.
///
/// A catalog serves exactly one byte store: implementations record the
/// store's [`StoreIdentity`](crate::files::store::StoreIdentity) on first
/// use and refuse to open against another, since rows of a different store
/// would read as missing bytes while the reaper orphans their objects.
///
/// Invariants:
///
/// 1. Every ready row points to a complete, durable object.
/// 2. Every object belongs to a row, or a reaper can reach it through a failed
///    or deletion-pending row.
/// 3. A tenant's usage equals the sum of the charged bytes of all its rows.
///
/// IDs and storage keys are never reused, including after cleanup; callers
/// generate both randomly. Every state transition is atomic and every
/// timestamp comes from the catalog clock.
#[async_trait]
pub trait FileCatalog: Send + Sync {
    /// Insert a pending row and return the bytes reserved for it. A
    /// [`FileCharge::Reserve`] file atomically reserves
    /// `R = min(max_bytes, remaining_quota)` against the tenant limit and `R`
    /// is the byte limit of the upload; `R` may be zero, so an empty file can
    /// be created by a tenant at its limit. A [`FileCharge::OnCompletion`]
    /// file reserves nothing and returns zero.
    ///
    /// An identical retry of a still-pending row whose reservation does not
    /// exceed `max_bytes` returns the stored reservation without reserving
    /// again.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Conflict`] for a duplicate ID or storage key
    /// with different fields, a non-pending row, or a reservation above
    /// `max_bytes`, or [`CatalogError::Backend`] on persistence failure.
    async fn create_pending(&self, file: &NewFile) -> Result<u64, CatalogError>;

    /// Transition a pending file to ready and set its charge to the actual
    /// size. Retrying after an ambiguous commit returns the existing ready
    /// record when all completion fields match.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Conflict`] when the file is neither pending nor
    /// ready with the same completion fields, or when `completion.bytes`
    /// exceeds the reservation of a [`FileCharge::Reserve`] file; otherwise
    /// [`CatalogError::Backend`].
    async fn complete_upload(
        &self,
        owner: &StateOwner,
        id: &FileId,
        completion: &FileCompletion,
    ) -> Result<FileInfo, CatalogError>;

    /// Transition a pending upload to failed. Idempotent, including for a row
    /// already purged; a ready file is never demoted.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Conflict`] for a file already ready or marked
    /// for deletion, or [`CatalogError::Backend`] on persistence failure.
    async fn fail_upload(&self, owner: &StateOwner, id: &FileId) -> Result<(), CatalogError>;

    /// Fetch a ready file and its private byte-store key; an expired file
    /// stays ready until [`FileCatalog::mark_expired_for_deletion`] marks it.
    /// Missing, pending, failed, deletion-pending and other tenants' files
    /// return `None`.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn get_ready(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<Option<StoredFile>, CatalogError>;

    /// List ready files, expired ones included, ordered by `(created_at, id)` in the
    /// requested direction. `after` is resolved among all the tenant's rows,
    /// so a file hidden between two pages remains a valid cursor until purged.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::InvalidCursor`] when `after` names no row in the
    /// tenant, or [`CatalogError::Backend`] on persistence failure.
    async fn list_ready(
        &self,
        owner: &StateOwner,
        query: &FileListQuery,
    ) -> Result<FilePage, CatalogError>;

    /// Atomically hide a visible file and mark it for physical deletion.
    /// Returns `true` only if this call marked the row, so when a commit is
    /// ambiguous and the call is retried, the retry returns `false` for a
    /// deletion that succeeded.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn mark_for_deletion(
        &self,
        owner: &StateOwner,
        id: &FileId,
    ) -> Result<bool, CatalogError>;

    /// Mark up to `limit` expired ready files for deletion, across tenants.
    /// Returns the number newly marked.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn mark_expired_for_deletion(&self, limit: u32) -> Result<u32, CatalogError>;

    /// Mark up to `limit` pending files past their own abandon deadline
    /// ([`NewFile::abandon_after`] after creation) as failed, across tenants.
    /// Returns the number newly failed.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn fail_abandoned_uploads(&self, limit: u32) -> Result<u32, CatalogError>;

    /// Lease up to `limit` due failed and deletion-pending rows, across
    /// tenants. The lease doubles as the retry delay: a row becomes claimable
    /// again when its lease expires. Each claim carries a fresh fencing token;
    /// a reclaim invalidates the earlier claim. A row that cannot be decoded
    /// is skipped and logged, so it never blocks the rest of the batch.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn claim_cleanup(
        &self,
        lease: Duration,
        limit: u32,
    ) -> Result<Vec<CleanupClaim>, CatalogError>;

    /// Purge a row after byte-store deletion succeeded and release its charged
    /// bytes. The row must still match the claim's ID, state, storage key and
    /// token. Returns `false` if it was already purged or reclaimed.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError::Backend`] on persistence failure.
    async fn complete_cleanup(&self, claim: &CleanupClaim) -> Result<bool, CatalogError>;
}
