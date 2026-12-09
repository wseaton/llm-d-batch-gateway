//! Postgres implementations of the [`BatchCatalog`] and of the worker's
//! batch ownership and request ledger.
//!
//! Each transition is one conditional statement in its own transaction.
//! `create` and `request_cancel` are retried on retryable failures. Reads are
//! not retried.

mod request;
pub mod schema;
pub mod worker;

use async_trait::async_trait;
use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog, BatchCatalogError, NewBatch},
        model::{BatchId, BatchInfo, BatchListQuery, BatchPage, BatchStatus},
    },
    files::catalog::CatalogBackendError,
    owner::StateOwner,
};
use sqlx::{PgPool, Postgres, Transaction};

use crate::{
    batches::schema::initialize_batches_schema,
    pool::Database,
    retry::with_retry,
    schema::{SchemaError, TableName},
};

/// Postgres-backed batch catalog. One table holds every batch row across all
/// tenants.
#[derive(Clone, Debug)]
pub struct PostgresBatchCatalog {
    /// Connection pool and error redaction.
    db: Database,
    /// Batches table.
    batches: TableName,
}

impl PostgresBatchCatalog {
    /// Initialize the schema of `batches` and open the catalog over `db`.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError`] when initialization fails.
    pub async fn new(db: Database, batches: TableName) -> Result<Self, SchemaError> {
        initialize_batches_schema(db.pool(), &batches).await?;
        tracing::info!(batches = %batches, "postgres batch catalog initialized");
        Ok(Self { db, batches })
    }

    /// The batches table.
    #[must_use]
    pub fn table(&self) -> &TableName {
        &self.batches
    }

    /// The statement [`BatchCatalog::list`] runs, for plan inspection.
    /// Parameters: `$1` tenant, then the cursor's `created_at` and ID if
    /// `paged`, then the row limit.
    #[must_use]
    pub fn list_statement(&self, paged: bool) -> String {
        request::page_sql(self.batches.as_str(), paged)
    }

    /// The connection pool.
    fn pool(&self) -> &PgPool {
        self.db.pool()
    }

    /// A classified catalog error for `error`, with connection secrets
    /// removed.
    fn backend_error(&self, error: &sqlx::Error) -> CatalogBackendError {
        self.db.backend_error(error)
    }

    /// Open a transaction with local lock and statement timeouts.
    async fn begin(&self) -> Result<Transaction<'_, Postgres>, CatalogBackendError> {
        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(|e| self.backend_error(&e))?;
        sqlx::raw_sql(
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; \
             SET LOCAL lock_timeout = '1s'; SET LOCAL statement_timeout = '30s'",
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| self.backend_error(&e))?;
        Ok(tx)
    }
}

/// A business outcome decided inside a retried transaction.
#[derive(Debug)]
enum Domain {
    /// Maps to [`BatchCatalogError::Conflict`].
    Conflict,
    /// Maps to [`BatchCatalogError::InvalidCursor`].
    Cursor,
    /// Maps to [`BatchCatalogError::NotCancellable`].
    NotCancellable(BatchStatus),
}

/// Result of one transaction attempt: a backend failure, which may be
/// retried, or a business outcome, which never is.
type Attempt<T> = Result<Result<T, Domain>, CatalogBackendError>;

/// Flatten an attempt into the trait error.
fn finish<T>(result: Attempt<T>) -> Result<T, BatchCatalogError> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(Domain::Conflict)) => Err(BatchCatalogError::Conflict),
        Ok(Err(Domain::Cursor)) => Err(BatchCatalogError::InvalidCursor),
        Ok(Err(Domain::NotCancellable(status))) => {
            Err(BatchCatalogError::NotCancellable { status })
        }
        Err(e) => Err(BatchCatalogError::Backend(e)),
    }
}

#[async_trait]
impl BatchCatalog for PostgresBatchCatalog {
    async fn create(&self, batch: &NewBatch) -> Result<BatchInfo, BatchCatalogError> {
        finish(with_retry(|| request::create_once(self, batch)).await)
    }

    async fn get(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError> {
        request::get(self, owner, id)
            .await
            .map_err(BatchCatalogError::Backend)
    }

    async fn list(
        &self,
        owner: &StateOwner,
        query: &BatchListQuery,
    ) -> Result<BatchPage, BatchCatalogError> {
        finish(request::list(self, owner, query).await)
    }

    async fn request_cancel(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<Option<BatchInfo>, BatchCatalogError> {
        finish(with_retry(|| request::request_cancel_once(self, owner, id)).await)
    }
}
