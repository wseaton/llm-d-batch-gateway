//! Garbage collection of what a crashed or superseded batch owner left
//! behind: ledger lines and spilled bodies of terminal batches, and output
//! files that no batch references.

use std::{sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        ledger::{BatchLedger, LedgerError},
        ownership::{BatchOwnership, FinalizeAttempt, OwnershipError},
    },
    files::{
        contracts::FilePurpose,
        model::FileListQuery,
        service::{FileService, FileServiceError},
    },
    pagination::SortOrder,
};

use crate::{
    finalize::{error_filename, output_filename},
    spill::{SpillError, SpillStore},
};

/// Files listed per page while looking for orphaned outputs.
const LIST_PAGE: u32 = 100;

/// Seconds of clock skew allowed between the batch and file catalogs.
const CLOCK_SLACK_SECONDS: i64 = 300;

/// A sweep failed.
#[derive(Debug, thiserror::Error)]
pub enum GcError {
    /// The ledger failed.
    #[error("batch ledger")]
    Ledger(#[from] LedgerError),
    /// Batch ownership failed.
    #[error("batch ownership")]
    Ownership(#[from] OwnershipError),
    /// The spill store failed.
    #[error("spill store")]
    Spill(#[from] SpillError),
    /// The Files service failed.
    #[error("files")]
    Files(#[from] FileServiceError),
}

/// What one orphaned-output sweep did.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OrphanSweep {
    /// Finalization attempts examined and forgotten.
    pub attempts: u64,
    /// Unreferenced output and error files deleted.
    pub deleted: u64,
}

/// The worker's gc entry points, run by the gc role.
#[derive(Clone)]
pub struct WorkerGc {
    /// Batch ownership and finalization attempts.
    ownership: Arc<dyn BatchOwnership>,
    /// The request ledger.
    ledger: Arc<dyn BatchLedger>,
    /// Files.
    files: Arc<dyn FileService>,
    /// Spilled bodies.
    spill: SpillStore,
    /// Age of a finalization attempt before its files are examined; longer
    /// than any output file write.
    grace: Duration,
}

impl std::fmt::Debug for WorkerGc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerGc")
            .field("grace", &self.grace)
            .finish_non_exhaustive()
    }
}

impl WorkerGc {
    /// Sweeps over the given stores. `grace` must exceed the Files
    /// service's system write timeout.
    #[must_use]
    pub fn new(
        ownership: Arc<dyn BatchOwnership>,
        ledger: Arc<dyn BatchLedger>,
        files: Arc<dyn FileService>,
        spill: SpillStore,
        grace: Duration,
    ) -> Self {
        Self {
            ownership,
            ledger,
            files,
            spill,
            grace,
        }
    }

    /// Delete the spilled bodies and ledger lines of up to `limit` terminal
    /// batches that still have lines. Returns the batches swept.
    ///
    /// # Errors
    ///
    /// Returns [`GcError`] when a store fails; batches swept before the
    /// failure stay swept.
    pub async fn sweep_stranded_ledgers(&self, limit: u32) -> Result<u64, GcError> {
        let mut swept = 0_u64;
        for batch in self.ledger.stranded(limit).await? {
            let bodies = self.spill.delete_batch(&batch).await?;
            let lines = self.ledger.delete_lines(&batch).await?;
            tracing::info!(batch_id = %batch, bodies, lines, "swept stranded batch ledger");
            swept = swept.saturating_add(1);
        }
        Ok(swept)
    }

    /// Examine up to `limit` finalization attempts of terminal batches
    /// older than the grace period: delete every output or error file of
    /// the batch created since the attempt started that the batch does not
    /// reference, then forget the attempt.
    ///
    /// # Errors
    ///
    /// Returns [`GcError`] when a store fails; attempts examined before the
    /// failure stay forgotten.
    pub async fn sweep_orphaned_outputs(&self, limit: u32) -> Result<OrphanSweep, GcError> {
        let mut sweep = OrphanSweep::default();
        for attempt in self
            .ownership
            .stale_finalize_attempts(self.grace, limit)
            .await?
        {
            sweep.deleted = sweep
                .deleted
                .saturating_add(self.delete_orphans(&attempt).await?);
            self.ownership
                .end_finalize_attempt(&attempt.batch, attempt.epoch)
                .await?;
            sweep.attempts = sweep.attempts.saturating_add(1);
        }
        Ok(sweep)
    }

    /// Delete the unreferenced files of one attempt.
    async fn delete_orphans(&self, attempt: &FinalizeAttempt) -> Result<u64, GcError> {
        let names = [
            output_filename(&attempt.batch),
            error_filename(&attempt.batch),
        ];
        let referenced = [&attempt.output_file_id, &attempt.error_file_id];
        let since = attempt.started_at.saturating_sub(CLOCK_SLACK_SECONDS);
        let mut orphans = Vec::new();
        let mut query = FileListQuery {
            purpose: Some(FilePurpose::BatchOutput.as_str().to_owned()),
            limit: LIST_PAGE,
            order: SortOrder::Desc,
            after: None,
        };
        'pages: loop {
            let page = self.files.list(&attempt.owner, &query).await?;
            for file in &page.data {
                if file.created_at < since {
                    break 'pages;
                }
                if names.contains(&file.filename)
                    && !referenced.iter().any(|id| id.as_ref() == Some(&file.id))
                {
                    orphans.push(file.id.clone());
                }
            }
            match page.data.last() {
                Some(last) if page.has_more => query.after = Some(last.id.clone()),
                _ => break,
            }
        }
        let mut deleted = 0_u64;
        for file in orphans {
            match self.files.delete(&attempt.owner, &file).await {
                Ok(()) | Err(FileServiceError::NotFound) => {
                    tracing::info!(batch_id = %attempt.batch, file_id = %file, "deleted orphaned batch output");
                    deleted = deleted.saturating_add(1);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(deleted)
    }
}
