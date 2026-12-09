//! Processing of one owned batch, from its claimed status to a terminal
//! status, under a lease renewed alongside the work.
//!
//! ```text
//!  validating ──ingest ok──▶ in_progress ──all lines done──▶ finalizing ──files──▶ completed
//!      │ │                     │   │                                      └──────▶ expired
//!      │ └─invalid──▶ failed   │   └─deadline: cancel, fail rest, ─▶ finalizing
//!      └─deadline──▶ expired   └─api cancel──▶ cancelling ──cancel, fail rest, files──▶ cancelled
//! ```
//!
//! Every step is restartable: a new owner resumes from the recorded status
//! and ledger.

use std::sync::Arc;

use batch_gateway_core::{
    batches::{
        headers::{PassThroughHeaders, sealing_aad},
        ledger::{BATCH_CANCELLED, BATCH_EXPIRED, LedgerError},
        model::{BatchErrorEntry, BatchInfo, BatchStatus},
        ownership::{
            BatchLease, BatchResults, LeaseStatus, OwnedBatch, OwnershipError, TerminalStatus,
            Transition,
        },
    },
    files::{model::FileId, service::FileServiceError},
    ids::RandomError,
    owner::StateOwner,
    sealing::SealedBytes,
};
use llm_d_async_producer::{
    producer::ProducerError,
    wire::{InvalidRequest, InvalidRequestToken, RequestId},
};
use tokio::sync::watch;

use crate::{
    codes, dispatch, finalize, ingest, metrics::Counter, output::OutputLineError,
    spill::SpillError, worker::Context,
};

/// A step failed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StepError {
    /// A status write did not apply.
    #[error("batch ownership")]
    Ownership(#[from] OwnershipError),
    /// The ledger failed.
    #[error("batch ledger")]
    Ledger(#[from] LedgerError),
    /// The Files service failed.
    #[error("files")]
    Files(#[from] FileServiceError),
    /// The spill store failed.
    #[error("spill store")]
    Spill(#[from] SpillError),
    /// The transport failed.
    #[error("llm-d-async producer")]
    Producer(#[from] ProducerError),
    /// Randomness was unavailable.
    #[error("random source")]
    Random(#[from] RandomError),
    /// An output line could not be written.
    #[error("output line")]
    Output(#[from] OutputLineError),
    /// A ledger request ID is not a wire request ID.
    #[error("request id")]
    RequestId(#[source] InvalidRequest),
    /// A ledger token is not a wire token.
    #[error("request token")]
    Token(#[source] InvalidRequestToken),
}

/// `error` and its sources, for logs.
pub(crate) fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// How processing of a batch ended.
#[derive(Debug, Eq, PartialEq)]
enum Ended {
    /// The batch reached a terminal status.
    Terminal,
    /// Another worker owns the batch, or it was released.
    Lost,
    /// The worker is shutting down.
    Stopped,
    /// The batch cannot be processed by this worker.
    Abandoned,
}

/// The pass-through headers of a batch, opened at most once.
#[derive(Debug)]
enum Headers {
    /// Not opened yet.
    Sealed(Option<SealedBytes>),
    /// Opened.
    Open(PassThroughHeaders),
    /// Could not be opened.
    Unavailable,
}

/// An owned batch being processed.
pub(crate) struct BatchRun {
    /// Shared worker state.
    pub(crate) context: Arc<Context>,
    /// The lease.
    pub(crate) lease: BatchLease,
    /// The batch as last written by this owner.
    pub(crate) info: BatchInfo,
    /// The batch owner.
    pub(crate) owner: StateOwner,
    /// Pass-through headers.
    headers: Headers,
    /// Status and clock reported by the latest lease renewal.
    observed: watch::Receiver<LeaseStatus>,
    /// Output and error files created under this lease.
    pub(crate) created_files: Vec<FileId>,
    /// This owner moved the batch to its terminal status.
    terminated: bool,
}

/// Process `owned` until it is terminal, ownership is lost, or `stopped`
/// turns true, then clean up or release it.
pub(crate) async fn run(
    context: Arc<Context>,
    owned: OwnedBatch,
    mut stopped: watch::Receiver<bool>,
) {
    let (renewed, observed) = watch::channel(LeaseStatus {
        status: owned.info.status,
        clock: owned.clock,
    });
    let lease = owned.lease.clone();
    let mut batch = BatchRun {
        context: Arc::clone(&context),
        lease: owned.lease,
        info: owned.info,
        owner: owned.owner,
        headers: Headers::Sealed(owned.sealed_headers),
        observed,
        created_files: Vec::new(),
        terminated: false,
    };
    tracing::info!(status = %batch.info.status, "batch claimed");
    let ended = tokio::select! {
        biased;
        () = async {
            if stopped.wait_for(|stop| *stop).await.is_err() {
                std::future::pending::<()>().await;
            }
        } => Ended::Stopped,
        ended = batch.drive() => ended,
        () = keep_lease(&context, &lease, renewed) => Ended::Lost,
    };
    match ended {
        Ended::Terminal => {
            tracing::info!(status = %batch.info.status, "batch done");
            batch.clean_up().await;
        }
        Ended::Lost => {
            context.metrics.add(Counter::LeasesLost, 1);
            tracing::warn!("batch ownership lost");
        }
        Ended::Stopped | Ended::Abandoned => match context.ownership.release(&lease).await {
            Ok(()) => tracing::info!("batch released"),
            Err(error) => tracing::warn!(error = %chain(&error), "releasing batch failed"),
        },
    }
}

/// Renew `lease` until ownership is lost, publishing every renewal.
async fn keep_lease(context: &Context, lease: &BatchLease, renewed: watch::Sender<LeaseStatus>) {
    let mut last_renewal = tokio::time::Instant::now();
    loop {
        tokio::time::sleep(context.settings.renew_interval).await;
        match context
            .ownership
            .renew(lease, context.settings.lease_ttl)
            .await
        {
            Ok(status) => {
                last_renewal = tokio::time::Instant::now();
                renewed.send_replace(status);
            }
            Err(OwnershipError::Lost) => return,
            Err(error) => {
                tracing::warn!(error = %chain(&error), "lease renewal failed");
                if last_renewal.elapsed() >= context.settings.lease_ttl {
                    return;
                }
            }
        }
    }
}

impl BatchRun {
    /// Run steps until the batch is terminal or cannot continue.
    async fn drive(&mut self) -> Ended {
        loop {
            let step = match self.info.status {
                BatchStatus::Validating => self.validate().await,
                BatchStatus::InProgress => self.progress().await,
                BatchStatus::Finalizing => self.finalize().await,
                BatchStatus::Cancelling => self.cancel().await,
                BatchStatus::Completed
                | BatchStatus::Failed
                | BatchStatus::Expired
                | BatchStatus::Cancelled => return Ended::Terminal,
            };
            match step {
                Ok(()) => {}
                Err(StepError::Ownership(OwnershipError::StatusChanged { status })) => {
                    tracing::info!(status = %status, "batch status changed");
                    self.info.status = status;
                }
                Err(StepError::Ownership(OwnershipError::Lost)) => return Ended::Lost,
                Err(StepError::Ownership(error @ OwnershipError::IllegalTransition { .. })) => {
                    tracing::error!(error = %error, "batch cannot be processed");
                    return Ended::Abandoned;
                }
                Err(error) => {
                    tracing::warn!(error = %chain(&error), "batch step failed, retrying");
                    tokio::time::sleep(self.context.settings.retry_backoff).await;
                }
            }
        }
    }

    /// The batch ID.
    pub(crate) fn id(&self) -> &batch_gateway_core::batches::model::BatchId {
        &self.lease.batch
    }

    /// Whether the catalog clock passed the batch deadline.
    pub(crate) fn expired(&self) -> bool {
        self.observed.borrow().clock >= self.info.timestamps.expires_at
    }

    /// Whether the latest renewal saw an API cancellation.
    pub(crate) fn cancel_requested(&self) -> bool {
        self.info.status != BatchStatus::Cancelling
            && self.observed.borrow().status == BatchStatus::Cancelling
    }

    /// Whether dispatch must stop for a cancellation or the deadline.
    pub(crate) fn interrupted(&self) -> bool {
        self.cancel_requested() || self.expired()
    }

    /// The pass-through headers, opening them on first use.
    pub(crate) fn headers(&mut self) -> Option<&PassThroughHeaders> {
        if let Headers::Sealed(sealed) = &self.headers {
            let aad = sealing_aad(self.owner.tenant_id(), &self.lease.batch);
            self.headers = match sealed
                .as_ref()
                .map(|sealed| self.context.sealer.open(&aad, sealed))
            {
                Some(Ok(plain)) => match PassThroughHeaders::decode(&plain) {
                    Ok(headers) => Headers::Open(headers),
                    Err(error) => {
                        tracing::error!(error = %error, "pass-through headers are malformed");
                        Headers::Unavailable
                    }
                },
                Some(Err(error)) => {
                    tracing::error!(error = %error, "pass-through headers could not be opened");
                    Headers::Unavailable
                }
                None => {
                    tracing::error!("pass-through headers are missing");
                    Headers::Unavailable
                }
            };
        }
        match &self.headers {
            Headers::Open(headers) => Some(headers),
            Headers::Sealed(_) | Headers::Unavailable => None,
        }
    }

    /// Apply `transition`, recording the batch it leaves.
    async fn transition(&mut self, transition: Transition) -> Result<(), StepError> {
        self.info = self
            .context
            .ownership
            .transition(&self.lease, &transition)
            .await?;
        let counter = match self.info.status {
            BatchStatus::Completed => Some(Counter::BatchesCompleted),
            BatchStatus::Failed => Some(Counter::BatchesFailed),
            BatchStatus::Expired => Some(Counter::BatchesExpired),
            BatchStatus::Cancelled => Some(Counter::BatchesCancelled),
            BatchStatus::Validating
            | BatchStatus::InProgress
            | BatchStatus::Finalizing
            | BatchStatus::Cancelling => None,
        };
        if let Some(counter) = counter {
            self.terminated = true;
            self.context.metrics.add(counter, 1);
        }
        tracing::info!(status = %self.info.status, "batch status written");
        Ok(())
    }

    /// `validating`: expire, or ingest and start or fail.
    async fn validate(&mut self) -> Result<(), StepError> {
        if self.cancel_requested() {
            self.info.status = BatchStatus::Cancelling;
            return Ok(());
        }
        if self.expired() {
            return self.transition(Transition::ExpireUnstarted).await;
        }
        if self.headers().is_none() {
            let errors = vec![BatchErrorEntry {
                code: codes::HEADERS_UNAVAILABLE.to_owned(),
                message: codes::HEADERS_UNAVAILABLE_MESSAGE.to_owned(),
                param: None,
                line: None,
            }];
            return self.transition(Transition::Fail { errors }).await;
        }
        match ingest::ingest(self).await? {
            ingest::Ingested::Valid { total } => self.transition(Transition::Start { total }).await,
            ingest::Ingested::Invalid(errors) => self.transition(Transition::Fail { errors }).await,
        }
    }

    /// `in_progress`: dispatch, wait for results, then finalize; on the
    /// deadline, stop the remaining lines first.
    async fn progress(&mut self) -> Result<(), StepError> {
        if self.cancel_requested() {
            self.info.status = BatchStatus::Cancelling;
            return Ok(());
        }
        let ledger = Arc::clone(&self.context.ledger);
        if self.expired() {
            self.stop_unfinished(BATCH_EXPIRED, codes::BATCH_EXPIRED_MESSAGE)
                .await?;
            tracing::info!("batch deadline passed");
            return self.transition(Transition::Finalize).await;
        }
        let mut progress = ledger.progress(self.id()).await?;
        if progress.undispatched() > 0 {
            dispatch::pass(self).await?;
            progress = ledger.progress(self.id()).await?;
        }
        if progress.unfinished() == 0 {
            return self.transition(Transition::Finalize).await;
        }
        tokio::select! {
            () = tokio::time::sleep(self.context.settings.poll_interval) => {}
            _ = self.observed.changed() => {}
        }
        Ok(())
    }

    /// `finalizing`: write the files and finish as `completed`, or as
    /// `expired` when a line was stopped by the deadline.
    async fn finalize(&mut self) -> Result<(), StepError> {
        let (results, summary) = finalize::write(self).await?;
        let status = if summary.expired > 0 {
            TerminalStatus::Expired
        } else {
            TerminalStatus::Completed
        };
        self.transition(Transition::Finish { status, results })
            .await
    }

    /// `cancelling`: stop the remaining lines, write the files and finish
    /// as `cancelled`; a batch that never started has no files.
    async fn cancel(&mut self) -> Result<(), StepError> {
        if self.info.timestamps.in_progress_at.is_none() {
            return self
                .transition(Transition::Cancel {
                    results: BatchResults::default(),
                })
                .await;
        }
        self.stop_unfinished(BATCH_CANCELLED, codes::BATCH_CANCELLED_MESSAGE)
            .await?;
        tracing::info!("batch cancelled");
        let (results, _) = finalize::write(self).await?;
        self.transition(Transition::Cancel { results }).await
    }

    /// Finish every unfinished line with `code`, then cancel the submitted
    /// ones at the transport, so their late results find the lines done.
    async fn stop_unfinished(&self, code: &str, message: &str) -> Result<(), StepError> {
        let ledger = &self.context.ledger;
        let mut submitted = Vec::new();
        let mut after = None;
        loop {
            let page = ledger
                .submitted(self.id(), after, self.context.settings.chunk_size)
                .await?;
            let Some((last, _)) = page.last() else {
                break;
            };
            after = Some(*last);
            submitted.extend(
                page.iter()
                    .filter_map(|(_, id)| RequestId::new(id.as_str()).ok()),
            );
        }
        let failed = ledger.fail_unfinished(self.id(), code, message).await?;
        tracing::info!(
            failed,
            submitted = submitted.len(),
            code,
            "unfinished lines stopped"
        );
        let chunk = usize::try_from(self.context.settings.chunk_size).unwrap_or(usize::MAX);
        for ids in submitted.chunks(chunk.max(1)) {
            self.context.transports.results().cancel(ids).await?;
        }
        Ok(())
    }

    /// After a terminal status: delete the spilled bodies and the ledger,
    /// and, when this owner wrote the terminal status, any file it created
    /// that the batch does not reference, then forget its finalization
    /// attempt. Left-overs are swept by the gc role.
    async fn clean_up(&self) {
        let context = &self.context;
        if let Err(error) = context.spill.delete_batch(self.id()).await {
            tracing::warn!(error = %chain(&error), "deleting spilled bodies failed");
            return;
        }
        if let Err(error) = context.ledger.delete_lines(self.id()).await {
            tracing::warn!(error = %chain(&error), "deleting ledger lines failed");
            return;
        }
        if !self.terminated {
            return;
        }
        let referenced = [&self.info.output_file_id, &self.info.error_file_id];
        for file in &self.created_files {
            if referenced.iter().any(|id| id.as_ref() == Some(file)) {
                continue;
            }
            match context.files.delete(&self.owner, file).await {
                Ok(()) | Err(FileServiceError::NotFound) => {}
                Err(error) => {
                    tracing::warn!(file_id = %file, error = %chain(&error), "deleting unreferenced output failed");
                    return;
                }
            }
        }
        if let Err(error) = context
            .ownership
            .end_finalize_attempt(self.id(), self.lease.epoch)
            .await
        {
            tracing::warn!(error = %chain(&error), "forgetting finalization attempt failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::batch::{StepError, chain};

    #[test]
    fn chains_include_every_source() {
        let error = StepError::Files(
            batch_gateway_core::files::service::FileServiceError::Content(std::io::Error::other(
                "disk",
            )),
        );
        assert_eq!(chain(&error), "files: file content stream failed: disk");
    }
}
