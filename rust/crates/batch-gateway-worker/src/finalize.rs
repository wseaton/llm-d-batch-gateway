//! Output files: the ledger's finished lines, in input order, as an output
//! file of responses and an error file of errors.
//!
//! The owner records a finalization attempt before creating files, so files
//! of an attempt whose batch ended up referencing others can be found and
//! deleted by the gc role.

use std::{io, sync::Arc};

use batch_gateway_core::{
    batches::{
        ledger::{BatchLedger, FinishedKind, LedgerSummary, LineOutcome, ResponseBody},
        model::{BatchId, RequestCounts},
        ownership::BatchResults,
    },
    files::{
        contracts::FilePurpose,
        model::{FileId, FileStream},
        service::NewFileContent,
    },
};
use bytes::Bytes;
use futures::StreamExt as _;

use crate::{
    batch::{BatchRun, StepError},
    metrics::Counter,
    output::write_line,
    spill::SpillStore,
};

/// Name of the output file of `batch`.
pub(crate) fn output_filename(batch: &BatchId) -> String {
    format!("batch_output_{batch}.jsonl")
}

/// Name of the error file of `batch`.
pub(crate) fn error_filename(batch: &BatchId) -> String {
    format!("batch_error_{batch}.jsonl")
}

/// Record the attempt, then create the output and error files of a batch
/// whose lines are all done. A file with no lines is not created.
pub(crate) async fn write(run: &mut BatchRun) -> Result<(BatchResults, LedgerSummary), StepError> {
    let context = Arc::clone(&run.context);
    context.ownership.begin_finalize_attempt(&run.lease).await?;
    let summary = context.ledger.summary(run.id()).await?;
    let output_file_id = if summary.responses > 0 {
        Some(create(run, FinishedKind::Responses).await?)
    } else {
        None
    };
    let error_file_id = if summary.errors > 0 {
        Some(create(run, FinishedKind::Errors).await?)
    } else {
        None
    };
    let results = BatchResults {
        output_file_id,
        error_file_id,
        counts: RequestCounts {
            total: summary.total,
            completed: summary.completed,
            failed: summary.failed(),
        },
    };
    Ok((results, summary))
}

/// Create the file of `kind` for the batch owner.
async fn create(run: &mut BatchRun, kind: FinishedKind) -> Result<FileId, StepError> {
    let context = &run.context;
    let filename = match kind {
        FinishedKind::Responses => output_filename(run.id()),
        FinishedKind::Errors => error_filename(run.id()),
    };
    let content = lines(
        Arc::clone(&context.ledger),
        context.spill.clone(),
        run.id().clone(),
        kind,
        context.settings.page_size,
    );
    let file = context
        .files
        .create_file(
            &run.owner,
            NewFileContent {
                filename,
                purpose: FilePurpose::BatchOutput,
                expires_after: Some(
                    run.info
                        .output_expires_after
                        .unwrap_or(context.settings.output_expiration),
                ),
                size: None,
            },
            content,
        )
        .await?;
    context.metrics.add(Counter::OutputFilesCreated, 1);
    tracing::info!(file_id = %file.id, bytes = file.bytes, kind = ?kind, "output file created");
    run.created_files.push(file.id.clone());
    Ok(file.id)
}

/// The finished lines of `kind`, page by page, as file content.
fn lines(
    ledger: Arc<dyn BatchLedger>,
    spill: SpillStore,
    batch: BatchId,
    kind: FinishedKind,
    page_size: u32,
) -> FileStream<io::Error> {
    futures::stream::try_unfold(Some(None), move |cursor: Option<Option<u64>>| {
        let ledger = Arc::clone(&ledger);
        let spill = spill.clone();
        let batch = batch.clone();
        async move {
            let Some(after) = cursor else {
                return Ok(None);
            };
            let page = ledger
                .finished(&batch, kind, after, page_size)
                .await
                .map_err(io::Error::other)?;
            let Some(last) = page.last().map(|line| line.ordinal) else {
                return Ok(None);
            };
            let mut out = Vec::new();
            for line in &page {
                let spilled = match &line.outcome {
                    LineOutcome::Response {
                        body: ResponseBody::Spilled(key),
                        ..
                    } => Some(spill.get(key).await.map_err(io::Error::other)?),
                    LineOutcome::Response { .. } | LineOutcome::Error { .. } => None,
                };
                write_line(&mut out, line, spilled.as_deref()).map_err(io::Error::other)?;
            }
            let full = u32::try_from(page.len()).is_ok_and(|len| len >= page_size);
            Ok(Some((Bytes::from(out), full.then_some(Some(last)))))
        }
    })
    .boxed()
}
