//! Result collection: lease results from the shared result route, record
//! them in the ledger in one transaction per receive, and acknowledge every
//! delivery once that transaction committed.

use std::{collections::HashMap, sync::Arc};

use batch_gateway_core::batches::{
    ledger::{BatchRequestId, DispatchToken, LineOutcome, LineResult, ResponseBody},
    model::BatchId,
};
use llm_d_async_producer::producer::{Delivery, Producer, ProducerError};
use tokio::sync::watch;

use crate::{
    batch::{StepError, chain},
    metrics::Counter,
    results::outcome,
    worker::Context,
};

/// Receive and record results until `stopped` turns true.
pub(crate) async fn run(context: Arc<Context>, mut stopped: watch::Receiver<bool>) {
    let producer = Arc::clone(context.transports.results());
    loop {
        let received = tokio::select! {
            biased;
            _ = stopped.wait_for(|stop| *stop) => return,
            received = producer.receive(context.settings.receive_batch, context.settings.receive_wait) => received,
        };
        if let Some(error) = &received.error {
            tracing::warn!(error = %chain(error), "receiving results failed");
        }
        if received.deliveries.is_empty() {
            if received.error.is_some() {
                tokio::time::sleep(context.settings.retry_backoff).await;
            }
            continue;
        }
        let deliveries = received.deliveries;
        context.metrics.add(
            Counter::ResultsReceived,
            u64::try_from(deliveries.len()).unwrap_or(u64::MAX),
        );
        let recorded = tokio::select! {
            recorded = record(&context, &deliveries) => recorded,
            () = renew_leases(&context, producer.as_ref(), &deliveries) => Ok(()),
        };
        match recorded {
            Ok(()) => acknowledge(producer.as_ref(), &deliveries).await,
            Err(error) => {
                tracing::warn!(error = %chain(&error), deliveries = deliveries.len(), "recording results failed, leaving them for redelivery");
                tokio::time::sleep(context.settings.retry_backoff).await;
            }
        }
    }
}

/// Keep the leases of `deliveries` alive while they are being recorded.
async fn renew_leases(context: &Context, producer: &dyn Producer, deliveries: &[Delivery]) {
    let interval = context.result_lease / 3;
    loop {
        tokio::time::sleep(interval).await;
        for delivery in deliveries {
            if let Err(error) = producer.renew(&delivery.lease).await {
                tracing::warn!(error = %chain(&error), "renewing a result lease failed");
            }
        }
    }
}

/// A parsed result of a delivery.
struct Parsed {
    /// The line and generation it answers.
    result: LineResult,
    /// Spill key written for its body.
    spilled: Option<String>,
}

/// Map deliveries to ledger results, spill large bodies and record them in
/// one checkpoint. Spilled bodies that were not recorded are deleted.
async fn record(context: &Context, deliveries: &[Delivery]) -> Result<(), StepError> {
    let mut parsed = Vec::with_capacity(deliveries.len());
    for delivery in deliveries {
        match &delivery.result {
            Err(unparsable) => {
                context.metrics.add(Counter::ResultsUnparsable, 1);
                tracing::warn!(
                    request_id = unparsable.id.as_ref().map(|id| id.as_str()),
                    request_token = unparsable.request_token.as_ref().map(|token| token.as_str()),
                    error = %chain(unparsable),
                    "discarding unparsable result"
                );
            }
            Ok(message) => {
                let request_id = message.id.as_str().parse::<BatchRequestId>().ok();
                let token = message
                    .request_token
                    .as_ref()
                    .and_then(|token| token.as_str().parse::<DispatchToken>().ok());
                let (Some(request_id), Some(token)) = (request_id, token) else {
                    context.metrics.add(Counter::ResultsDiscarded, 1);
                    tracing::warn!(
                        request_id = message.id.as_str(),
                        "discarding result of an unknown request"
                    );
                    continue;
                };
                parsed.push(Parsed {
                    result: LineResult {
                        outcome: outcome(message, &request_id),
                        request_id,
                        token,
                    },
                    spilled: None,
                });
            }
        }
    }
    spill(context, &mut parsed).await?;
    let results: Vec<LineResult> = parsed.iter().map(|parsed| parsed.result.clone()).collect();
    let checkpointed = context.ledger.checkpoint(&results).await;
    let recorded = match checkpointed {
        Ok(recorded) => recorded,
        Err(error) => {
            discard_spills(context, parsed.iter().filter_map(|p| p.spilled.as_deref())).await;
            return Err(error.into());
        }
    };
    let mut kept = 0_u64;
    let mut orphaned = Vec::new();
    for (parsed, recorded) in parsed.iter().zip(recorded) {
        if recorded {
            kept = kept.saturating_add(1);
        } else {
            orphaned.extend(parsed.spilled.as_deref());
            tracing::debug!(request_id = %parsed.result.request_id, request_token = %parsed.result.token, "discarding duplicate or stale result");
        }
    }
    discard_spills(context, orphaned.into_iter()).await;
    context.metrics.add(Counter::ResultsRecorded, kept);
    context.metrics.add(
        Counter::ResultsDiscarded,
        u64::try_from(parsed.len())
            .unwrap_or(u64::MAX)
            .saturating_sub(kept),
    );
    Ok(())
}

/// Move bodies above the spill threshold to the byte store. Results of
/// lines that no open batch is waiting for are left inline; the checkpoint
/// discards them.
async fn spill(context: &Context, parsed: &mut [Parsed]) -> Result<(), StepError> {
    let large: Vec<usize> = parsed
        .iter()
        .enumerate()
        .filter(|(_, parsed)| {
            matches!(&parsed.result.outcome, LineOutcome::Response { body: ResponseBody::Inline(body), .. } if body.len() > context.settings.spill_threshold)
        })
        .map(|(index, _)| index)
        .collect();
    if large.is_empty() {
        return Ok(());
    }
    let keys: Vec<(BatchRequestId, DispatchToken)> = large
        .iter()
        .filter_map(|index| parsed.get(*index))
        .map(|parsed| {
            (
                parsed.result.request_id.clone(),
                parsed.result.token.clone(),
            )
        })
        .collect();
    let batches: Vec<Option<BatchId>> = context.ledger.locate(&keys).await?;
    let located: HashMap<usize, BatchId> = large
        .into_iter()
        .zip(batches)
        .filter_map(|(index, batch)| batch.map(|batch| (index, batch)))
        .collect();
    for (index, batch) in located {
        let Some(entry) = parsed.get_mut(index) else {
            continue;
        };
        let LineOutcome::Response { body, .. } = &mut entry.result.outcome else {
            continue;
        };
        let ResponseBody::Inline(bytes) = body else {
            continue;
        };
        let key = match context
            .spill
            .put(
                &batch,
                &entry.result.request_id,
                bytes.clone(),
                context.random.as_ref(),
            )
            .await
        {
            Ok(key) => key,
            Err(error) => {
                discard_spills(context, parsed.iter().filter_map(|p| p.spilled.as_deref())).await;
                return Err(error.into());
            }
        };
        context.metrics.add(Counter::BodiesSpilled, 1);
        *body = ResponseBody::Spilled(key.clone());
        entry.spilled = Some(key);
    }
    Ok(())
}

/// Delete spilled bodies that were not recorded.
async fn discard_spills<'a>(context: &Context, keys: impl Iterator<Item = &'a str>) {
    for key in keys {
        if let Err(error) = context.spill.delete(key).await {
            tracing::warn!(error = %chain(&error), "deleting an unrecorded spilled body failed");
        }
    }
}

/// Acknowledge every delivery.
async fn acknowledge(producer: &dyn Producer, deliveries: &[Delivery]) {
    for delivery in deliveries {
        match producer.ack(&delivery.lease).await {
            Ok(()) => {}
            Err(ProducerError::OwnershipLost) => {
                tracing::warn!(
                    "result lease lapsed before acknowledgement, it will be delivered again"
                );
            }
            Err(error) => tracing::warn!(error = %chain(&error), "acknowledging a result failed"),
        }
    }
}
