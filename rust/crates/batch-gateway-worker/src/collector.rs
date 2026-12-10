//! Result collection: lease results from the shared result route, record
//! them in the ledger in one transaction per receive, and acknowledge every
//! delivery once that transaction committed.
//!
//! A checkpoint the ledger refuses as non-retryable is split: each result
//! is recorded on its own, and a result the ledger still refuses is
//! recorded as `invalid_response` instead, so one bad result cannot hold
//! back the others or come back forever.

use std::{collections::HashMap, sync::Arc, time::Instant};

use batch_gateway_core::{
    batches::{
        ledger::{
            BatchRequestId, DispatchToken, LedgerError, LineOutcome, LineResult, RecordedLine,
            ResponseBody,
        },
        model::BatchId,
    },
    files::catalog::BackendFailure,
};
use llm_d_async_producer::producer::{Delivery, Producer, ProducerError};
use tokio::sync::watch;

use crate::{
    batch::{StepError, chain},
    metrics::{Counter, Executions, TokenUsage},
    results::{INVALID_RESPONSE, outcome},
    worker::Context,
};

/// When the results of one receive arrived, and where the execution times
/// of the requests they answer are reported.
#[derive(Clone, Copy)]
struct Arrival<'a> {
    /// Arrival instant.
    at: Instant,
    /// Times the execution of answered requests.
    executions: &'a Executions,
}

/// Receive and record results until `stopped` turns true, reporting the
/// requests they answer to `executions`.
pub(crate) async fn run(
    context: Arc<Context>,
    executions: Executions,
    mut stopped: watch::Receiver<bool>,
) {
    let producer = context.transports.results();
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
        let arrival = Arrival {
            at: Instant::now(),
            executions: &executions,
        };
        context.metrics.add(
            Counter::ResultsReceived,
            u64::try_from(deliveries.len()).unwrap_or(u64::MAX),
        );
        let recorded = tokio::select! {
            recorded = record(&context, &deliveries, arrival) => recorded,
            never = renew_leases(&context, producer, &deliveries) => match never {},
        };
        match recorded {
            Ok(acks) => {
                let acked: Vec<&Delivery> = deliveries
                    .iter()
                    .zip(acks)
                    .filter_map(|(delivery, ack)| ack.then_some(delivery))
                    .collect();
                acknowledge(producer, &acked).await;
            }
            Err(error) => {
                tracing::warn!(error = %chain(&error), deliveries = deliveries.len(), "recording results failed, leaving them for redelivery");
                tokio::time::sleep(context.settings.retry_backoff).await;
            }
        }
    }
}

/// Keep the leases of `deliveries` alive while they are being recorded.
async fn renew_leases(
    context: &Context,
    producer: &dyn Producer,
    deliveries: &[Delivery],
) -> std::convert::Infallible {
    let interval = context.settings.result_lease / 3;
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
    /// Index of the delivery.
    delivery: usize,
    /// The line and generation it answers.
    result: LineResult,
    /// Spill key written for its body.
    spilled: Option<String>,
    /// Token usage of a 2xx response.
    usage: Option<TokenUsage>,
}

impl Parsed {
    /// `result` of delivery `delivery`, with the token usage of its body.
    fn new(delivery: usize, result: LineResult) -> Self {
        let usage = match &result.outcome {
            LineOutcome::Response {
                body: ResponseBody::Inline(body),
                ..
            } if result.outcome.is_completed() => TokenUsage::of(body),
            LineOutcome::Response { .. } | LineOutcome::Error { .. } => None,
        };
        Self {
            delivery,
            result,
            spilled: None,
            usage,
        }
    }
}

/// Message of a line whose result did not parse.
const UNPARSABLE_MESSAGE: &str = "the inference result could not be parsed";

/// Message of a line whose result the ledger refused.
const UNRECORDABLE_MESSAGE: &str = "the inference result could not be recorded";

/// Whether `error` would fail the same way on every attempt.
fn deterministic(error: &LedgerError) -> bool {
    match error {
        LedgerError::Backend(error) => error.failure == BackendFailure::NonRetryable,
    }
}

/// Map deliveries to ledger results, spill large bodies and record them.
/// Returns, per delivery, whether to acknowledge it. Spilled bodies that
/// were not recorded are deleted.
///
/// # Errors
///
/// A retryable failure; nothing was recorded and nothing is to be
/// acknowledged.
async fn record(
    context: &Context,
    deliveries: &[Delivery],
    arrival: Arrival<'_>,
) -> Result<Vec<bool>, StepError> {
    let mut acks = vec![true; deliveries.len()];
    let mut parsed = Vec::with_capacity(deliveries.len());
    for (index, delivery) in deliveries.iter().enumerate() {
        match &delivery.result {
            Err(unparsable) => {
                context.metrics.add(Counter::ResultsUnparsable, 1);
                let request_id = unparsable
                    .id
                    .as_ref()
                    .and_then(|id| id.as_str().parse::<BatchRequestId>().ok());
                let token = unparsable
                    .request_token
                    .as_ref()
                    .and_then(|token| token.as_str().parse::<DispatchToken>().ok());
                tracing::warn!(
                    request_id = unparsable.id.as_ref().map(|id| id.as_str()),
                    request_token = unparsable.request_token.as_ref().map(|token| token.as_str()),
                    error = %chain(unparsable),
                    "unparsable result"
                );
                if let (Some(request_id), Some(token)) = (request_id, token) {
                    parsed.push(Parsed::new(
                        index,
                        LineResult {
                            request_id,
                            token,
                            outcome: LineOutcome::Error {
                                code: INVALID_RESPONSE.to_owned(),
                                message: UNPARSABLE_MESSAGE.to_owned(),
                            },
                        },
                    ));
                }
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
                parsed.push(Parsed::new(
                    index,
                    LineResult {
                        outcome: outcome(message, &request_id),
                        request_id,
                        token,
                    },
                ));
            }
        }
    }
    spill(context, &mut parsed).await?;
    let results: Vec<LineResult> = parsed.iter().map(|parsed| parsed.result.clone()).collect();
    match context.ledger.checkpoint(&results).await {
        Ok(recorded) => {
            settle(context, &parsed, &recorded, arrival).await;
            Ok(acks)
        }
        Err(error) if deterministic(&error) => {
            tracing::warn!(error = %chain(&error), results = parsed.len(), "checkpoint refused, recording results one by one");
            let alone = parsed.len() == 1;
            for one in parsed {
                let index = one.delivery;
                let acked = if alone {
                    record_substitute(context, one, &error, arrival).await
                } else {
                    record_one(context, one, arrival).await
                };
                if !acked && let Some(ack) = acks.get_mut(index) {
                    *ack = false;
                }
            }
            Ok(acks)
        }
        Err(error) => {
            discard_spills(context, parsed.iter().filter_map(|p| p.spilled.as_deref())).await;
            Err(error.into())
        }
    }
}

/// Count the outcome of a checkpoint, record the per-model metrics of the
/// results it recorded, which arrived at `arrival`, and delete the
/// spilled bodies of results it did not record.
async fn settle(
    context: &Context,
    parsed: &[Parsed],
    recorded: &[Option<RecordedLine>],
    arrival: Arrival<'_>,
) {
    let metrics = &context.metrics;
    let mut kept = 0_u64;
    let mut orphaned = Vec::new();
    for (parsed, recorded) in parsed.iter().zip(recorded) {
        if let Some(line) = recorded {
            kept = kept.saturating_add(1);
            let model = line.model.as_deref();
            arrival
                .executions
                .answered(&line.batch, &parsed.result.request_id, arrival.at);
            if !parsed.result.outcome.is_completed() {
                metrics.request_errors(model, 1);
            } else if let Some(usage) = parsed.usage {
                metrics.tokens(model, usage);
            }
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
}

/// Record one result on its own. Returns whether to acknowledge it.
async fn record_one(context: &Context, one: Parsed, arrival: Arrival<'_>) -> bool {
    match context
        .ledger
        .checkpoint(std::slice::from_ref(&one.result))
        .await
    {
        Ok(recorded) => {
            settle(context, std::slice::from_ref(&one), &recorded, arrival).await;
            true
        }
        Err(error) if deterministic(&error) => {
            record_substitute(context, one, &error, arrival).await
        }
        Err(error) => {
            tracing::warn!(request_id = %one.result.request_id, error = %chain(&error), "recording a result failed, leaving it for redelivery");
            discard_spills(context, one.spilled.as_deref().into_iter()).await;
            false
        }
    }
}

/// Record `one`, which the ledger refused with `refusal`, as an
/// `invalid_response` error. Returns whether to acknowledge it.
async fn record_substitute(
    context: &Context,
    one: Parsed,
    refusal: &LedgerError,
    arrival: Arrival<'_>,
) -> bool {
    tracing::warn!(request_id = %one.result.request_id, error = %chain(refusal), "result refused by the ledger, recording it as invalid_response");
    discard_spills(context, one.spilled.as_deref().into_iter()).await;
    let substitute = Parsed::new(
        one.delivery,
        LineResult {
            outcome: LineOutcome::Error {
                code: INVALID_RESPONSE.to_owned(),
                message: UNRECORDABLE_MESSAGE.to_owned(),
            },
            ..one.result
        },
    );
    match context
        .ledger
        .checkpoint(std::slice::from_ref(&substitute.result))
        .await
    {
        Ok(recorded) => {
            settle(
                context,
                std::slice::from_ref(&substitute),
                &recorded,
                arrival,
            )
            .await;
            true
        }
        Err(error) => {
            tracing::error!(request_id = %substitute.result.request_id, error = %chain(&error), "recording a substitute result failed, leaving it for redelivery");
            false
        }
    }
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
                &context.random,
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

/// Acknowledge `deliveries`.
async fn acknowledge(producer: &dyn Producer, deliveries: &[&Delivery]) {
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
