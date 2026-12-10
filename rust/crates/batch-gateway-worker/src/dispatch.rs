//! Dispatch: submit a batch's undispatched lines through llm-d-async in
//! ordinal chunks.
//!
//! A line's token is persisted (`pending` or `assigned` to `assigned`)
//! before its request is submitted under it, so the ledger always knows
//! every generation that may be queued. A token is submitted again only
//! when this owner knows the last submission under it was not refused:
//!
//! ```text
//! line as read        what this owner knows           before submitting
//! pending             -                               assign a new token
//! assigned, token T   T assigned by this owner, and   submit T again
//!                     no submission under T refused
//! assigned, token T   anything else: a refusal, a     replace T with a new token,
//!                     restart, a previous owner       or fail the line with
//!                                                     dispatch_failed once its
//!                                                     attempts are used up
//! ```
//!
//! A refused submission may leave the token's enqueue guard set without
//! queueing the request, so a same-token retry would be reported enqueued
//! while nothing is queued; an owner that took over cannot tell whether
//! that happened, so it never reuses a token it did not submit itself. The
//! only write after a submission moves confirmed lines to `enqueued`,
//! conditional on their token, so a crash or shutdown at any point leaves
//! lines `assigned` for the next pass to give new tokens. The cost is a
//! possible duplicate inference of requests in flight at the crash, whose
//! results are discarded as stale.
//!
//! A chunk with an unknown outcome ends the pass, and passes pause with
//! exponential backoff while the transport keeps failing that way.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::{Duration, SystemTime},
};

use batch_gateway_core::{
    batches::ledger::{BatchRequestId, DispatchLine, DispatchToken, Enqueued, TokenAssignment},
    files::service::FileServiceError,
};
use llm_d_async_producer::{
    producer::{Producer as _, ProducerError, SubmitOutcome},
    wire::{Request, RequestId, RequestToken, UnixSeconds},
};
use serde_json::value::RawValue;
use tokio::time::Instant;
use tracing::Instrument as _;

use crate::{
    batch::{BatchRun, StepError, chain},
    codes,
    input::{InputLine, InputLines, LineContent, body},
    metrics::Counter,
    routing::no_route_message,
    trace,
};

/// What one owner remembers about a batch's dispatch between passes.
#[derive(Debug, Default)]
pub(crate) struct DispatchState {
    /// Tokens this owner assigned and may submit again, by ordinal.
    reusable: HashMap<u64, DispatchToken>,
    /// Bodies of lines to submit again, by ordinal.
    bodies: HashMap<u64, Box<RawValue>>,
    /// Bytes held in `bodies`.
    body_bytes: usize,
    /// Pause after the latest pass that ended on an unknown outcome.
    backoff: Duration,
    /// No pass starts before this instant.
    resume_at: Option<Instant>,
}

impl DispatchState {
    /// Keep `body` for line `ordinal` if it fits in `capacity` bytes.
    fn keep_body(&mut self, ordinal: u64, body: Box<RawValue>, capacity: usize) {
        self.take_body(ordinal);
        let len = body.get().len();
        if self.body_bytes.saturating_add(len) <= capacity {
            self.body_bytes = self.body_bytes.saturating_add(len);
            self.bodies.insert(ordinal, body);
        }
    }

    /// Take the kept body of line `ordinal`.
    fn take_body(&mut self, ordinal: u64) -> Option<Box<RawValue>> {
        let body = self.bodies.remove(&ordinal)?;
        self.body_bytes = self.body_bytes.saturating_sub(body.get().len());
        Some(body)
    }

    /// Forget line `ordinal`.
    fn forget(&mut self, ordinal: u64) {
        self.reusable.remove(&ordinal);
        self.take_body(ordinal);
    }

    /// A pass ended on an unknown outcome: pause, doubling the pause each
    /// time, from `first` up to `max`.
    fn pause(&mut self, first: Duration, max: Duration) {
        self.backoff = if self.backoff.is_zero() {
            first
        } else {
            self.backoff.saturating_mul(2).min(max)
        };
        self.resume_at = Some(Instant::now() + self.backoff);
    }

    /// A pass went through.
    fn resume(&mut self) {
        self.backoff = Duration::ZERO;
        self.resume_at = None;
    }
}

/// A line ready to submit.
struct Ready {
    /// Ledger ordinal.
    ordinal: u64,
    /// Ledger request identifier.
    request_id: BatchRequestId,
    /// The model the line names.
    model: Option<String>,
    /// Its token.
    token: DispatchToken,
    /// Router queue.
    queue: usize,
    /// The request.
    request: Request,
}

/// Lines to fail, grouped by error, with the model of each.
#[derive(Default)]
struct Failures(BTreeMap<(&'static str, String), Vec<FailedLine>>);

/// A line to fail.
struct FailedLine {
    /// Ledger ordinal.
    ordinal: u64,
    /// The model the line names.
    model: Option<String>,
}

impl Failures {
    /// Fail line `ordinal` of `model` with `code` and `message`.
    fn add(&mut self, code: &'static str, message: String, ordinal: u64, model: Option<String>) {
        self.0
            .entry((code, message))
            .or_default()
            .push(FailedLine { ordinal, model });
    }

    /// Record every failure and count it as a request error of its model.
    async fn record(self, run: &mut BatchRun<'_>) -> Result<(), StepError> {
        for ((code, message), lines) in self.0 {
            let ordinals: Vec<u64> = lines.iter().map(|line| line.ordinal).collect();
            run.context
                .ledger
                .fail_lines(run.id(), &ordinals, code, &message)
                .await?;
            for FailedLine { ordinal, model } in lines {
                run.context.metrics.request_errors(model.as_deref(), 1);
                run.dispatch.forget(ordinal);
            }
        }
        Ok(())
    }
}

/// Request bodies read from the input file in ordinal order.
struct Bodies {
    /// Request lines of the input file; `None` when the file is gone.
    lines: Option<InputLines>,
    /// A line read past the one asked for.
    ahead: Option<InputLine>,
}

impl Bodies {
    /// The body of line `ordinal`, reading forward; `None` when the line is
    /// missing or unusable.
    async fn body(&mut self, ordinal: u64) -> Result<Option<Box<RawValue>>, FileServiceError> {
        let Some(lines) = &mut self.lines else {
            return Ok(None);
        };
        loop {
            let line = match self.ahead.take() {
                Some(line) => line,
                None => match lines.next().await? {
                    Some(line) => line,
                    None => return Ok(None),
                },
            };
            if line.ordinal < ordinal {
                continue;
            }
            if line.ordinal > ordinal {
                self.ahead = Some(line);
                return Ok(None);
            }
            return Ok(match line.content {
                LineContent::Bytes(bytes) => body(&bytes),
                LineContent::TooLarge => None,
            });
        }
    }
}

/// How a chunk ended.
enum Next {
    /// Continue after this ordinal.
    After(u64),
    /// An outcome was unknown: pause before the next pass.
    Pause,
    /// Stop the pass.
    Stop,
}

/// Submit every undispatched line once, in ordinal chunks. Returns early
/// when the batch is cancelled or past its deadline, or after a chunk with
/// an unknown outcome; does nothing while paused after one.
pub(crate) async fn pass(run: &mut BatchRun<'_>) -> Result<(), StepError> {
    if run.dispatch.resume_at.is_some_and(|at| Instant::now() < at) {
        return Ok(());
    }
    let mut bodies = None;
    let mut after = None;
    loop {
        if run.interrupted() {
            return Ok(());
        }
        let lines = run
            .context
            .ledger
            .dispatchable(run.id(), after, run.context.settings.chunk_size)
            .await?;
        if lines.is_empty() {
            run.dispatch.resume();
            return Ok(());
        }
        let span = tracing::info_span!("dispatch", lines = lines.len());
        match chunk(run, &mut bodies, lines).instrument(span).await? {
            Next::After(last) => after = Some(last),
            Next::Pause => {
                let settings = &run.context.settings;
                let (first, max) = (settings.retry_backoff, settings.max_retry_backoff);
                run.dispatch.pause(first, max);
                return Ok(());
            }
            Next::Stop => return Ok(()),
        }
    }
}

/// Open the input file for reading bodies.
async fn open(run: &BatchRun<'_>) -> Result<Bodies, StepError> {
    match run
        .context
        .files
        .content(&run.owner, &run.info.input_file_id)
        .await
    {
        Ok(download) => Ok(Bodies {
            lines: Some(InputLines::new(
                download.content,
                run.context.settings.ingest.max_line_bytes,
            )),
            ahead: None,
        }),
        Err(FileServiceError::NotFound) => Ok(Bodies {
            lines: None,
            ahead: None,
        }),
        Err(error) => Err(error.into()),
    }
}

/// The body of line `ordinal`: kept from an earlier pass, or read from the
/// input file, opening it on first use.
async fn line_body(
    run: &mut BatchRun<'_>,
    bodies: &mut Option<Bodies>,
    ordinal: u64,
) -> Result<Option<Box<RawValue>>, StepError> {
    if let Some(body) = run.dispatch.take_body(ordinal) {
        return Ok(Some(body));
    }
    let reader = match bodies {
        Some(reader) => reader,
        None => bodies.insert(open(run).await?),
    };
    Ok(reader.body(ordinal).await?)
}

/// Submit one chunk of `lines`, up to the chunk byte budget.
async fn chunk(
    run: &mut BatchRun<'_>,
    bodies: &mut Option<Bodies>,
    lines: Vec<DispatchLine>,
) -> Result<Next, StepError> {
    let context = run.context;
    let settings = &context.settings;
    let mut failures = Failures::default();
    let Some(mut last) = lines.last().map(|line| line.ordinal) else {
        return Ok(Next::Stop);
    };
    let Some(base_headers) = run.headers()?.map(|headers| {
        headers
            .iter()
            .map(|(name, value)| (name.to_owned(), value.expose().to_owned()))
            .collect::<BTreeMap<String, String>>()
    }) else {
        for line in lines {
            failures.add(
                codes::HEADERS_UNAVAILABLE,
                codes::HEADERS_UNAVAILABLE_MESSAGE.to_owned(),
                line.ordinal,
                line.model,
            );
        }
        failures.record(run).await?;
        return Ok(Next::After(last));
    };
    if run.expired() {
        return Ok(Next::Stop);
    }
    let created = UnixSeconds::from_system_time(SystemTime::now());
    let mut fields = BTreeMap::new();
    if let Some(trace) = trace::outgoing(&tracing::Span::current(), run.trace_context.as_ref()) {
        trace.insert_into(&mut fields);
    }
    let mut assignments = Vec::new();
    let mut ready = Vec::new();
    let mut bytes = 0_usize;
    for line in lines {
        if bytes >= settings.max_chunk_bytes {
            break;
        }
        last = line.ordinal;
        let Some(route) = context.router.route(line.model.as_deref()) else {
            context.metrics.add(Counter::LinesFailedUnrouted, 1);
            failures.add(
                codes::MODEL_NOT_FOUND,
                no_route_message(line.model.as_deref()),
                line.ordinal,
                line.model,
            );
            continue;
        };
        let Some(payload) = line_body(run, bodies, line.ordinal).await? else {
            failures.add(
                codes::INPUT_FILE_UNAVAILABLE,
                codes::INPUT_FILE_UNAVAILABLE_MESSAGE.to_owned(),
                line.ordinal,
                line.model,
            );
            continue;
        };
        let token = match &line.token {
            Some(token) if run.dispatch.reusable.get(&line.ordinal) == Some(token) => token.clone(),
            Some(_) if line.attempts >= settings.max_submit_attempts => {
                failures.add(
                    codes::DISPATCH_FAILED,
                    codes::DISPATCH_FAILED_MESSAGE.to_owned(),
                    line.ordinal,
                    line.model,
                );
                continue;
            }
            current => {
                let next = DispatchToken::generate(&context.random)?;
                assignments.push(TokenAssignment {
                    ordinal: line.ordinal,
                    current: current.clone(),
                    next: next.clone(),
                });
                next
            }
        };
        bytes = bytes.saturating_add(payload.get().len());
        let mut headers = base_headers.clone();
        context
            .router
            .apply_headers(route, run.owner.tenant_id(), &mut headers);
        headers.extend(fields.clone());
        ready.push(Ready {
            ordinal: line.ordinal,
            request_id: line.request_id.clone(),
            model: line.model.clone(),
            queue: route.queue,
            request: Request {
                id: RequestId::new(line.request_id.as_str()).map_err(StepError::RequestId)?,
                token: wire_token(&token)?,
                created,
                deadline: UnixSeconds(run.info.timestamps.expires_at),
                payload: Some(payload),
                metadata: fields.clone(),
                headers,
                endpoint: Some(run.info.endpoint.as_str().to_owned()),
                model: line.model,
            },
            token,
        });
    }
    failures.record(run).await?;
    let renewed: HashSet<u64> = assignments.iter().map(|a| a.ordinal).collect();
    let assigned: HashSet<u64> = context
        .ledger
        .assign(run.id(), &assignments)
        .await?
        .into_iter()
        .collect();
    ready.retain(|line| {
        let kept = !renewed.contains(&line.ordinal) || assigned.contains(&line.ordinal);
        if !kept {
            run.dispatch.forget(line.ordinal);
        }
        kept
    });
    for line in &ready {
        run.dispatch
            .reusable
            .insert(line.ordinal, line.token.clone());
    }
    submit(run, ready, last).await
}

/// The wire token of `token`.
fn wire_token(token: &DispatchToken) -> Result<RequestToken, StepError> {
    token.as_str().parse().map_err(StepError::Token)
}

/// The line a request of a [`QueueChunk`] belongs to.
struct ChunkLine {
    /// Ledger ordinal.
    ordinal: u64,
    /// Its token.
    token: DispatchToken,
    /// Ledger request identifier.
    request_id: BatchRequestId,
    /// The model the line names.
    model: Option<String>,
}

/// Requests of one queue and the lines they belong to.
#[derive(Default)]
struct QueueChunk {
    /// The requests.
    requests: Vec<Request>,
    /// The line of each request.
    lines: Vec<ChunkLine>,
}

/// Submit `ready`, one call per queue, and record the outcomes. `last` is
/// the last ordinal the chunk handled.
async fn submit(run: &mut BatchRun<'_>, ready: Vec<Ready>, last: u64) -> Result<Next, StepError> {
    let context = run.context;
    let mut queues: BTreeMap<usize, QueueChunk> = BTreeMap::new();
    for line in ready {
        let queue = queues.entry(line.queue).or_default();
        queue.requests.push(line.request);
        queue.lines.push(ChunkLine {
            ordinal: line.ordinal,
            token: line.token,
            request_id: line.request_id,
            model: line.model,
        });
    }
    let cache = context.settings.body_cache_bytes;
    let mut enqueued = Vec::new();
    let mut next = Next::After(last);
    let mut failed = None;
    for (
        queue,
        QueueChunk {
            mut requests,
            lines,
        },
    ) in queues
    {
        let submitted_at = std::time::Instant::now();
        let outcomes = match context.transports.queue(queue) {
            Some(producer) if matches!(next, Next::After(_)) && failed.is_none() => {
                match producer.submit_many(&requests).await {
                    Ok(outcomes) => outcomes,
                    Err(error @ ProducerError::InvalidRequest { .. }) => {
                        tracing::warn!(error = %chain(&error), "transport refused the requests");
                        next = Next::Stop;
                        Vec::new()
                    }
                    Err(error) => {
                        failed = Some(StepError::from(error));
                        Vec::new()
                    }
                }
            }
            Some(_) | None => Vec::new(),
        };
        let mut outcomes = outcomes.into_iter();
        for (request, line) in requests.iter_mut().zip(lines) {
            let ChunkLine {
                ordinal,
                token,
                request_id,
                model,
            } = line;
            match outcomes.next() {
                Some(SubmitOutcome::Enqueued) => {
                    run.executions
                        .submitted(run.id(), request_id, model, submitted_at);
                    enqueued.push(Enqueued { ordinal, token });
                    continue;
                }
                Some(SubmitOutcome::Unknown(error)) => {
                    context.metrics.add(Counter::SubmitsUnknown, 1);
                    tracing::warn!(request_id = %request.id, error = %chain(error.as_ref()), "submission outcome unknown");
                    next = Next::Pause;
                }
                Some(SubmitOutcome::Rejected(error)) => {
                    context.metrics.add(Counter::SubmitsRejected, 1);
                    tracing::warn!(request_id = %request.id, error = %chain(error.as_ref()), "submission rejected");
                    run.dispatch.reusable.remove(&ordinal);
                }
                None => {}
            }
            if let Some(payload) = request.payload.take() {
                run.dispatch.keep_body(ordinal, payload, cache);
            }
        }
    }
    let moved = context.ledger.mark_enqueued(run.id(), &enqueued).await?;
    context.metrics.add(Counter::RequestsEnqueued, moved);
    for line in &enqueued {
        run.dispatch.forget(line.ordinal);
    }
    match failed {
        Some(error) => Err(error),
        None => Ok(next),
    }
}
