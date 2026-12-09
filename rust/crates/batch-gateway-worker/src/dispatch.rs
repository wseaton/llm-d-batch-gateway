//! Dispatch: submit a batch's undispatched lines through llm-d-async in
//! ordinal chunks.
//!
//! A line's token is persisted (`pending` to `assigned`) before its request
//! is submitted, so a restart resubmits the same generation. A confirmed
//! submission moves it to `enqueued`; an unknown outcome is retried with
//! the same token; a rejection draws a new token until the attempts run
//! out.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::SystemTime,
};

use batch_gateway_core::{
    batches::ledger::{DispatchLine, DispatchToken, Enqueued, TokenAssignment},
    files::service::FileServiceError,
};
use llm_d_async_producer::{
    producer::{ProducerError, SubmitOutcome},
    wire::{Request, RequestId, RequestToken, UnixSeconds},
};
use serde_json::value::RawValue;

use crate::{
    batch::{BatchRun, StepError, chain},
    codes,
    input::{InputLines, LineContent, body},
    metrics::Counter,
    routing::no_route_message,
};

/// A line ready to submit.
struct Ready {
    /// The ledger line.
    line: DispatchLine,
    /// Its current token.
    token: DispatchToken,
    /// Router queue.
    queue: usize,
    /// The request.
    request: Request,
}

/// Lines to fail, grouped by error.
#[derive(Default)]
struct Failures(BTreeMap<(&'static str, String), Vec<u64>>);

impl Failures {
    /// Fail line `ordinal` with `code` and `message`.
    fn add(&mut self, code: &'static str, message: String, ordinal: u64) {
        self.0.entry((code, message)).or_default().push(ordinal);
    }

    /// Record every failure.
    async fn record(self, run: &BatchRun) -> Result<(), StepError> {
        for ((code, message), ordinals) in self.0 {
            run.context
                .ledger
                .fail_lines(run.id(), &ordinals, code, &message)
                .await?;
        }
        Ok(())
    }
}

/// Request bodies read from the input file in ordinal order.
struct Bodies {
    /// Request lines of the input file.
    lines: Option<InputLines>,
}

impl Bodies {
    /// The body of line `ordinal`, reading forward; `None` when the line is
    /// missing or unusable.
    async fn body(&mut self, ordinal: u64) -> Result<Option<Box<RawValue>>, FileServiceError> {
        let Some(lines) = &mut self.lines else {
            return Ok(None);
        };
        while let Some(line) = lines.next().await? {
            if line.ordinal < ordinal {
                continue;
            }
            if line.ordinal > ordinal {
                return Ok(None);
            }
            return Ok(match line.content {
                LineContent::Bytes(bytes) => body(&bytes),
                LineContent::TooLarge => None,
            });
        }
        Ok(None)
    }
}

/// Submit every undispatched line once, in ordinal chunks. Returns early
/// when the batch is cancelled or past its deadline.
pub(crate) async fn pass(run: &mut BatchRun) -> Result<(), StepError> {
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
        let Some(last) = lines.last() else {
            return Ok(());
        };
        after = Some(last.ordinal);
        let bodies = match &mut bodies {
            Some(bodies) => bodies,
            None => bodies.insert(open(run).await?),
        };
        if !chunk(run, bodies, lines).await? {
            return Ok(());
        }
    }
}

/// Open the input file for reading bodies.
async fn open(run: &BatchRun) -> Result<Bodies, StepError> {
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
        }),
        Err(FileServiceError::NotFound) => Ok(Bodies { lines: None }),
        Err(error) => Err(error.into()),
    }
}

/// Submit one chunk. Returns whether the pass may continue.
async fn chunk(
    run: &mut BatchRun,
    bodies: &mut Bodies,
    lines: Vec<DispatchLine>,
) -> Result<bool, StepError> {
    let context = std::sync::Arc::clone(&run.context);
    let mut failures = Failures::default();
    let Some(base_headers) = run.headers().map(|headers| {
        headers
            .iter()
            .map(|(name, value)| (name.to_owned(), value.expose().to_owned()))
            .collect::<BTreeMap<String, String>>()
    }) else {
        for line in &lines {
            failures.add(
                codes::HEADERS_UNAVAILABLE,
                codes::HEADERS_UNAVAILABLE_MESSAGE.to_owned(),
                line.ordinal,
            );
        }
        failures.record(run).await?;
        return Ok(true);
    };
    let now = SystemTime::now();
    if UnixSeconds::from_system_time(now).0 >= run.info.timestamps.expires_at {
        return Ok(false);
    }
    let mut assignments = Vec::new();
    let mut ready = Vec::new();
    for line in lines {
        let Some(route) = context.router.route(line.model.as_deref()) else {
            context.metrics.add(Counter::LinesFailedUnrouted, 1);
            failures.add(
                codes::MODEL_NOT_FOUND,
                no_route_message(line.model.as_deref()),
                line.ordinal,
            );
            continue;
        };
        let Some(payload) = bodies.body(line.ordinal).await? else {
            failures.add(
                codes::INPUT_FILE_UNAVAILABLE,
                codes::INPUT_FILE_UNAVAILABLE_MESSAGE.to_owned(),
                line.ordinal,
            );
            continue;
        };
        let token = match &line.token {
            Some(token) => token.clone(),
            None => {
                let token = DispatchToken::generate(context.random.as_ref())?;
                assignments.push(TokenAssignment {
                    ordinal: line.ordinal,
                    current: None,
                    next: token.clone(),
                });
                token
            }
        };
        let mut headers = base_headers.clone();
        context
            .router
            .apply_headers(route, run.owner.tenant_id(), &mut headers);
        let request = Request {
            id: wire_id(&line)?,
            token: wire_token(&token)?,
            created: UnixSeconds::from_system_time(now),
            deadline: UnixSeconds(run.info.timestamps.expires_at),
            payload: Some(payload),
            metadata: BTreeMap::new(),
            headers,
            endpoint: Some(run.info.endpoint.as_str().to_owned()),
            model: line.model.clone(),
        };
        ready.push(Ready {
            queue: route.queue,
            line,
            token,
            request,
        });
    }
    failures.record(run).await?;
    let assigned: HashSet<u64> = context
        .ledger
        .assign(run.id(), &assignments)
        .await?
        .into_iter()
        .collect();
    ready.retain(|ready| ready.line.token.is_some() || assigned.contains(&ready.line.ordinal));
    if ready.is_empty() {
        return Ok(true);
    }
    submit(run, ready).await
}

/// The wire request ID of `line`.
fn wire_id(line: &DispatchLine) -> Result<RequestId, StepError> {
    RequestId::new(line.request_id.as_str()).map_err(StepError::RequestId)
}

/// The wire token of `token`.
fn wire_token(token: &DispatchToken) -> Result<RequestToken, StepError> {
    token.as_str().parse().map_err(StepError::Token)
}

/// Submit `ready`, one call per queue, and record the outcomes.
async fn submit(run: &BatchRun, ready: Vec<Ready>) -> Result<bool, StepError> {
    let context = &run.context;
    let mut by_queue: HashMap<usize, Vec<Ready>> = HashMap::new();
    for line in ready {
        by_queue.entry(line.queue).or_default().push(line);
    }
    let mut enqueued = Vec::new();
    let mut retokened = Vec::new();
    let mut failures = Failures::default();
    for (queue, lines) in by_queue {
        let Some(producer) = context.transports.queue(queue) else {
            continue;
        };
        let requests: Vec<Request> = lines.iter().map(|line| line.request.clone()).collect();
        let outcomes = match producer.submit_many(&requests).await {
            Ok(outcomes) => outcomes,
            Err(error @ ProducerError::InvalidRequest { .. }) => {
                tracing::warn!(error = %chain(&error), "transport refused the requests");
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        for (line, outcome) in lines.into_iter().zip(outcomes) {
            match outcome {
                SubmitOutcome::Enqueued => enqueued.push(Enqueued {
                    ordinal: line.line.ordinal,
                    token: line.token,
                }),
                SubmitOutcome::Unknown(error) => {
                    context.metrics.add(Counter::SubmitsUnknown, 1);
                    tracing::warn!(request_id = %line.line.request_id, error = %chain(error.as_ref()), "submission outcome unknown");
                }
                SubmitOutcome::Rejected(error) => {
                    context.metrics.add(Counter::SubmitsRejected, 1);
                    tracing::warn!(request_id = %line.line.request_id, error = %chain(error.as_ref()), "submission rejected");
                    let attempts = line.line.attempts.max(1);
                    if attempts >= context.settings.max_submit_attempts {
                        failures.add(
                            codes::DISPATCH_FAILED,
                            codes::DISPATCH_FAILED_MESSAGE.to_owned(),
                            line.line.ordinal,
                        );
                    } else {
                        retokened.push(TokenAssignment {
                            ordinal: line.line.ordinal,
                            current: Some(line.token),
                            next: DispatchToken::generate(context.random.as_ref())?,
                        });
                    }
                }
            }
        }
    }
    let moved = context.ledger.mark_enqueued(run.id(), &enqueued).await?;
    context.metrics.add(Counter::RequestsEnqueued, moved);
    context.ledger.assign(run.id(), &retokened).await?;
    failures.record(run).await?;
    Ok(true)
}
