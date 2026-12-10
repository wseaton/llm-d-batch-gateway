//! The Redis sorted-set transport (`--transport redis-sortedset` on the worker), standalone
//! topology.
//!
//! Requests are members of the request queue's sorted set, scored by deadline and then by a
//! per-queue, per-deadline submission sequence. Results arrive on the result route's list and are
//! received under a lease held in four private keys next to it.

use std::fmt;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{RedisError, Script, ScriptInvocation, Value};

use crate::clock::{Clock, OpensslTokens, SystemClock, TokenSource};
use crate::producer::{
    Attempt, ConfigError, Delivery, Depth, Lease, LeaseKind, Producer, ProducerError, Received,
    SubmitOutcome, UnparsableReason, UnparsableResult, poll, validate_all,
};
use crate::wire::{
    Envelope, PayloadPlacement, QueueName, Request, RequestId, RequestToken, ResultMessage, Route,
    millis_until,
};

const SUBMIT_REQUEST_LUA: &str = include_str!("redis_sortedset/submit_request.lua");
const RECEIVE_RESULT_LUA: &str = include_str!("redis_sortedset/receive_result.lua");
const RENEW_RESULT_LUA: &str = include_str!("redis_sortedset/renew_result.lua");
const ACK_RESULT_LUA: &str = include_str!("redis_sortedset/ack_result.lua");

const ENQUEUE_SEQ_FIELD: &str = r#""enqueue_seq":"#;
const ENQUEUE_SEQ_PLACEHOLDER: &str = r#""enqueue_seq":-1"#;
const ENQUEUE_SEQ_GRACE_SECS: i64 = 3_600;
const ENQUEUE_GUARD_TTL_MILLIS: i64 = 120_000;
const PAYLOAD_TTL_GRACE_MILLIS: i64 = 600_000;
const CANCELLATION_MARKER_TTL_SECS: u64 = 604_800;
const ACK_TOMBSTONE_TTL_MILLIS: i64 = 604_800_000;
const RECLAIM_BATCH: i64 = 100;
const RECEIVE_SCAN_BATCH: i64 = 100;
const TOMBSTONE_CLEANUP_BATCH: i64 = 100;
const PIPELINE_MAX_REQUESTS: usize = 1_000;
const PIPELINE_MAX_BYTES: usize = 4 << 20;

/// Settings of a [`RedisProducer`].
#[derive(Clone)]
pub struct RedisConfig {
    /// Redis URL, `redis://` or `rediss://` for TLS, carrying credentials and database.
    pub url: String,
    /// Sorted set the worker polls. Must match a `queue_name` in the worker's transport config.
    pub request_queue: QueueName,
    /// List the worker pushes results to and this producer receives from.
    pub result_queue: QueueName,
    /// How long a received result stays leased before another receiver may take it.
    pub lease_ttl: Duration,
    /// How long `receive` waits between checks of an empty result route.
    pub reclaim_interval: Duration,
    /// Per round trip response timeout, also used as the connect timeout. One submit round trip
    /// carries at most 1000 requests or 4 MiB of envelopes and payloads.
    pub response_timeout: Duration,
    /// Stores each payload under `request-payload:<id>:<token>` instead of inline in the queued
    /// envelope. Enable only once every worker on the queue understands payload keys.
    pub payload_keys: bool,
}

impl RedisConfig {
    /// Settings with the worker's default request queue `request-sortedset`, a five minute lease,
    /// a one second reclaim interval, a five second response timeout and inline payloads.
    pub fn new(url: impl Into<String>, result_queue: QueueName) -> Self {
        Self {
            url: url.into(),
            request_queue: QueueName::from_static("request-sortedset"),
            result_queue,
            lease_ttl: Duration::from_secs(300),
            reclaim_interval: Duration::from_secs(1),
            response_timeout: Duration::from_secs(5),
            payload_keys: false,
        }
    }
}

impl fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisConfig")
            .field("request_queue", &self.request_queue)
            .field("result_queue", &self.result_queue)
            .field("lease_ttl", &self.lease_ttl)
            .field("reclaim_interval", &self.reclaim_interval)
            .field("response_timeout", &self.response_timeout)
            .field("payload_keys", &self.payload_keys)
            .finish_non_exhaustive()
    }
}

/// Opening a [`RedisProducer`] failed.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The configuration is unusable.
    #[error("invalid redis producer config")]
    Config(#[from] ConfigError),
    /// The URL is invalid or the server is unreachable.
    #[error("connect to redis")]
    Redis(#[from] redis::RedisError),
}

struct Scripts {
    submit: Script,
    receive: Script,
    renew: Script,
    ack: Script,
}

/// [`Producer`] on the Redis sorted-set transport, against a standalone Redis server.
///
/// `submit_many` sends one pipelined round trip per 1000 requests or 4 MiB, whichever comes
/// first. A transport failure marks that round trip's requests and every later one
/// [`SubmitOutcome::Unknown`]. A server error marks its own request: refusals that happen before
/// the script writes (`LOADING`, `BUSY`, `NOSCRIPT`, `READONLY`, `OOM`, `MISCONF`,
/// `NOREPLICAS`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`, `NOAUTH`, `NOPERM`, `WRONGPASS`) are
/// [`SubmitOutcome::Unknown`], any other error is [`SubmitOutcome::Rejected`]. Same-token
/// idempotency rests on the enqueue guard key the submit script sets with `SET NX` as its first
/// command, which lives two minutes.
///
/// `receive` reads the pending list length, then leases through one pipeline of receive-script
/// calls. If that pipeline's reply is lost, the leases it took are stranded until their TTL
/// lapses. Renewal extends the lease to a full `lease_ttl` from now on the Redis server clock. A
/// lease that has lapsed can neither be renewed nor acknowledged, even if no other receiver took
/// the result yet. [`Producer::close`] is a no-op: connections close when the producer is
/// dropped.
pub struct RedisProducer<C = SystemClock, T = OpensslTokens> {
    conn: ConnectionManager,
    request_queue: QueueName,
    result_keys: ResultKeys,
    lease_ttl_millis: i64,
    reclaim_interval: Duration,
    payload_keys: bool,
    scripts: Scripts,
    clock: C,
    owners: T,
}

impl<C, T> fmt::Debug for RedisProducer<C, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisProducer")
            .field("request_queue", &self.request_queue)
            .field("result_queue", &self.result_keys.pending)
            .field("payload_keys", &self.payload_keys)
            .finish_non_exhaustive()
    }
}

impl<C: Clock, T: TokenSource> RedisProducer<C, T> {
    /// Connects to Redis and checks the connection with `PING`. `owners` draws the claim-owner
    /// token of every receive-script call.
    ///
    /// # Errors
    ///
    /// [`OpenError::Config`] for a zero duration, [`OpenError::Redis`] for an invalid URL or an
    /// unreachable server.
    pub async fn open(config: RedisConfig, clock: C, owners: T) -> Result<Self, OpenError> {
        for (name, value) in [
            ("lease_ttl", config.lease_ttl),
            ("reclaim_interval", config.reclaim_interval),
            ("response_timeout", config.response_timeout),
        ] {
            if value.is_zero() {
                return Err(ConfigError::ZeroDuration(name).into());
            }
        }
        let client = redis::Client::open(config.url.as_str())?;
        let manager_config = ConnectionManagerConfig::new()
            .set_response_timeout(Some(config.response_timeout))
            .set_connection_timeout(Some(config.response_timeout));
        let mut conn = ConnectionManager::new_with_config(client, manager_config).await?;
        redis::cmd("PING").query_async::<()>(&mut conn).await?;
        Ok(Self {
            conn,
            result_keys: ResultKeys::new(&config.result_queue),
            request_queue: config.request_queue,
            lease_ttl_millis: millis(config.lease_ttl),
            reclaim_interval: config.reclaim_interval,
            payload_keys: config.payload_keys,
            scripts: Scripts {
                submit: Script::new(SUBMIT_REQUEST_LUA),
                receive: Script::new(RECEIVE_RESULT_LUA),
                renew: Script::new(RENEW_RESULT_LUA),
                ack: Script::new(ACK_RESULT_LUA),
            },
            clock,
            owners,
        })
    }

    fn plan(&self, request: &Request, now: SystemTime) -> Result<SubmitPlan, ProducerError> {
        plan_submit(
            request,
            &SubmitRoute {
                request_queue: &self.request_queue,
                result_queue: &self.result_keys.pending,
                payload_keys: self.payload_keys,
            },
            millis_until(request.deadline, now),
        )
    }

    async fn submit_chunk(&self, plans: &[SubmitPlan]) -> Result<Vec<SubmitOutcome>, RedisError> {
        let invocations: Vec<ScriptInvocation<'_>> = plans
            .iter()
            .map(|plan| plan.invocation(&self.scripts.submit))
            .collect();
        let mut pipe = redis::pipe();
        pipe.ignore_errors().load_script(&self.scripts.submit);
        for invocation in &invocations {
            pipe.invoke_script(invocation);
        }
        let replies: Vec<Value> = pipe.query_async(&mut self.conn.clone()).await?;
        Ok(submit_outcomes(replies, plans.len()))
    }

    async fn receive_once(&self, limit: NonZeroUsize) -> Attempt {
        match self.lease_batch(limit).await {
            Ok(batch) => batch,
            Err(error) => Attempt {
                received: Received {
                    deliveries: Vec::new(),
                    error: Some(error),
                },
                retry_now: false,
            },
        }
    }

    async fn lease_batch(&self, limit: NonZeroUsize) -> Result<Attempt, ProducerError> {
        let mut conn = self.conn.clone();
        let (pending, expired): (usize, usize) = redis::pipe()
            .llen(&self.result_keys.pending)
            .zcount(&self.result_keys.idx, "-inf", unix_millis(self.clock.now()))
            .query_async(&mut conn)
            .await?;
        let calls = pending.saturating_add(expired).clamp(1, limit.get());
        let owners = (0..calls)
            .map(|_| self.owners.token().map_err(ProducerError::Token))
            .collect::<Result<Vec<_>, _>>()?;
        let invocations: Vec<ScriptInvocation<'_>> = owners
            .iter()
            .map(|owner| {
                let mut invocation = self.scripts.receive.prepare_invoke();
                invocation
                    .key(&self.result_keys.pending)
                    .key(&self.result_keys.claimed)
                    .key(&self.result_keys.owners)
                    .key(&self.result_keys.idx)
                    .key(&self.result_keys.tombstones)
                    .arg(owner.as_str())
                    .arg(self.lease_ttl_millis)
                    .arg(RECLAIM_BATCH)
                    .arg(RECEIVE_SCAN_BATCH)
                    .arg(TOMBSTONE_CLEANUP_BATCH);
                invocation
            })
            .collect();
        let mut pipe = redis::pipe();
        pipe.ignore_errors().load_script(&self.scripts.receive);
        for invocation in &invocations {
            pipe.invoke_script(invocation);
        }
        let replies: Vec<Value> = pipe.query_async(&mut conn).await?;
        Ok(assemble_receive(replies, owners))
    }
}

#[async_trait]
impl<C: Clock, T: TokenSource> Producer for RedisProducer<C, T> {
    async fn submit_many(&self, requests: &[Request]) -> Result<Vec<SubmitOutcome>, ProducerError> {
        let now = self.clock.now();
        validate_all(requests, now)?;
        let plans = requests
            .iter()
            .map(|request| self.plan(request, now))
            .collect::<Result<Vec<_>, _>>()?;
        let mut outcomes = Vec::with_capacity(plans.len());
        let mut failure: Option<Arc<ProducerError>> = None;
        for range in pipeline_chunks(plans.iter().map(SubmitPlan::size)) {
            let chunk = plans.get(range.clone()).unwrap_or_default();
            if let Some(failure) = &failure {
                outcomes.extend(
                    chunk
                        .iter()
                        .map(|_| SubmitOutcome::Unknown(failure.clone())),
                );
                continue;
            }
            match self.submit_chunk(chunk).await {
                Ok(chunk_outcomes) => outcomes.extend(chunk_outcomes),
                Err(error) => {
                    let error = Arc::new(ProducerError::Redis(error));
                    outcomes.extend(chunk.iter().map(|_| SubmitOutcome::Unknown(error.clone())));
                    failure = Some(error);
                }
            }
        }
        Ok(outcomes)
    }

    async fn cancel(&self, ids: &[RequestId]) -> Result<(), ProducerError> {
        let mut conn = self.conn.clone();
        for chunk in ids.chunks(PIPELINE_MAX_REQUESTS) {
            let mut lookup = redis::pipe();
            for id in chunk {
                lookup.get(active_token_key(id));
            }
            let active: Vec<Option<String>> = lookup.query_async(&mut conn).await?;
            let mut mark = redis::pipe();
            let mut marked = false;
            for (id, token) in chunk.iter().zip(active) {
                if let Some(token) = token {
                    mark.set_ex(cancellation_key(id), token, CANCELLATION_MARKER_TTL_SECS)
                        .ignore();
                    marked = true;
                }
            }
            if marked {
                mark.query_async::<()>(&mut conn).await?;
            }
        }
        Ok(())
    }

    async fn receive(&self, limit: NonZeroUsize, max_wait: Duration) -> Received {
        poll(max_wait, self.reclaim_interval, || self.receive_once(limit)).await
    }

    async fn renew(&self, lease: &Lease) -> Result<(), ProducerError> {
        let (claim_id, owner) = redis_lease(lease)?;
        let mut conn = self.conn.clone();
        let renewed: i64 = self
            .scripts
            .renew
            .key(&self.result_keys.owners)
            .key(&self.result_keys.idx)
            .arg(claim_id)
            .arg(owner)
            .arg(self.lease_ttl_millis)
            .invoke_async(&mut conn)
            .await?;
        match renewed {
            1 => Ok(()),
            _ => Err(ProducerError::OwnershipLost),
        }
    }

    async fn ack(&self, lease: &Lease) -> Result<(), ProducerError> {
        let (claim_id, owner) = redis_lease(lease)?;
        let mut conn = self.conn.clone();
        let acked: i64 = self
            .scripts
            .ack
            .key(&self.result_keys.claimed)
            .key(&self.result_keys.owners)
            .key(&self.result_keys.idx)
            .key(&self.result_keys.tombstones)
            .arg(claim_id)
            .arg(owner)
            .arg(ACK_TOMBSTONE_TTL_MILLIS)
            .arg(TOMBSTONE_CLEANUP_BATCH)
            .invoke_async(&mut conn)
            .await?;
        match acked {
            0 => Err(ProducerError::OwnershipLost),
            _ => Ok(()),
        }
    }

    async fn depth(&self) -> Result<Depth, ProducerError> {
        let mut conn = self.conn.clone();
        let (pending_requests, pending_results): (u64, u64) = redis::pipe()
            .zcard(&self.request_queue)
            .llen(&self.result_keys.pending)
            .query_async(&mut conn)
            .await?;
        Ok(Depth {
            pending_requests,
            pending_results,
        })
    }

    async fn close(&self) -> Result<(), ProducerError> {
        Ok(())
    }
}

impl redis::ToRedisArgs for QueueName {
    fn write_redis_args<W: ?Sized + redis::RedisWrite>(&self, out: &mut W) {
        out.write_arg(self.as_str().as_bytes());
    }
}

impl redis::ToSingleRedisArg for QueueName {}

fn redis_lease(lease: &Lease) -> Result<(&[u8], &str), ProducerError> {
    match &lease.0 {
        LeaseKind::Redis { claim_id, owner } => Ok((claim_id, owner.as_str())),
        LeaseKind::Sql { .. } => Err(ProducerError::ForeignLease),
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(i64::MAX)
        .max(1)
}

fn unix_millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    })
}

fn active_token_key(id: &RequestId) -> String {
    format!("request-active:{id}")
}

fn cancellation_key(id: &RequestId) -> String {
    format!("request-cancel:{id}")
}

fn payload_key(id: &RequestId, token: &RequestToken) -> String {
    format!("request-payload:{id}:{token}")
}

fn enqueue_seq_key(queue: &QueueName, deadline: i64) -> String {
    format!("request-seq:{queue}:{deadline}")
}

fn enqueue_guard_key(queue: &QueueName, token: &RequestToken) -> String {
    format!("request-enqueued:{queue}:{token}")
}

/// The pending list shared with the worker and the four private keys of its leases.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ResultKeys {
    pending: QueueName,
    claimed: String,
    owners: String,
    idx: String,
    tombstones: String,
}

impl ResultKeys {
    fn new(route: &QueueName) -> Self {
        Self {
            pending: route.clone(),
            claimed: format!("{route}:result-claimed"),
            owners: format!("{route}:result-claim-owners"),
            idx: format!("{route}:result-claims-idx"),
            tombstones: format!("{route}:result-ack-tombstones"),
        }
    }
}

struct SubmitRoute<'a> {
    request_queue: &'a QueueName,
    result_queue: &'a QueueName,
    payload_keys: bool,
}

/// Keys and arguments of one run of the submit script.
#[derive(Debug, PartialEq, Eq)]
struct SubmitPlan {
    keys: Vec<String>,
    args: Vec<Vec<u8>>,
}

impl SubmitPlan {
    fn invocation<'a>(&self, script: &'a Script) -> ScriptInvocation<'a> {
        let mut invocation = script.prepare_invoke();
        for key in &self.keys {
            invocation.key(key);
        }
        for arg in &self.args {
            invocation.arg(arg.as_slice());
        }
        invocation
    }

    fn size(&self) -> usize {
        self.keys.iter().map(String::len).sum::<usize>()
            + self.args.iter().map(Vec::len).sum::<usize>()
    }
}

fn plan_submit(
    request: &Request,
    route: &SubmitRoute<'_>,
    active_ttl_millis: i64,
) -> Result<SubmitPlan, ProducerError> {
    let token = &request.token;
    let payload_ref = route.payload_keys.then(|| payload_key(&request.id, token));
    let placement = match payload_ref {
        Some(_) => PayloadPlacement::Apart,
        None => PayloadPlacement::Inline,
    };
    let envelope = Envelope::new(
        request,
        Route {
            request_queue_name: route.request_queue,
            result_queue_name: route.result_queue,
            enqueue_seq: Some(-1),
            payload_ref: payload_ref.as_deref(),
        },
        placement,
    )
    .to_json()?;
    let (before, after) =
        split_at_enqueue_seq(&envelope).ok_or(ProducerError::MissingSequencePlaceholder)?;
    let deadline = request.deadline.0;
    let active_ttl_millis = active_ttl_millis.max(1);
    let mut keys = vec![
        enqueue_seq_key(route.request_queue, deadline),
        active_token_key(&request.id),
        route.request_queue.as_str().to_owned(),
        enqueue_guard_key(route.request_queue, token),
    ];
    let mut args = vec![
        token.as_str().as_bytes().to_vec(),
        active_ttl_millis.to_string().into_bytes(),
        deadline
            .saturating_add(ENQUEUE_SEQ_GRACE_SECS)
            .to_string()
            .into_bytes(),
        before.as_bytes().to_vec(),
        after.as_bytes().to_vec(),
        deadline.to_string().into_bytes(),
        ENQUEUE_GUARD_TTL_MILLIS.to_string().into_bytes(),
    ];
    if let Some(payload_ref) = payload_ref {
        keys.push(payload_ref);
        args.push(
            request
                .payload
                .as_deref()
                .map_or_else(Vec::new, |payload| payload.get().as_bytes().to_vec()),
        );
        args.push(
            active_ttl_millis
                .saturating_add(PAYLOAD_TTL_GRACE_MILLIS)
                .to_string()
                .into_bytes(),
        );
    }
    Ok(SubmitPlan { keys, args })
}

/// Splits an envelope around its `enqueue_seq` placeholder: the first part ends with the field
/// name, the second starts after the placeholder value.
fn split_at_enqueue_seq(envelope: &str) -> Option<(&str, &str)> {
    let at = envelope.find(ENQUEUE_SEQ_PLACEHOLDER)?;
    let before = envelope.get(..at + ENQUEUE_SEQ_FIELD.len())?;
    let after = envelope.get(at + ENQUEUE_SEQ_PLACEHOLDER.len()..)?;
    Some((before, after))
}

/// Index ranges of consecutive submissions that share one round trip, each holding at most
/// [`PIPELINE_MAX_REQUESTS`] submissions and, unless a single one is larger,
/// [`PIPELINE_MAX_BYTES`].
fn pipeline_chunks(sizes: impl IntoIterator<Item = usize>) -> Vec<Range<usize>> {
    let mut chunks = Vec::new();
    let (mut start, mut end, mut bytes) = (0, 0, 0usize);
    for size in sizes {
        let count = end - start;
        if count == PIPELINE_MAX_REQUESTS
            || (count > 0 && bytes.saturating_add(size) > PIPELINE_MAX_BYTES)
        {
            chunks.push(start..end);
            (start, bytes) = (end, 0);
        }
        bytes = bytes.saturating_add(size);
        end += 1;
    }
    if end > start {
        chunks.push(start..end);
    }
    chunks
}

/// Error codes Redis answers before the submit script writes anything: the server is loading,
/// busy, read-only, out of memory, refusing writes, missing the script, or denying the client.
/// The script's first command is the guard `SET NX`, and every one of these refusals happens at
/// or before the first write, so the request was not enqueued and its guard was not set.
const UNWRITTEN_CODES: [&str; 13] = [
    "LOADING",
    "BUSY",
    "NOSCRIPT",
    "READONLY",
    "OOM",
    "MISCONF",
    "NOREPLICAS",
    "MASTERDOWN",
    "TRYAGAIN",
    "CLUSTERDOWN",
    "NOAUTH",
    "NOPERM",
    "WRONGPASS",
];

/// Maps one submit script reply to its outcome.
///
/// ```text
/// integer                                   Enqueued (0: the guard says an earlier call did)
/// error with a code in UNWRITTEN_CODES      Unknown  (nothing written; same token is safe)
/// any other error, such as ERR or WRONGTYPE Rejected (the script may have set the guard)
/// any other reply                           Unknown
/// ```
fn submit_outcome(reply: Value) -> SubmitOutcome {
    match reply {
        Value::Int(_) => SubmitOutcome::Enqueued,
        Value::ServerError(error) if UNWRITTEN_CODES.contains(&error.code()) => {
            SubmitOutcome::Unknown(Arc::new(ProducerError::Redis(error.into())))
        }
        Value::ServerError(error) => {
            SubmitOutcome::Rejected(Arc::new(ProducerError::Redis(error.into())))
        }
        _ => SubmitOutcome::Unknown(Arc::new(ProducerError::UnexpectedReply("submit_request"))),
    }
}

/// Maps a submit pipeline's replies, the script load first, to one outcome per request. A
/// failed load needs no handling of its own: each invocation then either ran a script cached
/// earlier or answered `NOSCRIPT`, and its own reply says which.
fn submit_outcomes(replies: Vec<Value>, requests: usize) -> Vec<SubmitOutcome> {
    let mut replies = replies.into_iter();
    let _load = replies.next();
    if replies.len() != requests {
        let error = Arc::new(ProducerError::UnexpectedReply("submit_request"));
        return (0..requests)
            .map(|_| SubmitOutcome::Unknown(error.clone()))
            .collect();
    }
    replies.map(submit_outcome).collect()
}

/// Turns a receive pipeline's replies, the script load first, into deliveries leased by
/// `owners`, keeping every delivery and the first error.
fn assemble_receive(replies: Vec<Value>, owners: Vec<RequestToken>) -> Attempt {
    let mut received = Received::default();
    let mut retry_now = false;
    let mut replies = replies.into_iter();
    if let Some(Value::ServerError(error)) = replies.next() {
        received.error = Some(ProducerError::Redis(error.into()));
        return Attempt {
            received,
            retry_now,
        };
    }
    if replies.len() != owners.len() {
        received.error = Some(ProducerError::UnexpectedReply("receive_result"));
    }
    for (reply, owner) in replies.zip(owners) {
        let parsed = match reply {
            Value::ServerError(error) => Err(ProducerError::Redis(error.into())),
            reply => parse_receive_reply(reply),
        };
        match parsed {
            Ok(ReceiveReply::Empty) => {}
            Ok(ReceiveReply::Again) => retry_now = true,
            Ok(ReceiveReply::Claimed {
                payload,
                claim_id,
                parsed_by_script,
            }) => received.deliveries.push(Delivery {
                result: parse_result(payload, &claim_id, parsed_by_script),
                lease: Lease(LeaseKind::Redis { claim_id, owner }),
            }),
            Err(error) => {
                received.error.get_or_insert(error);
            }
        }
    }
    Attempt {
        received,
        retry_now,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ReceiveReply {
    Empty,
    Again,
    Claimed {
        payload: Vec<u8>,
        claim_id: Vec<u8>,
        parsed_by_script: bool,
    },
}

fn parse_receive_reply(reply: Value) -> Result<ReceiveReply, ProducerError> {
    const SCRIPT: &str = "receive_result";
    let Value::Array(items) = reply else {
        return Err(ProducerError::UnexpectedReply(SCRIPT));
    };
    let mut items = items.into_iter();
    let status = match items.next() {
        None => return Ok(ReceiveReply::Empty),
        Some(Value::Int(status)) => status,
        Some(_) => return Err(ProducerError::UnexpectedReply(SCRIPT)),
    };
    match (status, items.next(), items.next(), items.next()) {
        (0, None, None, None) => Ok(ReceiveReply::Again),
        (1 | -1, Some(Value::BulkString(payload)), Some(Value::BulkString(claim_id)), None) => {
            Ok(ReceiveReply::Claimed {
                payload,
                claim_id,
                parsed_by_script: status == 1,
            })
        }
        _ => Err(ProducerError::UnexpectedReply(SCRIPT)),
    }
}

fn parse_result(
    payload: Vec<u8>,
    claim_id: &[u8],
    parsed_by_script: bool,
) -> Result<ResultMessage, UnparsableResult> {
    let reason = match ResultMessage::from_json(&payload) {
        Ok(result) if parsed_by_script => return Ok(result),
        Ok(_) => UnparsableReason::RejectedByTransport,
        Err(error) => UnparsableReason::Json(error),
    };
    let (id, request_token) = if parsed_by_script {
        identity_of(claim_id)
    } else {
        (None, None)
    };
    Err(UnparsableResult {
        raw: payload,
        id,
        request_token,
        reason,
    })
}

/// Recovers the request id and token from the claim id `id\0token` (or `id` for a result
/// without a token) the receive script derives from a record it parsed.
fn identity_of(claim_id: &[u8]) -> (Option<RequestId>, Option<RequestToken>) {
    let text = String::from_utf8_lossy(claim_id);
    let (id, token) = match text.rsplit_once('\0') {
        Some((id, token)) => (id, Some(token)),
        None => (text.as_ref(), None),
    };
    (
        RequestId::new(id).ok(),
        token.and_then(|token| RequestToken::from_wire(token.to_owned())),
    )
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use serde_json::value::RawValue;

    use crate::producer::{Lease, LeaseKind, ProducerError, SubmitOutcome, UnparsableReason};
    use crate::redis_sortedset::{
        PIPELINE_MAX_BYTES, PIPELINE_MAX_REQUESTS, ReceiveReply, ResultKeys, SubmitPlan,
        SubmitRoute, UNWRITTEN_CODES, assemble_receive, identity_of, parse_receive_reply,
        parse_result, pipeline_chunks, plan_submit, redis_lease, split_at_enqueue_seq,
        submit_outcome, submit_outcomes,
    };
    use crate::wire::{QueueName, Request, RequestId, RequestToken, UnixSeconds};
    use redis::Value;

    fn request(token: &RequestToken, payload: Option<&str>) -> Request {
        Request::new(
            RequestId::new("req-1").unwrap(),
            token.clone(),
            UnixSeconds(1_700_000_000),
            UnixSeconds(1_700_003_600),
            payload.map(|p| RawValue::from_string(p.to_owned()).unwrap()),
        )
    }

    fn strings(args: &[Vec<u8>]) -> Vec<String> {
        args.iter()
            .map(|a| String::from_utf8(a.clone()).unwrap())
            .collect()
    }

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    fn server_error(message: &str) -> Value {
        redis::parse_redis_value(format!("-{message}\r\n").as_bytes()).unwrap()
    }

    #[test]
    fn plans_an_inline_submit() {
        let token = RequestToken::from_bytes([0x11; 16]);
        let requests = QueueName::new("requests").unwrap();
        let results = QueueName::new("results").unwrap();
        let plan = plan_submit(
            &request(&token, Some(r#"{"model":"m"}"#)),
            &SubmitRoute {
                request_queue: &requests,
                result_queue: &results,
                payload_keys: false,
            },
            3_599_250,
        )
        .unwrap();
        let tok = token.as_str();
        assert_eq!(
            plan.keys,
            [
                "request-seq:requests:1700003600".to_owned(),
                "request-active:req-1".to_owned(),
                "requests".to_owned(),
                format!("request-enqueued:requests:{tok}"),
            ]
        );
        assert_eq!(
            strings(&plan.args),
            [
                tok.to_owned(),
                "3599250".to_owned(),
                "1700007200".to_owned(),
                format!(
                    r#"{{"internal":{{"request_token":"{tok}","request_queue_name":"requests","result_queue_name":"results","enqueue_seq":"#
                ),
                r#"},"request_kind":"plain","data":{"id":"req-1","created":1700000000,"deadline":1700003600,"payload":{"model":"m"}}}"#.to_owned(),
                "1700003600".to_owned(),
                "120000".to_owned(),
            ]
        );
        assert_eq!(
            plan.size(),
            plan.keys.iter().map(String::len).sum::<usize>()
                + plan.args.iter().map(Vec::len).sum::<usize>()
        );
    }

    #[test]
    fn plans_a_submit_with_the_payload_apart() {
        let token = RequestToken::from_bytes([0x22; 16]);
        let queue = QueueName::new("q").unwrap();
        let route = SubmitRoute {
            request_queue: &queue,
            result_queue: &queue,
            payload_keys: true,
        };
        let tok = token.as_str();
        let with_payload =
            plan_submit(&request(&token, Some(r#"{"prompt":"p"}"#)), &route, 0).unwrap();
        assert_eq!(with_payload.keys.len(), 5);
        assert_eq!(
            with_payload.keys.last().unwrap(),
            &format!("request-payload:req-1:{tok}")
        );
        let args = strings(&with_payload.args);
        assert_eq!(args[1], "1", "an active TTL rounds up to one millisecond");
        assert!(args[3].ends_with(r#""enqueue_seq":"#));
        assert!(args[4].starts_with(&format!(
            r#","payload_ref":"request-payload:req-1:{tok}"}}"#
        )));
        assert!(args[4].contains(r#""payload":null"#));
        assert!(!args[4].contains("prompt"));
        assert_eq!(args[7], r#"{"prompt":"p"}"#);
        assert_eq!(args[8], "600001");

        let without_payload = plan_submit(&request(&token, None), &route, 5_000).unwrap();
        let args = strings(&without_payload.args);
        assert_eq!(args[7], "");
        assert_eq!(args[8], "605000");
    }

    #[test]
    fn splices_the_sequence_into_the_envelope() {
        let token = RequestToken::from_bytes([0; 16]);
        let queue = QueueName::new("q").unwrap();
        let SubmitPlan { args, .. } = plan_submit(
            &request(
                &token,
                Some(r#"{"enqueue_seq":-1,"prompt":"\"enqueue_seq\":-1"}"#),
            ),
            &SubmitRoute {
                request_queue: &queue,
                result_queue: &queue,
                payload_keys: false,
            },
            1,
        )
        .unwrap();
        let args = strings(&args);
        for seq in [1u64, 42, 2_097_151, 2_097_152] {
            let spliced = format!("{}{seq}{}", args[3], args[4]);
            let value: serde_json::Value = serde_json::from_str(&spliced).unwrap();
            assert_eq!(value["internal"]["enqueue_seq"], seq);
            assert_eq!(value["data"]["payload"]["enqueue_seq"], -1);
            assert_eq!(value["data"]["payload"]["prompt"], r#""enqueue_seq":-1"#);
        }
        assert_eq!(split_at_enqueue_seq(r#"{"a":1}"#), None);
    }

    #[test]
    fn chunks_pipelines_by_count_and_bytes() {
        assert!(pipeline_chunks([]).is_empty());
        assert_eq!(pipeline_chunks([10; 3]), [Range { start: 0, end: 3 }]);
        assert_eq!(
            pipeline_chunks(vec![1; 2 * PIPELINE_MAX_REQUESTS + 1]),
            [0..1_000, 1_000..2_000, 2_000..2_001]
        );
        let mib = 1 << 20;
        assert_eq!(
            pipeline_chunks([mib, mib, mib, mib, 1, mib]),
            [0..4, 4..6],
            "four MiB fill one round trip"
        );
        assert_eq!(
            pipeline_chunks([1, PIPELINE_MAX_BYTES + 1, 1]),
            [0..1, 1..2, 2..3],
            "an oversized request travels alone"
        );
        assert_eq!(pipeline_chunks([PIPELINE_MAX_BYTES, 1]), [0..1, 1..2]);
        assert_eq!(
            pipeline_chunks([PIPELINE_MAX_BYTES - 1, 1]),
            [Range { start: 0, end: 2 }]
        );
    }

    #[test]
    fn maps_submit_replies_to_outcomes() {
        let outcomes = submit_outcomes(
            vec![
                bulk("sha"),
                Value::Int(1),
                Value::Int(0),
                server_error("ERR user_script:4: value is not an integer"),
                Value::Nil,
            ],
            4,
        );
        assert!(matches!(outcomes[0], SubmitOutcome::Enqueued));
        assert!(
            matches!(outcomes[1], SubmitOutcome::Enqueued),
            "a guard hit means an earlier call enqueued it"
        );
        let SubmitOutcome::Rejected(error) = &outcomes[2] else {
            panic!("{:?}", outcomes[2]);
        };
        assert!(error.to_string().contains("redis"), "{error}");
        assert!(matches!(
            outcomes[3],
            SubmitOutcome::Unknown(ref e) if matches!(**e, ProducerError::UnexpectedReply(_))
        ));

        let short = submit_outcomes(vec![bulk("sha"), Value::Int(1)], 2);
        assert!(short.iter().all(|o| matches!(o, SubmitOutcome::Unknown(_))));
        assert_eq!(short.len(), 2);

        let unloaded = submit_outcomes(
            vec![server_error("ERR load failed"), server_error("NOSCRIPT x")],
            1,
        );
        assert!(
            matches!(unloaded[..], [SubmitOutcome::Unknown(_)]),
            "NOSCRIPT means the script never ran"
        );
        let cached = submit_outcomes(vec![server_error("LOADING x"), Value::Int(3)], 1);
        assert!(matches!(cached[..], [SubmitOutcome::Enqueued]));
    }

    #[test]
    fn refusals_before_the_first_write_are_unknown() {
        for code in UNWRITTEN_CODES {
            let outcome = submit_outcome(server_error(&format!("{code} refused")));
            assert!(
                matches!(outcome, SubmitOutcome::Unknown(_)),
                "{code}: {outcome:?}"
            );
        }
        for message in [
            "ERR user_script:4: value is not an integer",
            "WRONGTYPE Operation against a key holding the wrong kind of value",
            "EXECABORT x",
        ] {
            let outcome = submit_outcome(server_error(message));
            assert!(
                matches!(outcome, SubmitOutcome::Rejected(_)),
                "{message}: {outcome:?}"
            );
        }
    }

    #[test]
    fn keeps_deliveries_that_precede_a_failed_call() {
        let owners: Vec<RequestToken> =
            (1..=4).map(|i| RequestToken::from_bytes([i; 16])).collect();
        let claimed = |id: &str| {
            Value::Array(vec![
                Value::Int(1),
                bulk(&format!(r#"{{"id":"{id}","request_token":"t"}}"#)),
                bulk(&format!("{id}\0t")),
            ])
        };
        let attempt = assemble_receive(
            vec![
                bulk("sha"),
                claimed("a"),
                server_error("ERR Script killed by user with SCRIPT KILL..."),
                claimed("b"),
                Value::Array(vec![]),
            ],
            owners.clone(),
        );
        let ids: Vec<&str> = attempt
            .received
            .deliveries
            .iter()
            .map(|d| d.result.as_ref().unwrap().id.as_str())
            .collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(
            attempt.received.deliveries[1].lease,
            Lease(LeaseKind::Redis {
                claim_id: b"b\0t".to_vec(),
                owner: owners[2].clone(),
            }),
            "each delivery keeps the owner of the call that leased it"
        );
        assert!(matches!(
            attempt.received.error,
            Some(ProducerError::Redis(ref e)) if e.to_string().contains("SCRIPT KILL")
        ));
        assert!(!attempt.retry_now);

        let again = assemble_receive(
            vec![bulk("sha"), Value::Array(vec![Value::Int(0)])],
            owners[..1].to_vec(),
        );
        assert!(again.retry_now);
        assert!(again.received.deliveries.is_empty() && again.received.error.is_none());

        let unloaded = assemble_receive(vec![server_error("ERR nope")], owners[..1].to_vec());
        assert!(unloaded.received.error.is_some());
    }

    #[test]
    fn names_the_result_keys_after_the_route() {
        let keys = ResultKeys::new(&QueueName::new("llm-d-async:results:pool-a:$batch").unwrap());
        assert_eq!(keys.pending.as_str(), "llm-d-async:results:pool-a:$batch");
        assert_eq!(
            keys.claimed,
            "llm-d-async:results:pool-a:$batch:result-claimed"
        );
        assert_eq!(
            keys.owners,
            "llm-d-async:results:pool-a:$batch:result-claim-owners"
        );
        assert_eq!(
            keys.idx,
            "llm-d-async:results:pool-a:$batch:result-claims-idx"
        );
        assert_eq!(
            keys.tombstones,
            "llm-d-async:results:pool-a:$batch:result-ack-tombstones"
        );
    }

    #[test]
    fn parses_receive_replies() {
        assert_eq!(
            parse_receive_reply(Value::Array(vec![])).unwrap(),
            ReceiveReply::Empty
        );
        assert_eq!(
            parse_receive_reply(Value::Array(vec![Value::Int(0)])).unwrap(),
            ReceiveReply::Again
        );
        assert_eq!(
            parse_receive_reply(Value::Array(vec![
                Value::Int(1),
                bulk("{}"),
                bulk("id\0tok")
            ]))
            .unwrap(),
            ReceiveReply::Claimed {
                payload: b"{}".to_vec(),
                claim_id: b"id\0tok".to_vec(),
                parsed_by_script: true,
            }
        );
        assert_eq!(
            parse_receive_reply(Value::Array(vec![
                Value::Int(-1),
                bulk("x"),
                bulk("\0u\0o")
            ]))
            .unwrap(),
            ReceiveReply::Claimed {
                payload: b"x".to_vec(),
                claim_id: b"\0u\0o".to_vec(),
                parsed_by_script: false,
            }
        );
        for bad in [
            Value::Nil,
            Value::Int(1),
            Value::Array(vec![bulk("1")]),
            Value::Array(vec![Value::Int(2), bulk("p"), bulk("c")]),
            Value::Array(vec![Value::Int(1), bulk("p")]),
            Value::Array(vec![Value::Int(1), bulk("p"), bulk("c"), bulk("extra")]),
            Value::Array(vec![Value::Int(0), bulk("p")]),
            Value::Array(vec![Value::Int(1), Value::Int(3), bulk("c")]),
        ] {
            assert!(
                matches!(
                    parse_receive_reply(bad.clone()),
                    Err(ProducerError::UnexpectedReply("receive_result"))
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn classifies_claimed_payloads() {
        let ok =
            parse_result(br#"{"id":"r","request_token":"t"}"#.to_vec(), b"r\0t", true).unwrap();
        assert_eq!(ok.id.as_str(), "r");

        let go_rejected = parse_result(
            br#"{"id":"schema-skew","status_code":"not-a-number","request_token":"gen-1"}"#
                .to_vec(),
            b"schema-skew\0gen-1",
            true,
        )
        .unwrap_err();
        assert!(matches!(go_rejected.reason, UnparsableReason::Json(_)));
        assert_eq!(go_rejected.id.unwrap().as_str(), "schema-skew");
        assert_eq!(go_rejected.request_token.unwrap().as_str(), "gen-1");

        let lua_rejected = parse_result(
            br#"{"id":123}"#.to_vec(),
            b"\0unparsable-result\0owner",
            false,
        )
        .unwrap_err();
        assert!(matches!(lua_rejected.reason, UnparsableReason::Json(_)));
        assert_eq!((lua_rejected.id, lua_rejected.request_token), (None, None));

        let disagreement =
            parse_result(br#"{"id":"r"}"#.to_vec(), b"\0unparsable-result\0o", false).unwrap_err();
        assert!(matches!(
            disagreement.reason,
            UnparsableReason::RejectedByTransport
        ));
        assert_eq!(disagreement.id, None);
    }

    #[test]
    fn recovers_identity_from_claim_ids() {
        let (id, token) = identity_of(b"batch_req_1\0abc");
        assert_eq!(id.unwrap().as_str(), "batch_req_1");
        assert_eq!(token.unwrap().as_str(), "abc");
        let (id, token) = identity_of(b"legacy");
        assert_eq!(id.unwrap().as_str(), "legacy");
        assert_eq!(token, None);
        assert_eq!(identity_of(b""), (None, None));
    }

    #[test]
    fn rejects_leases_from_another_transport() {
        let owner = RequestToken::from_bytes([1; 16]);
        let redis = Lease(LeaseKind::Redis {
            claim_id: b"id\0tok".to_vec(),
            owner: owner.clone(),
        });
        assert_eq!(
            redis_lease(&redis).unwrap(),
            (&b"id\0tok"[..], owner.as_str())
        );
        let sql = Lease(LeaseKind::Sql { seq: 7, owner });
        assert!(matches!(
            redis_lease(&sql),
            Err(ProducerError::ForeignLease)
        ));
    }
}
