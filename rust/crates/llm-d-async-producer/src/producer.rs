//! The transport-neutral [`Producer`] contract: submit and cancel requests, then receive results
//! under a lease and acknowledge them once recorded.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::wire::{InvalidRequest, Request, RequestId, RequestToken, ResultMessage};

/// Submits requests to the llm-d-async worker and collects their results with leased, at least
/// once delivery.
///
/// Delivery contract shared by every transport:
///
/// - The caller assigns each request's [`RequestToken`] and records it before submitting. A new
///   token for the same id starts an independent generation.
/// - Resubmitting the same `(id, token)` is idempotent while the transport remembers the
///   submission: on Redis for two minutes after it, on SQL until the worker writes the result.
///   A later resubmission can run the request again, but its result carries the same token, so
///   deduplication by `(id, request_token)` still holds.
/// - Execution and delivery are at least once. Deduplicate results by `(id, request_token)`.
/// - A cancelled request still produces a `CANCELLED` result that must be received and acked.
/// - A result stays stored until [`Producer::ack`]. One left unacknowledged past the lease TTL is
///   delivered again, to this or another receiver.
/// - The worker's per-queue `result_queue_name` setting overrides the result route this producer
///   stamps on its requests. Point it at the route this producer receives from, or leave it unset.
/// - The Redis transport supports a standalone server only; Sentinel and Cluster are not
///   supported in this version.
#[async_trait]
pub trait Producer: Send + Sync {
    /// Enqueues requests and reports one [`SubmitOutcome`] per request, at the request's index.
    /// Every request is validated before any is sent. Transport failures do not fail the call:
    /// they are reported per request, so the caller can resubmit exactly the ones that need it.
    ///
    /// # Errors
    ///
    /// [`ProducerError::InvalidRequest`] naming the first invalid request, in which case nothing
    /// was sent; or [`ProducerError::Encode`] when an envelope cannot be serialized.
    async fn submit_many(&self, requests: &[Request]) -> Result<Vec<SubmitOutcome>, ProducerError>;

    /// Marks requests cancelled. Unknown and finished ids are a no-op. The worker drops a
    /// cancelled request before dispatch, or aborts it in flight, and reports `CANCELLED`.
    ///
    /// # Errors
    ///
    /// A transport error.
    async fn cancel(&self, ids: &[RequestId]) -> Result<(), ProducerError>;

    /// Leases up to `limit` results, oldest first, waiting up to `max_wait` for the first one.
    /// Returns an empty [`Received`] when none arrives in time; a zero `max_wait` checks once.
    ///
    /// Leases are taken in one round trip to the server and handed back without another await,
    /// so dropping the future strands at most the leases of the single round trip in flight
    /// when it is dropped. Stranded leases are delivered again once their TTL lapses.
    async fn receive(&self, limit: NonZeroUsize, max_wait: Duration) -> Received;

    /// Extends the lease of a delivery to a full lease TTL from now, on the server clock.
    ///
    /// # Errors
    ///
    /// [`ProducerError::OwnershipLost`] when the lease has lapsed or another receiver holds the
    /// result, [`ProducerError::ForeignLease`] for a lease from another transport, or a transport
    /// error.
    async fn renew(&self, lease: &Lease) -> Result<(), ProducerError>;

    /// Acknowledges a delivered result once the caller has durably recorded it, deleting it from
    /// the transport.
    ///
    /// `Ok` means the result is acknowledged: by this call, or earlier by this or another
    /// receiver. Repeating an ack, or acking a stale lease of a result someone else already
    /// acked, returns `Ok`. [`ProducerError::OwnershipLost`] means the result is NOT acknowledged:
    /// another receiver holds it now, or (Redis) the lease lapsed and it waits to be delivered
    /// again. Never treat `OwnershipLost` as already recorded.
    ///
    /// # Errors
    ///
    /// [`ProducerError::OwnershipLost`], [`ProducerError::ForeignLease`], or a transport error.
    async fn ack(&self, lease: &Lease) -> Result<(), ProducerError>;

    /// Counts requests waiting for dispatch on the request queue and results waiting to be
    /// received on the result route. Both exclude work currently leased.
    ///
    /// # Errors
    ///
    /// A transport error.
    async fn depth(&self) -> Result<Depth, ProducerError>;

    /// Releases the producer's connections. Calls after close fail with a transport error or
    /// reconnect, depending on the transport.
    ///
    /// # Errors
    ///
    /// A transport error.
    async fn close(&self) -> Result<(), ProducerError>;
}

/// What became of one request passed to [`Producer::submit_many`].
///
/// ```text
/// outcome   meaning                                       next submission
/// Enqueued  queued, by this call or an earlier one        none
/// Unknown   transport-wide or transient failure; may or   same token, after a backoff, with
///           may not be queued                              the caveats on Unknown
/// Rejected  the server refused this request for a reason  new token; repeating the same
///           of its own that repeating would not change     request may fail again
/// ```
///
/// [`SubmitOutcome::Rejected`] is reserved for deterministic per-request refusals, so a caller
/// may count it against a per-request attempt budget. Anything that would fail every request
/// alike (the server loading, read-only, out of memory, unreachable, timing out) is
/// [`SubmitOutcome::Unknown`].
#[derive(Debug, Clone)]
pub enum SubmitOutcome {
    /// The request is enqueued, by this call or an earlier one with the same token.
    Enqueued,
    /// The transport failed, the server refused the call for a reason that is not about this
    /// request, or the request was never sent. It may or may not be enqueued.
    ///
    /// On SQL the rows of a call are written in one transaction, so nothing is left part way:
    /// a resubmission with the same token is reported [`SubmitOutcome::Enqueued`] only once a
    /// row with that id and token is committed.
    ///
    /// On Redis a refusal Redis answers before the submit script writes leaves nothing behind.
    /// When the reply was lost instead, the script may have run to the end, not at all, or part
    /// way: a script that failed after its first command leaves the token's enqueue guard set
    /// with nothing queued. While the guard lives (two minutes) a resubmission with the same
    /// token is reported [`SubmitOutcome::Enqueued`] without being sent, which is false in the
    /// part-way case; once the guard has lapsed the resubmission is queued again, so a request
    /// that was enqueued runs twice.
    Unknown(Arc<ProducerError>),
    /// The server refused this request. On Redis the submit script may have stopped part way,
    /// leaving the token's enqueue guard set without queueing the request, so a resubmission with
    /// the same token would report [`SubmitOutcome::Enqueued`] falsely. Resubmit with a NEW
    /// token.
    Rejected(Arc<ProducerError>),
}

/// The result of one [`Producer::receive`] call: the leases it took and the error, if any, that
/// ended it. Both can be set at once; process `deliveries` either way, since each one is leased.
#[derive(Debug, Default)]
#[must_use]
pub struct Received {
    /// Leased results, oldest first.
    pub deliveries: Vec<Delivery>,
    /// The failure that ended the call, after the deliveries above were leased.
    pub error: Option<ProducerError>,
}

/// One leased result.
#[derive(Debug)]
pub struct Delivery {
    /// The parsed result, or why the stored record could not be parsed. An unparsable record is
    /// leased like any other: ack it to drop it, or leave it to be delivered again.
    pub result: Result<ResultMessage, UnparsableResult>,
    /// Proof of the lease, for [`Producer::renew`] and [`Producer::ack`].
    pub lease: Lease,
}

/// Opaque proof that this receiver holds a result's lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease(pub(crate) LeaseKind);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LeaseKind {
    Redis {
        claim_id: Vec<u8>,
        owner: RequestToken,
    },
    Sql {
        seq: i64,
        owner: RequestToken,
    },
}

/// Queue depths reported by [`Producer::depth`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Depth {
    /// Requests waiting for dispatch.
    pub pending_requests: u64,
    /// Results waiting to be received.
    pub pending_results: u64,
}

/// A stored result record that does not parse as a [`ResultMessage`].
#[derive(Debug, thiserror::Error)]
#[error("unparsable result")]
pub struct UnparsableResult {
    /// The stored record, unchanged.
    pub raw: Vec<u8>,
    /// The request id, when the transport stores it apart from the record.
    pub id: Option<RequestId>,
    /// The generation token, when the transport stores it apart from the record.
    pub request_token: Option<RequestToken>,
    /// Why the record did not parse.
    #[source]
    pub reason: UnparsableReason,
}

/// Why a stored result record did not parse.
#[derive(Debug, thiserror::Error)]
pub enum UnparsableReason {
    /// The record is not a UTF-8 JSON result message.
    #[error("result does not match the result schema")]
    Json(#[from] serde_json::Error),
    /// The transport's own check rejected the record although it parses here.
    #[error("transport rejected the result record")]
    RejectedByTransport,
}

/// A [`Producer`] operation failed.
#[derive(Debug, thiserror::Error)]
pub enum ProducerError {
    /// A request broke a validation rule; nothing from the call was enqueued.
    #[error("request {index} is invalid")]
    InvalidRequest {
        /// Position of the request in the submitted slice.
        index: usize,
        /// The broken rule.
        #[source]
        source: InvalidRequest,
    },
    /// The lease no longer authorizes this operation and the result is not acknowledged: another
    /// receiver holds it, or the lease lapsed.
    #[error("result delivery ownership lost")]
    OwnershipLost,
    /// The lease was issued by a producer on another transport.
    #[error("lease belongs to another transport")]
    ForeignLease,
    /// The token source failed to draw a claim-owner token.
    #[error("draw token")]
    Token(#[source] std::io::Error),
    /// The request envelope could not be serialized.
    #[error("encode request envelope")]
    Encode(#[from] serde_json::Error),
    /// The serialized envelope lacks the `enqueue_seq` placeholder the Redis submit script
    /// splices the sequence into.
    #[error("request envelope lacks the enqueue_seq placeholder")]
    MissingSequencePlaceholder,
    /// A Redis command failed.
    #[error("redis")]
    Redis(#[from] redis::RedisError),
    /// A Redis script replied in a shape this crate does not know.
    #[error("unexpected reply from the {0} script")]
    UnexpectedReply(&'static str),
    /// A Postgres statement failed.
    #[error("postgres")]
    Sql(#[from] sqlx::Error),
}

/// A producer configuration value is unusable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    /// A duration that must be positive is zero.
    #[error("{0} must be positive")]
    ZeroDuration(&'static str),
    /// The connection pool size is zero.
    #[error("max_connections must be positive")]
    ZeroConnections,
}

pub(crate) fn validate_all(
    requests: &[Request],
    now: std::time::SystemTime,
) -> Result<(), ProducerError> {
    for (index, request) in requests.iter().enumerate() {
        request
            .validate(now)
            .map_err(|source| ProducerError::InvalidRequest { index, source })?;
    }
    Ok(())
}

/// One receive attempt: what it leased, and whether more may be claimable right away.
pub(crate) struct Attempt {
    pub(crate) received: Received,
    pub(crate) retry_now: bool,
}

/// Repeats `attempt` until it leases something or fails, sleeping `interval` between empty
/// attempts, and gives up with an empty [`Received`] once `max_wait` has passed.
pub(crate) async fn poll<F, Fut>(max_wait: Duration, interval: Duration, attempt: F) -> Received
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Attempt>,
{
    poll_with_waker(max_wait, interval, None, attempt).await
}

/// Like [`poll`], ending each pause early when `waker` changes. `waker` is marked seen before
/// each attempt so a notification arriving during an attempt wakes the pause after it.
pub(crate) async fn poll_with_waker<F, Fut>(
    max_wait: Duration,
    interval: Duration,
    mut waker: Option<tokio::sync::watch::Receiver<u64>>,
    mut attempt: F,
) -> Received
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Attempt>,
{
    let give_up = tokio::time::Instant::now() + max_wait;
    loop {
        if let Some(woken) = &mut waker {
            let _ = woken.borrow_and_update();
        }
        let Attempt {
            received,
            retry_now,
        } = attempt().await;
        if !received.deliveries.is_empty() || received.error.is_some() {
            return received;
        }
        let now = tokio::time::Instant::now();
        if now >= give_up {
            return Received::default();
        }
        if !retry_now {
            let pause = interval.min(give_up - now);
            if let Some(woken) = &mut waker {
                tokio::select! {
                    () = tokio::time::sleep(pause) => {}
                    changed = woken.changed() => {
                        if changed.is_err() {
                            waker = None;
                            let remaining = give_up.saturating_duration_since(tokio::time::Instant::now());
                            if !remaining.is_zero() {
                                tokio::time::sleep(interval.min(remaining)).await;
                            }
                        }
                    }
                }
            } else {
                tokio::time::sleep(pause).await;
            }
        }
    }
}
