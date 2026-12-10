//! The Postgres transport (`--transport sql` on the worker).
//!
//! The worker owns the schema and applies its migrations at startup; this producer never runs DDL.
//! It writes `async_requests` rows, flags them cancelled, and leases `async_results` rows through
//! the schema's `async_claim_results` and `async_ack_result` functions.
//!
//! With [`SqlConfig::result_notifications`] the producer also listens for the worker's result
//! notifications (see [`notify`]) and `receive` wakes on them instead of waiting out its poll
//! interval; polling continues as the fallback.

pub mod notify;

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Postgres, Transaction};
use tokio::sync::watch;

use crate::clock::{Clock, OpensslTokens, SystemClock, TokenSource};
use crate::producer::{
    Attempt, ConfigError, Delivery, Depth, Lease, LeaseKind, Producer, ProducerError, Received,
    SubmitOutcome, UnparsableReason, UnparsableResult, poll, validate_all,
};
use crate::sql::notify::ResultListener;
use crate::wire::{
    Envelope, PayloadPlacement, QueueName, Request, RequestId, RequestToken, ResultMessage, Route,
};

/// Schema version this producer is written against.
pub const EXPECTED_SCHEMA_VERSION: i32 = 2;

/// Number of partitions each queue hashes request ids into.
pub const PARTITIONS: u32 = 64;

const MIGRATION_LOCK_KEY: i64 = 0x6173_796e_6371;
const UNDEFINED_TABLE: &str = "42P01";
const ENQUEUE_CHUNK: usize = 1_000;

/// Settings of a [`SqlProducer`].
#[derive(Clone)]
pub struct SqlConfig {
    /// Postgres URL, `postgres://user:pass@host:port/db`.
    pub url: String,
    /// Queue the worker dispatches from. Must match a `queue_name` in the worker's transport
    /// config.
    pub request_queue: QueueName,
    /// Result route the worker writes to and this producer receives from.
    pub result_queue: QueueName,
    /// How long `receive` waits between checks of an empty result route.
    pub poll_interval: Duration,
    /// How long a received result stays leased before another receiver may take it.
    pub lease_ttl: Duration,
    /// Most connections the producer's pool opens.
    pub max_connections: u32,
    /// Listen for the result notifications a worker with `notify_results` sends, on one extra
    /// connection outside the pool, and wake `receive` on them. Polling at
    /// [`Self::poll_interval`] continues either way.
    pub result_notifications: bool,
}

impl SqlConfig {
    /// Settings with the worker's default request queue `request-sql`, a one second poll
    /// interval, a five minute lease, up to eight connections and no result notifications.
    pub fn new(url: impl Into<String>, result_queue: QueueName) -> Self {
        Self {
            url: url.into(),
            request_queue: QueueName::from_static("request-sql"),
            result_queue,
            poll_interval: Duration::from_secs(1),
            lease_ttl: Duration::from_secs(300),
            max_connections: 8,
            result_notifications: false,
        }
    }
}

impl fmt::Debug for SqlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlConfig")
            .field("request_queue", &self.request_queue)
            .field("result_queue", &self.result_queue)
            .field("poll_interval", &self.poll_interval)
            .field("lease_ttl", &self.lease_ttl)
            .field("max_connections", &self.max_connections)
            .field("result_notifications", &self.result_notifications)
            .finish_non_exhaustive()
    }
}

/// Opening a [`SqlProducer`] failed.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The configuration is unusable.
    #[error("invalid sql producer config")]
    Config(#[from] ConfigError),
    /// The database has no transport schema: no worker has started against it.
    #[error(
        "sql transport schema not initialized: start an llm-d-async worker against this database"
    )]
    SchemaMissing,
    /// The database schema is older than this producer expects.
    #[error(
        "sql transport schema is at version {found}, the producer expects {expected}: upgrade the llm-d-async worker"
    )]
    SchemaBehind {
        /// Version recorded in the database.
        found: i32,
        /// Version this producer expects.
        expected: i32,
    },
    /// The URL is invalid, the server is unreachable, or a statement failed.
    #[error("postgres")]
    Sql(#[from] sqlx::Error),
}

/// [`Producer`] on the Postgres transport.
///
/// `submit_many` inserts every request in one transaction. Rows that already exist for an
/// `(id, token)` are left as they are. Outcomes:
///
/// ```text
/// failure                                            outcome
/// none                                               Enqueued, every request
/// SQLSTATE class 22 (data exception) or 23           each request is inserted again in its own
/// (integrity violation) before the commit            transaction: Enqueued, or Rejected for the
///                                                    requests the server refuses
/// any other server error, a connection, pool or      Unknown, every request
/// protocol failure, or any failure of the commit
/// ```
///
/// Before the commit a failure rolls the transaction back, so nothing was enqueued and a
/// same-token resubmission is safe for both Rejected and Unknown.
///
/// `cancel` flags every stored generation of each id in every queue. Leases run on the database
/// clock: renewal extends an unexpired lease, a lapsed lease cannot be renewed, but it can still
/// be acked as long as nobody reclaimed the result. `receive` leases through one statement; if
/// its reply is lost, the leases it took are stranded until their TTL lapses. An unparsable
/// record carries the row's id and token.
///
/// With result notifications, `receive` subscribes to the listener's wake-ups before each claim,
/// so a notification that arrives while the claim runs still ends the wait that follows it.
pub struct SqlProducer<C = SystemClock, T = OpensslTokens> {
    pool: PgPool,
    request_queue: QueueName,
    result_queue: QueueName,
    poll_interval: Duration,
    lease_ttl_millis: i64,
    clock: C,
    owners: T,
    listener: Option<ResultListener>,
}

impl<C, T> fmt::Debug for SqlProducer<C, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlProducer")
            .field("request_queue", &self.request_queue)
            .field("result_queue", &self.result_queue)
            .finish_non_exhaustive()
    }
}

impl<C: Clock, T: TokenSource> SqlProducer<C, T> {
    /// Connects and verifies the schema version without changing it. A schema newer than
    /// [`EXPECTED_SCHEMA_VERSION`] is accepted so workers can be rolled back after a migration.
    /// `owners` draws the claim-owner token of every receive.
    ///
    /// # Errors
    ///
    /// [`OpenError::SchemaMissing`] or [`OpenError::SchemaBehind`] when no worker has migrated
    /// the database far enough, [`OpenError::Config`] for a zero setting, or [`OpenError::Sql`].
    pub async fn open(config: SqlConfig, clock: C, owners: T) -> Result<Self, OpenError> {
        for (name, value) in [
            ("poll_interval", config.poll_interval),
            ("lease_ttl", config.lease_ttl),
        ] {
            if value.is_zero() {
                return Err(ConfigError::ZeroDuration(name).into());
            }
        }
        if config.max_connections == 0 {
            return Err(ConfigError::ZeroConnections.into());
        }
        let options: PgConnectOptions = config.url.parse()?;
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(options.clone())
            .await?;
        check_schema(&pool).await?;
        let listener = if config.result_notifications {
            Some(ResultListener::start(&options, config.result_queue.as_str()).await)
        } else {
            None
        };
        Ok(Self {
            pool,
            request_queue: config.request_queue,
            result_queue: config.result_queue,
            poll_interval: config.poll_interval,
            lease_ttl_millis: i64::try_from(config.lease_ttl.as_millis())
                .unwrap_or(i64::MAX)
                .max(1),
            clock,
            owners,
            listener,
        })
    }

    /// Whether the result listener has a live session, updated as sessions come and go;
    /// `None` without result notifications.
    #[must_use]
    pub fn result_listener_connected(&self) -> Option<watch::Receiver<bool>> {
        self.listener.as_ref().map(ResultListener::connected)
    }

    fn rows(&self, requests: &[Request]) -> Result<Rows, ProducerError> {
        let now = self.clock.now();
        validate_all(requests, now)?;
        let created_base = unix_micros(now);
        let mut rows = Rows::with_capacity(requests.len());
        for (index, request) in requests.iter().enumerate() {
            let offset = i64::try_from(index).unwrap_or(i64::MAX);
            rows.push(
                request,
                &self.request_queue,
                &self.result_queue,
                created_base.saturating_add(offset),
            )?;
        }
        Ok(rows)
    }

    /// Inserts `rows` in one transaction, reporting one outcome per row. A deterministic server
    /// refusal of a multi-row call inserts each row on its own, so one bad row does not fail
    /// the others.
    async fn insert(&self, rows: &Rows) -> Vec<SubmitOutcome> {
        let outcome = self.insert_all(rows.chunks(ENQUEUE_CHUNK)).await;
        let count = rows.len();
        if count > 1 && matches!(outcome, SubmitOutcome::Rejected(_)) {
            let mut outcomes = Vec::with_capacity(count);
            for row in rows.chunks(1) {
                outcomes.push(self.insert_all(std::iter::once(row)).await);
            }
            return outcomes;
        }
        vec![outcome; count]
    }

    /// Inserts `chunks` in one transaction.
    async fn insert_all(&self, chunks: impl Iterator<Item = RowsChunk<'_>>) -> SubmitOutcome {
        let written = async {
            let mut tx = self.pool.begin().await?;
            for chunk in chunks {
                insert_chunk(&mut tx, chunk).await?;
            }
            Ok::<_, sqlx::Error>(tx)
        };
        let tx = match written.await {
            Ok(tx) => tx,
            Err(error) if refuses_the_request(&error) => {
                return SubmitOutcome::Rejected(Arc::new(error.into()));
            }
            Err(error) => return SubmitOutcome::Unknown(Arc::new(error.into())),
        };
        match tx.commit().await {
            Ok(()) => SubmitOutcome::Enqueued,
            Err(error) => SubmitOutcome::Unknown(Arc::new(error.into())),
        }
    }

    async fn claim(&self, limit: NonZeroUsize) -> Result<Vec<Delivery>, ProducerError> {
        let owner = self.owners.token().map_err(ProducerError::Token)?;
        let mut rows: Vec<(i64, String, String, String)> = sqlx::query_as(
            "SELECT seq, id, request_token, payload FROM async_claim_results($1, $2, $3, $4)",
        )
        .bind(self.result_queue.as_str())
        .bind(owner.as_str())
        .bind(self.lease_ttl_millis)
        .bind(i32::try_from(limit.get()).unwrap_or(i32::MAX))
        .fetch_all(&self.pool)
        .await?;
        rows.sort_by_key(|row| row.0);
        Ok(rows
            .into_iter()
            .map(|(seq, id, token, payload)| Delivery {
                result: parse_row(id, token, payload),
                lease: Lease(LeaseKind::Sql {
                    seq,
                    owner: owner.clone(),
                }),
            })
            .collect())
    }

    async fn receive_once(&self, limit: NonZeroUsize) -> Attempt {
        let received = match self.claim(limit).await {
            Ok(deliveries) => Received {
                deliveries,
                error: None,
            },
            Err(error) => Received {
                deliveries: Vec::new(),
                error: Some(error),
            },
        };
        Attempt {
            received,
            retry_now: false,
        }
    }
}

#[async_trait]
impl<C: Clock, T: TokenSource> Producer for SqlProducer<C, T> {
    async fn submit_many(&self, requests: &[Request]) -> Result<Vec<SubmitOutcome>, ProducerError> {
        let rows = self.rows(requests)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self.insert(&rows).await)
    }

    async fn cancel(&self, ids: &[RequestId]) -> Result<(), ProducerError> {
        if ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<&str> = ids.iter().map(RequestId::as_str).collect();
        sqlx::query("UPDATE async_requests SET cancelled = 1 WHERE id = ANY($1::text[])")
            .bind(ids)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn receive(&self, limit: NonZeroUsize, max_wait: Duration) -> Received {
        match &self.listener {
            Some(listener) => {
                poll_woken(max_wait, self.poll_interval, listener, || {
                    self.receive_once(limit)
                })
                .await
            }
            None => poll(max_wait, self.poll_interval, || self.receive_once(limit)).await,
        }
    }

    async fn renew(&self, lease: &Lease) -> Result<(), ProducerError> {
        let (seq, owner) = sql_lease(lease)?;
        let renewed = sqlx::query(
            "WITH now AS (SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms) \
             UPDATE async_results SET claim_expires_ms = now.ms + $3 FROM now \
             WHERE seq = $1 AND claim_owner = $2 AND claim_expires_ms > now.ms",
        )
        .bind(seq)
        .bind(owner)
        .bind(self.lease_ttl_millis)
        .execute(&self.pool)
        .await?;
        if renewed.rows_affected() == 1 {
            Ok(())
        } else {
            Err(ProducerError::OwnershipLost)
        }
    }

    async fn ack(&self, lease: &Lease) -> Result<(), ProducerError> {
        let (seq, owner) = sql_lease(lease)?;
        let acked: bool = sqlx::query_scalar("SELECT async_ack_result($1, $2)")
            .bind(seq)
            .bind(owner)
            .fetch_one(&self.pool)
            .await?;
        if acked {
            Ok(())
        } else {
            Err(ProducerError::OwnershipLost)
        }
    }

    async fn depth(&self) -> Result<Depth, ProducerError> {
        let (requests, results): (i64, i64) = sqlx::query_as(
            "SELECT \
                (SELECT COUNT(*) FROM async_requests WHERE queue = $1 AND dispatch_epoch = 0), \
                (SELECT COUNT(*) FROM async_results WHERE route = $2 AND claim_expires_ms = 0)",
        )
        .bind(self.request_queue.as_str())
        .bind(self.result_queue.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(Depth {
            pending_requests: u64::try_from(requests).unwrap_or(0),
            pending_results: u64::try_from(results).unwrap_or(0),
        })
    }

    async fn close(&self) -> Result<(), ProducerError> {
        if let Some(listener) = &self.listener {
            listener.close().await;
        }
        self.pool.close().await;
        Ok(())
    }
}

/// [`poll`], ending each pause early when `listener` wakes. The wake-up receiver is taken
/// before every attempt, so a notification during the attempt ends the pause after it.
async fn poll_woken<F, Fut>(
    max_wait: Duration,
    interval: Duration,
    listener: &ResultListener,
    mut attempt: F,
) -> Received
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Attempt>,
{
    let give_up = tokio::time::Instant::now() + max_wait;
    loop {
        let mut woken = listener.waker();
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
            tokio::select! {
                () = tokio::time::sleep(interval.min(give_up - now)) => {}
                changed = woken.changed() => {
                    if changed.is_err() {
                        tokio::time::sleep(interval.min(give_up - now)).await;
                    }
                }
            }
        }
    }
}

/// Reads the schema version as the worker records it, then, if it is missing or behind, waits
/// for any migration in progress and reads it again before failing.
async fn check_schema(pool: &PgPool) -> Result<i32, OpenError> {
    if let Some(version) = read_version(pool).await?
        && version >= EXPECTED_SCHEMA_VERSION
    {
        log_if_newer(version);
        return Ok(version);
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(MIGRATION_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let version = read_version(&mut *tx)
        .await?
        .ok_or(OpenError::SchemaMissing)?;
    tx.rollback().await?;
    if version < EXPECTED_SCHEMA_VERSION {
        return Err(OpenError::SchemaBehind {
            found: version,
            expected: EXPECTED_SCHEMA_VERSION,
        });
    }
    log_if_newer(version);
    Ok(version)
}

async fn read_version<'e, E>(executor: E) -> Result<Option<i32>, sqlx::Error>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let read = sqlx::query_scalar::<_, i32>(
        "SELECT COALESCE(MAX(version), 0) FROM async_schema_migrations",
    )
    .fetch_one(executor)
    .await;
    match read {
        Ok(version) => Ok(Some(version)),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(UNDEFINED_TABLE) => {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn log_if_newer(version: i32) {
    if version > EXPECTED_SCHEMA_VERSION {
        tracing::info!(
            database_version = version,
            expected_version = EXPECTED_SCHEMA_VERSION,
            "sql transport schema is newer than this producer expects"
        );
    }
}

/// FNV-1a 32-bit hash of `id`, reduced to its partition.
pub fn partition_of(id: &RequestId) -> i32 {
    let hash = id.as_str().bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    i32::try_from(hash % PARTITIONS).unwrap_or(0)
}

fn sql_lease(lease: &Lease) -> Result<(i64, &str), ProducerError> {
    match &lease.0 {
        LeaseKind::Sql { seq, owner } => Ok((*seq, owner.as_str())),
        LeaseKind::Redis { .. } => Err(ProducerError::ForeignLease),
    }
}

fn unix_micros(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
    })
}

/// Column arrays of `async_requests` rows, bound to one `unnest` insert per chunk.
#[derive(Debug, Default, PartialEq, Eq)]
struct Rows {
    ids: Vec<String>,
    tokens: Vec<String>,
    queues: Vec<String>,
    partitions: Vec<i32>,
    deadlines: Vec<i64>,
    envelopes: Vec<String>,
    payloads: Vec<Vec<u8>>,
    created: Vec<i64>,
}

struct RowsChunk<'a> {
    ids: &'a [String],
    tokens: &'a [String],
    queues: &'a [String],
    partitions: &'a [i32],
    deadlines: &'a [i64],
    envelopes: &'a [String],
    payloads: &'a [Vec<u8>],
    created: &'a [i64],
}

impl Rows {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            ids: Vec::with_capacity(capacity),
            tokens: Vec::with_capacity(capacity),
            queues: Vec::with_capacity(capacity),
            partitions: Vec::with_capacity(capacity),
            deadlines: Vec::with_capacity(capacity),
            envelopes: Vec::with_capacity(capacity),
            payloads: Vec::with_capacity(capacity),
            created: Vec::with_capacity(capacity),
        }
    }

    fn push(
        &mut self,
        request: &Request,
        request_queue: &QueueName,
        result_queue: &QueueName,
        created_at: i64,
    ) -> Result<(), serde_json::Error> {
        let envelope = Envelope::new(
            request,
            Route {
                request_queue_name: request_queue,
                result_queue_name: result_queue,
                enqueue_seq: None,
                payload_ref: None,
            },
            PayloadPlacement::Apart,
        )
        .to_json()?;
        self.ids.push(request.id.as_str().to_owned());
        self.tokens.push(request.token.as_str().to_owned());
        self.queues.push(request_queue.as_str().to_owned());
        self.partitions.push(partition_of(&request.id));
        self.deadlines.push(request.deadline.0);
        self.envelopes.push(envelope);
        self.payloads.push(
            request
                .payload
                .as_deref()
                .map_or_else(Vec::new, |payload| payload.get().as_bytes().to_vec()),
        );
        self.created.push(created_at);
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    fn len(&self) -> usize {
        self.ids.len()
    }

    fn chunks(&self, size: usize) -> impl Iterator<Item = RowsChunk<'_>> {
        self.ids
            .chunks(size)
            .zip(self.tokens.chunks(size))
            .zip(self.queues.chunks(size))
            .zip(self.partitions.chunks(size))
            .zip(self.deadlines.chunks(size))
            .zip(self.envelopes.chunks(size))
            .zip(self.payloads.chunks(size))
            .zip(self.created.chunks(size))
            .map(
                |(
                    ((((((ids, tokens), queues), partitions), deadlines), envelopes), payloads),
                    created,
                )| {
                    RowsChunk {
                        ids,
                        tokens,
                        queues,
                        partitions,
                        deadlines,
                        envelopes,
                        payloads,
                        created,
                    }
                },
            )
    }
}

async fn insert_chunk(
    tx: &mut Transaction<'_, Postgres>,
    chunk: RowsChunk<'_>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO async_requests \
            (id, request_token, queue, partition_id, deadline, envelope, payload, created_at) \
         SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::bigint[], \
            $6::text[], $7::bytea[], $8::bigint[]) \
         ON CONFLICT (id, request_token) DO NOTHING",
    )
    .bind(chunk.ids)
    .bind(chunk.tokens)
    .bind(chunk.queues)
    .bind(chunk.partitions)
    .bind(chunk.deadlines)
    .bind(chunk.envelopes)
    .bind(chunk.payloads)
    .bind(chunk.created)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Whether `error` is the server refusing the rows themselves: SQLSTATE class 22 (data
/// exception) or 23 (integrity violation). Inserting the same rows again fails the same way.
fn refuses_the_request(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|code| code.starts_with("22") || code.starts_with("23")),
        _ => false,
    }
}

fn parse_row(
    id: String,
    token: String,
    payload: String,
) -> Result<ResultMessage, UnparsableResult> {
    let request_token = RequestToken::from_wire(token);
    match ResultMessage::from_json(payload.as_bytes()) {
        Ok(mut result) => {
            result.request_token = request_token;
            Ok(result)
        }
        Err(error) => Err(UnparsableResult {
            raw: payload.into_bytes(),
            id: RequestId::new(id).ok(),
            request_token,
            reason: UnparsableReason::Json(error),
        }),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::value::RawValue;

    use crate::producer::{Lease, LeaseKind, ProducerError, UnparsableReason};
    use crate::sql::{Rows, parse_row, partition_of, sql_lease};
    use crate::wire::{QueueName, Request, RequestId, RequestToken, UnixSeconds};

    #[test]
    fn partition_hash_vectors() {
        for (id, partition) in [
            ("req-1", 17),
            ("a", 44),
            ("request-42", 43),
            ("batch_req_0123456789abcdef0123456789abcdef", 17),
        ] {
            assert_eq!(
                partition_of(&RequestId::new(id).unwrap()),
                partition,
                "{id}"
            );
        }
    }

    #[test]
    fn maps_requests_to_columns() {
        let token = RequestToken::from_bytes([0xcd; 16]);
        let requests = QueueName::new("requests").unwrap();
        let results = QueueName::new("results").unwrap();
        let mut with_payload = Request::new(
            RequestId::new("req-1").unwrap(),
            token.clone(),
            UnixSeconds(10),
            UnixSeconds(20),
            Some(RawValue::from_string(r#"{ "prompt" : "p" }"#.to_owned()).unwrap()),
        );
        with_payload.model = Some("m".into());
        let without_payload = Request::new(
            RequestId::new("a").unwrap(),
            token.clone(),
            UnixSeconds(10),
            UnixSeconds(30),
            None,
        );
        let mut rows = Rows::with_capacity(2);
        rows.push(&with_payload, &requests, &results, 1_000)
            .unwrap();
        rows.push(&without_payload, &requests, &results, 1_001)
            .unwrap();
        let tok = token.as_str();
        assert_eq!(
            rows,
            Rows {
                ids: vec!["req-1".into(), "a".into()],
                tokens: vec![tok.into(), tok.into()],
                queues: vec!["requests".into(), "requests".into()],
                partitions: vec![17, 44],
                deadlines: vec![20, 30],
                envelopes: vec![
                    format!(
                        r#"{{"internal":{{"request_token":"{tok}","request_queue_name":"requests","result_queue_name":"results"}},"request_kind":"plain","data":{{"id":"req-1","created":10,"deadline":20,"payload":null,"model":"m"}}}}"#
                    ),
                    format!(
                        r#"{{"internal":{{"request_token":"{tok}","request_queue_name":"requests","result_queue_name":"results"}},"request_kind":"plain","data":{{"id":"a","created":10,"deadline":30,"payload":null}}}}"#
                    ),
                ],
                payloads: vec![br#"{ "prompt" : "p" }"#.to_vec(), Vec::new()],
                created: vec![1_000, 1_001],
            }
        );
    }

    #[test]
    fn chunks_rows_in_order() {
        let token = RequestToken::from_bytes([0; 16]);
        let queue = QueueName::new("q").unwrap();
        let mut rows = Rows::with_capacity(5);
        for i in 0..5 {
            let request = Request::new(
                RequestId::new(format!("r{i}")).unwrap(),
                token.clone(),
                UnixSeconds(1),
                UnixSeconds(2),
                None,
            );
            rows.push(&request, &queue, &queue, i).unwrap();
        }
        let chunks: Vec<Vec<String>> = rows.chunks(2).map(|c| c.ids.to_vec()).collect();
        assert_eq!(
            chunks,
            [vec!["r0", "r1"], vec!["r2", "r3"], vec!["r4"]]
                .map(|c| c.into_iter().map(String::from).collect::<Vec<_>>())
        );
        assert!(rows.chunks(2).all(|c| c.created.len() == c.ids.len()
            && c.payloads.len() == c.ids.len()
            && c.envelopes.len() == c.ids.len()));
    }

    #[test]
    fn row_token_wins_over_the_record() {
        let parsed = parse_row(
            "stale".into(),
            "row-token".into(),
            r#"{"id":"stale","request_token":"not-this-generation","status_code":200,"payload":"{}"}"#
                .into(),
        )
        .unwrap();
        assert_eq!(parsed.request_token.unwrap().as_str(), "row-token");

        let legacy = parse_row(
            "legacy".into(),
            "row-token".into(),
            r#"{"id":"legacy"}"#.into(),
        )
        .unwrap();
        assert_eq!(legacy.request_token.unwrap().as_str(), "row-token");
    }

    #[test]
    fn unparsable_rows_keep_their_identity() {
        let bad = parse_row("bad".into(), "row-token".into(), "not json".into()).unwrap_err();
        assert_eq!(bad.id.unwrap().as_str(), "bad");
        assert_eq!(bad.request_token.unwrap().as_str(), "row-token");
        assert_eq!(bad.raw, b"not json");
        assert!(matches!(bad.reason, UnparsableReason::Json(_)));

        let anonymous = parse_row(String::new(), String::new(), "{}".into()).unwrap_err();
        assert_eq!(anonymous.id, None);
        assert_eq!(anonymous.request_token, None);
    }

    #[test]
    fn rejects_leases_from_another_transport() {
        let owner = RequestToken::from_bytes([2; 16]);
        let sql = Lease(LeaseKind::Sql {
            seq: 7,
            owner: owner.clone(),
        });
        assert_eq!(sql_lease(&sql).unwrap(), (7, owner.as_str()));
        let redis = Lease(LeaseKind::Redis {
            claim_id: b"c".to_vec(),
            owner,
        });
        assert!(matches!(
            sql_lease(&redis),
            Err(ProducerError::ForeignLease)
        ));
    }
}
