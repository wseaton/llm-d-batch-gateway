// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Quota reservations of uploads, grouped per tenant.
//!
//! Reservations of one tenant run under its quota lock, one group at a
//! time. Reservations that arrive while a group of their tenant is in
//! flight wait in a queue, and the next group takes the whole queue in one
//! transaction: one lock, one fold of the usage ledger, one insert of every
//! pending row, one commit. Each file is granted `min(max_bytes, remaining
//! quota)` in arrival order, the grants of running them one at a time.
//!
//! ```text
//!   reserve ──no group in flight──▶ lead [own]
//!      │                                │ one transaction:
//!      └──group in flight──▶ queue      │ lock, fold, insert all, commit
//!                              ▲        ▼
//!                              │   reply to each member
//!                              │        │
//!                              └────────┴──queue not empty──▶ first live waiter
//!                                                             leads [own, rest]
//! ```
//!
//! A group runs in the future of the caller that leads it. When that future
//! is dropped, the queue passes to the next waiter and the members of the
//! dropped group join again; a member whose row did commit finds it as an
//! identical retry.

use std::{
    collections::HashMap,
    fmt,
    sync::{Mutex, MutexGuard, PoisonError},
};

use batch_gateway_core::files::catalog::{BackendFailure, CatalogBackendError, NewFile};
use sqlx::AssertSqlSafe;
use tokio::sync::oneshot;

use crate::{
    files::{
        Attempt, Domain, NOW, PostgresFileCatalog, QUOTA_LOCK_SQL,
        request::{identical_pending, is_unique_violation},
        secs_ceil, to_u64,
    },
    retry::with_retry,
};

/// One pending file and what it asks to reserve.
#[derive(Debug)]
struct Request {
    /// The pending file.
    file: NewFile,
    /// Most bytes to reserve.
    max_bytes: i64,
    /// Seconds after creation at which the file is abandoned.
    abandon_after: i64,
}

impl Request {
    /// The request of `file` reserving up to `max_bytes`.
    fn new(file: &NewFile, max_bytes: u64) -> Result<Self, CatalogBackendError> {
        Ok(Self {
            file: file.clone(),
            max_bytes: i64::try_from(max_bytes).unwrap_or(i64::MAX),
            abandon_after: secs_ceil(file.abandon_after)?,
        })
    }
}

/// A request waiting for its group.
struct Waiter {
    /// The request.
    request: Request,
    /// Where its turn is sent.
    turn: oneshot::Sender<Turn>,
}

/// What a waiter is told.
enum Turn {
    /// Its reservation ran, with this outcome.
    Done(Attempt<u64>),
    /// It leads the next group, with these other members.
    Lead(Vec<Waiter>),
}

/// Reservations of one catalog waiting for their group, per tenant. A
/// tenant has an entry while one of its groups is in flight.
#[derive(Default)]
pub(crate) struct Reservations {
    /// Waiters per tenant.
    waiting: Mutex<HashMap<String, Vec<Waiter>>>,
}

impl fmt::Debug for Reservations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservations")
            .field("tenants", &self.lock().len())
            .finish()
    }
}

impl Reservations {
    /// The waiters, which no code path leaves inconsistent on a panic.
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Vec<Waiter>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue `request` behind the tenant's group in flight and return where
    /// its turn arrives, or, when no group is in flight, open the tenant's
    /// entry and give the request back: the caller leads.
    fn join(&self, request: Request) -> Result<oneshot::Receiver<Turn>, Box<Request>> {
        let mut waiting = self.lock();
        let tenant = request.file.owner.tenant_id();
        if let Some(queue) = waiting.get_mut(tenant) {
            let (turn, receiver) = oneshot::channel();
            queue.push(Waiter { request, turn });
            return Ok(receiver);
        }
        waiting.insert(tenant.to_owned(), Vec::new());
        Err(Box::new(request))
    }

    /// Pass the tenant's queue to its first waiter that is still waiting, or
    /// close the tenant's entry when none is.
    fn hand_off(&self, tenant: &str) {
        let mut waiting = self.lock();
        let mut queue = waiting
            .get_mut(tenant)
            .map(std::mem::take)
            .unwrap_or_default()
            .into_iter();
        while let Some(next) = queue.next() {
            match next.turn.send(Turn::Lead(queue.collect())) {
                Ok(()) => return,
                Err(unsent) => queue = unsent.into_waiters().into_iter(),
            }
        }
        waiting.remove(tenant);
    }
}

impl Turn {
    /// The waiters a turn carries.
    fn into_waiters(self) -> Vec<Waiter> {
        match self {
            Self::Lead(waiters) => waiters,
            Self::Done(_) => Vec::new(),
        }
    }
}

/// Hands the tenant's queue off when the group's leader finishes or its
/// future is dropped.
struct HandOff<'a> {
    /// The queues.
    reservations: &'a Reservations,
    /// The tenant of the group.
    tenant: &'a str,
}

impl Drop for HandOff<'_> {
    fn drop(&mut self) {
        self.reservations.hand_off(self.tenant);
    }
}

/// Reserve up to `max_bytes` of quota for `file` and insert it pending, in
/// the next group of its tenant.
pub(crate) async fn reserve(
    c: &PostgresFileCatalog,
    file: &NewFile,
    max_bytes: u64,
) -> Attempt<u64> {
    loop {
        let (own, others) = match c.reservations.join(Request::new(file, max_bytes)?) {
            Err(own) => (*own, Vec::new()),
            Ok(receiver) => match receiver.await {
                Ok(Turn::Done(outcome)) => return outcome,
                Ok(Turn::Lead(others)) => (Request::new(file, max_bytes)?, others),
                Err(_leader_dropped) => continue,
            },
        };
        return lead(c, own, others).await;
    }
}

/// Run one group of `own` and the waiters still waiting among `others`,
/// reply to each of them, and hand the queue off.
async fn lead(c: &PostgresFileCatalog, own: Request, others: Vec<Waiter>) -> Attempt<u64> {
    let tenant = own.file.owner.tenant_id().to_owned();
    let _hand_off = HandOff {
        reservations: &c.reservations,
        tenant: &tenant,
    };
    let others: Vec<Waiter> = others
        .into_iter()
        .filter(|waiter| !waiter.turn.is_closed())
        .collect();
    let requests: Vec<&Request> = std::iter::once(&own)
        .chain(others.iter().map(|waiter| &waiter.request))
        .collect();
    let mut outcomes = run_group(c, &requests).await.into_iter();
    let own_outcome = outcomes.next().unwrap_or_else(|| Err(missing_outcome()));
    for (waiter, outcome) in others.into_iter().zip(outcomes) {
        let _closed = waiter.turn.send(Turn::Done(outcome));
    }
    own_outcome
}

/// The error of a group that returned fewer outcomes than members.
fn missing_outcome() -> CatalogBackendError {
    CatalogBackendError::new(
        BackendFailure::NonRetryable,
        "reservation group returned no outcome",
    )
}

/// One outcome per request, in order. A group of several that fails for
/// good is run again one request at a time, so one request's failure is
/// not every member's.
async fn run_group(c: &PostgresFileCatalog, requests: &[&Request]) -> Vec<Attempt<u64>> {
    match with_retry(|| reserve_once(c, requests)).await {
        Ok(outcomes) => outcomes.into_iter().map(Ok).collect(),
        Err(error) if requests.len() > 1 && error.failure == BackendFailure::NonRetryable => {
            let mut outcomes = Vec::with_capacity(requests.len());
            for request in requests {
                outcomes.push(
                    with_retry(|| reserve_once(c, std::slice::from_ref(request)))
                        .await
                        .and_then(|mut one| one.pop().ok_or_else(missing_outcome)),
                );
            }
            outcomes
        }
        Err(error) => requests.iter().map(|_| Err(error.clone())).collect(),
    }
}

/// One attempt of a group: take the tenant's quota lock, fold its usage
/// ledger, insert every request's pending row with its grant, and record
/// the new total, in one transaction. A request whose ID exists gets the
/// existing reservation when it is an identical retry, else a conflict.
async fn reserve_once(
    c: &PostgresFileCatalog,
    requests: &[&Request],
) -> Result<Vec<Result<u64, Domain>>, CatalogBackendError> {
    let Some(first) = requests.first() else {
        return Ok(Vec::new());
    };
    let tenant = first.file.owner.tenant_id();
    let mut tx = c.begin().await?;
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.files.as_str())
        .bind(tenant)
        .execute(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    let column = |value: fn(&Request) -> &str| -> Vec<&str> {
        requests.iter().map(|request| value(request)).collect()
    };
    let granted: Vec<(String, i64)> = match sqlx::query_as(AssertSqlSafe(group_sql(c)))
        .bind(tenant)
        .bind(c.tenant_limit_bytes)
        .bind(column(|r| r.file.id.as_str()))
        .bind(column(|r| r.file.owner.issuer()))
        .bind(column(|r| r.file.owner.subject()))
        .bind(column(|r| &r.file.storage_key))
        .bind(column(|r| &r.file.filename))
        .bind(requests.iter().map(|r| r.max_bytes).collect::<Vec<_>>())
        .bind(requests.iter().map(|r| r.abandon_after).collect::<Vec<_>>())
        .fetch_all(&mut *tx)
        .await
    {
        Ok(granted) => granted,
        Err(e) if requests.len() == 1 && is_unique_violation(&e) => {
            return Ok(vec![Err(Domain::Conflict)]);
        }
        Err(e) => return Err(c.backend_error(&e)),
    };
    let granted: HashMap<String, i64> = granted.into_iter().collect();
    let mut outcomes = Vec::with_capacity(requests.len());
    for request in requests {
        outcomes.push(match granted.get(request.file.id.as_str()) {
            Some(&bytes) => Ok(to_u64(bytes, "reserve")?),
            None => identical_pending(c, &mut *tx, &request.file)
                .await?
                .unwrap_or(Err(Domain::Conflict)),
        });
    }
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(outcomes)
}

/// The statement of a group, run under the tenant's quota lock so the fold
/// sees every earlier reservation. Parameters: `$1` tenant, `$2` limit, then
/// one array per column in arrival order: IDs, issuers, subjects, storage
/// keys, filenames, most bytes, abandon delays. Request `n` is granted the
/// remaining quota less what requests before it asked, clamped to
/// `[0, max_bytes]`, which is what running them one at a time grants.
/// Returns the ID and grant of every inserted row.
fn group_sql(c: &PostgresFileCatalog) -> String {
    let (files, usage) = (&c.files, &c.usage);
    format!(
        "WITH folded AS (DELETE FROM {usage} WHERE tenant_id = $1 RETURNING bytes), \
              used AS (SELECT coalesce(sum(bytes), 0) AS bytes FROM folded), \
              asked AS ( \
                SELECT * FROM unnest($3::text[], $4::text[], $5::text[], $6::text[], \
                                     $7::text[], $8::bigint[], $9::bigint[]) \
                  WITH ORDINALITY AS a(id, issuer, subject, storage_key, filename, max_bytes, \
                                       abandon_after, n)), \
              granted AS ( \
                SELECT asked.*, least(asked.max_bytes, greatest($2 - used.bytes \
                  - coalesce(sum(asked.max_bytes) OVER (ORDER BY asked.n \
                      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0), 0))::bigint AS bytes \
                FROM asked CROSS JOIN used), \
              inserted AS ( \
                INSERT INTO {files} (id, tenant_id, owner_issuer, owner_subject, storage_key, \
                                     filename, state, bytes, charge_on_completion, abandon_at) \
                SELECT id, $1, issuer, subject, storage_key, filename, 'pending', bytes, false, \
                       {NOW} + abandon_after FROM granted ORDER BY n \
                ON CONFLICT (id) DO NOTHING RETURNING id, bytes), \
              total AS (SELECT used.bytes + coalesce((SELECT sum(bytes) FROM inserted), 0) \
                          AS bytes FROM used), \
              recorded AS (INSERT INTO {usage} (tenant_id, bytes) \
                           SELECT $1, bytes::bigint FROM total WHERE bytes <> 0) \
         SELECT id, bytes FROM inserted"
    )
}
