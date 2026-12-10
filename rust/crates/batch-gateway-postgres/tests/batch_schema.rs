//! The batches schema upgrade from version 1, the schema without trace
//! context, against a real Postgres: rows in every status survive and are
//! claimable without a trace context, new batches store theirs, concurrent
//! initialization upgrades once, unknown versions are refused, and the
//! trace context columns are constrained.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog as _, NewBatch},
        model::{BatchId, BatchStatus},
        ownership::{BatchOwnership as _, WorkerId},
    },
    ids::OpensslRandom,
    sealing::SealedBytes,
    trace_context::TraceContext,
};
use batch_gateway_postgres::{
    batches::{
        PostgresBatchCatalog,
        schema::{
            BATCHES_SCHEMA_VERSION, BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS,
            BATCHES_SCHEMA_VERSION_WITHOUT_TRACE, batches_table, initialize_batches_schema,
            version_table,
        },
        worker::PostgresWorkerCatalog,
    },
    schema::{SchemaError, TableName},
};
use common::{Postgres, fid, owner};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::task::JoinSet;

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// The DDL of a batches table at schema version 1, before the trace
/// context columns; `{b}` is the batches table.
const TRACE_V1_DDL: &str = "\
CREATE TABLE IF NOT EXISTS {b} (
  id                   TEXT   CONSTRAINT {b}_pkey PRIMARY KEY,
  tenant_id            TEXT   NOT NULL,
  owner_issuer         TEXT   NOT NULL,
  owner_subject        TEXT   NOT NULL,
  endpoint             TEXT   NOT NULL,
  input_file_id        TEXT   NOT NULL,
  completion_window    TEXT   NOT NULL,
  metadata             JSONB,
  output_expires_after BIGINT,
  pass_through_headers BYTEA,
  status               TEXT   NOT NULL
                       CHECK (status IN ('validating','failed','in_progress','finalizing',
                                         'completed','expired','cancelling','cancelled')),
  output_file_id       TEXT,
  error_file_id        TEXT,
  errors               JSONB  NOT NULL DEFAULT '[]',
  total_requests       BIGINT NOT NULL DEFAULT 0 CHECK (total_requests >= 0),
  completed_requests   BIGINT NOT NULL DEFAULT 0 CHECK (completed_requests >= 0),
  failed_requests      BIGINT NOT NULL DEFAULT 0 CHECK (failed_requests >= 0),
  created_at           BIGINT NOT NULL,
  expires_at           BIGINT NOT NULL,
  in_progress_at       BIGINT,
  finalizing_at        BIGINT,
  completed_at         BIGINT,
  failed_at            BIGINT,
  expired_at           BIGINT,
  cancelling_at        BIGINT,
  cancelled_at         BIGINT,
  worker_id            TEXT,
  epoch                BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),
  lease_expires_at     BIGINT,
  CHECK ((worker_id IS NULL) = (lease_expires_at IS NULL)),
  CHECK (expires_at >= created_at),
  CHECK (completed_requests + failed_requests <= total_requests),
  CHECK (status <> 'in_progress' OR in_progress_at IS NOT NULL),
  CHECK (status <> 'finalizing' OR finalizing_at IS NOT NULL),
  CHECK (status <> 'cancelling' OR cancelling_at IS NOT NULL),
  CHECK (status <> 'cancelled' OR (cancelling_at IS NOT NULL AND cancelled_at IS NOT NULL)),
  CHECK (status <> 'completed' OR completed_at IS NOT NULL),
  CHECK (status <> 'failed' OR failed_at IS NOT NULL),
  CHECK (status <> 'expired' OR expired_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS {b}_list_idx ON {b} (tenant_id, created_at, id);
CREATE INDEX IF NOT EXISTS {b}_claim_idx ON {b} ((COALESCE(lease_expires_at, 0)), expires_at) \
  WHERE status IN ('validating', 'in_progress', 'finalizing', 'cancelling');
CREATE TABLE IF NOT EXISTS {b}_schema_version (version BIGINT CONSTRAINT {b}_ver_pkey PRIMARY KEY);
INSERT INTO {b}_schema_version (version) VALUES (1);
";

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
}

fn table(pg: &Postgres, prefix: &str) -> TableName {
    batches_table(&pg.table_name(prefix)).unwrap()
}

async fn exec(pool: &PgPool, batches: &TableName, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql.replace("{b}", batches.as_str())))
        .execute(pool)
        .await
        .unwrap();
}

async fn try_exec(pool: &PgPool, batches: &TableName, sql: &str) -> bool {
    sqlx::raw_sql(AssertSqlSafe(sql.replace("{b}", batches.as_str())))
        .execute(pool)
        .await
        .is_ok()
}

async fn versions(pool: &PgPool, batches: &TableName) -> Vec<i64> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM {}",
        version_table(batches)
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A version 1 table holding one batch in each of a terminal and two active
/// statuses, the active ones unowned.
async fn seed_v1(pool: &PgPool, batches: &TableName) {
    exec(pool, batches, TRACE_V1_DDL).await;
    exec(
        pool,
        batches,
        &format!(
            "INSERT INTO {{b}} (id, tenant_id, owner_issuer, owner_subject, endpoint, input_file_id, \
                               completion_window, pass_through_headers, status, created_at, \
                               expires_at, in_progress_at, completed_at, total_requests, \
                               completed_requests) VALUES \
             ('{one}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              '\\x7365616c6564', 'validating', 100, 4000000000, NULL, NULL, 0, 0), \
             ('{two}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              '\\x7365616c6564', 'in_progress', 101, 4000000001, 102, NULL, 3, 1), \
             ('{three}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', '24h', \
              NULL, 'completed', 50, 50 + 86400, 51, 52, 1, 1)",
            one = bid(1),
            two = bid(2),
            three = bid(3),
            f = 9
        ),
    )
    .await;
}

#[tokio::test]
async fn a_table_without_trace_columns_is_upgraded_in_place() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_v1");
    seed_v1(&pg.pool, &batches).await;
    assert_eq!(
        versions(&pg.pool, &batches).await,
        [BATCHES_SCHEMA_VERSION_WITHOUT_TRACE]
    );

    let catalog = PostgresBatchCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    assert_eq!(versions(&pg.pool, &batches).await, [BATCHES_SCHEMA_VERSION]);
    initialize_batches_schema(&pg.pool, &batches).await.unwrap();
    assert_eq!(versions(&pg.pool, &batches).await, [BATCHES_SCHEMA_VERSION]);

    let alice = owner("t1", "alice");
    for (n, status) in [
        (1, BatchStatus::Validating),
        (2, BatchStatus::InProgress),
        (3, BatchStatus::Completed),
    ] {
        let kept = catalog.get(&alice, &bid(n)).await.unwrap().unwrap();
        assert_eq!(kept.status, status, "batch {n} keeps its row");
    }
    let traces: Vec<(Option<String>, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT traceparent, tracestate FROM {batches} ORDER BY id"
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(
        traces,
        vec![(None, None); 3],
        "old batches have no trace context"
    );
    assert_eq!(takeovers(&pg.pool, &batches).await, [0, 0, 0]);

    let trace = TraceContext::from_stored(PARENT, Some("v=1")).unwrap();
    catalog
        .create(&NewBatch {
            id: bid(4),
            owner: alice.clone(),
            endpoint: "/v1/chat/completions".parse().unwrap(),
            input_file_id: fid(4),
            completion_window: "24h".parse().unwrap(),
            metadata: None,
            output_expires_after: None,
            sealed_headers: SealedBytes::from_stored(b"sealed".to_vec()),
            trace_context: Some(trace.clone()),
        })
        .await
        .unwrap();

    let me = WorkerId::generate(&OpensslRandom).unwrap();
    let mut claimed = worker
        .claim(&me, Duration::from_secs(60), 10)
        .await
        .unwrap();
    claimed.sort_by(|a, b| a.info.id.cmp(&b.info.id));
    let found: Vec<(BatchId, Option<TraceContext>)> = claimed
        .into_iter()
        .map(|owned| (owned.info.id, owned.trace_context))
        .collect();
    assert_eq!(
        found,
        [(bid(1), None), (bid(2), None), (bid(4), Some(trace))],
        "upgraded rows claim without a trace context, new rows return theirs"
    );
}

async fn takeovers(pool: &PgPool, batches: &TableName) -> Vec<i64> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT takeovers FROM {batches} ORDER BY id"
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A version 2 table: version 1 with the trace context columns.
async fn seed_v2(pool: &PgPool, batches: &TableName) {
    seed_v1(pool, batches).await;
    exec(
        pool,
        batches,
        "ALTER TABLE {b} ADD COLUMN traceparent TEXT, ADD COLUMN tracestate TEXT;
         ALTER TABLE {b} ADD CONSTRAINT {b}_trace_chk \
           CHECK (tracestate IS NULL OR traceparent IS NOT NULL);
         UPDATE {b} SET traceparent = 'kept' WHERE status = 'completed';
         UPDATE {b}_schema_version SET version = 2;",
    )
    .await;
}

#[tokio::test]
async fn a_table_without_takeovers_is_upgraded_in_place() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_v2");
    seed_v2(&pg.pool, &batches).await;
    assert_eq!(
        versions(&pg.pool, &batches).await,
        [BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS]
    );
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    assert_eq!(versions(&pg.pool, &batches).await, [BATCHES_SCHEMA_VERSION]);
    assert_eq!(takeovers(&pg.pool, &batches).await, [0, 0, 0]);
    let kept: Vec<Option<String>> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT traceparent FROM {batches} ORDER BY id"
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(kept, [None, None, Some("kept".to_owned())]);
    assert!(
        !try_exec(&pg.pool, &batches, "UPDATE {b} SET takeovers = -1").await,
        "the counter is never negative"
    );

    exec(
        &pg.pool,
        &batches,
        "UPDATE {b} SET worker_id = 'gone', lease_expires_at = 1 WHERE status <> 'completed'",
    )
    .await;
    let me = WorkerId::generate(&OpensslRandom).unwrap();
    let claimed = worker
        .claim(&me, Duration::from_secs(60), 10)
        .await
        .unwrap();
    assert_eq!(
        claimed
            .iter()
            .map(|owned| owned.takeovers)
            .collect::<Vec<_>>(),
        [1, 1],
        "upgraded rows count takeovers from zero"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_initialization_upgrades_once() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_race");
    seed_v1(&pg.pool, &batches).await;
    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let (pool, batches) = (pg.pool.clone(), batches.clone());
        tasks.spawn(async move { initialize_batches_schema(&pool, &batches).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(versions(&pg.pool, &batches).await, [BATCHES_SCHEMA_VERSION]);
    let constraints: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_constraint WHERE conname = $1")
            .bind(batches.derived("_trace_chk"))
            .fetch_one(&pg.pool)
            .await
            .unwrap();
    assert_eq!(constraints, 1);
}

#[tokio::test]
async fn unknown_versions_are_not_upgraded() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_v99");
    seed_v1(&pg.pool, &batches).await;
    exec(
        &pg.pool,
        &batches,
        "UPDATE {b}_schema_version SET version = 99",
    )
    .await;
    let error = initialize_batches_schema(&pg.pool, &batches)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            SchemaError::VersionMismatch { stored: 99, expected, .. }
                if *expected == BATCHES_SCHEMA_VERSION
        ),
        "{error:?}"
    );
    let columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = $1 AND column_name = 'traceparent'",
    )
    .bind(batches.as_str())
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(columns, 0, "a refused upgrade changes nothing");
}

#[tokio::test]
async fn a_current_table_missing_its_trace_columns_is_incompatible() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_v2_broken");
    seed_v1(&pg.pool, &batches).await;
    exec(
        &pg.pool,
        &batches,
        &format!("UPDATE {{b}}_schema_version SET version = {BATCHES_SCHEMA_VERSION}"),
    )
    .await;
    let error = initialize_batches_schema(&pg.pool, &batches)
        .await
        .unwrap_err();
    let SchemaError::Incompatible(message) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    assert!(
        message.contains("missing columns: traceparent, tracestate"),
        "{message}"
    );
}

#[tokio::test]
async fn trace_columns_are_constrained_and_malformed_ones_are_ignored_on_claim() {
    let pg = Postgres::start().await;
    let batches = table(&pg, "batches_trace");
    let catalog = PostgresBatchCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    let alice = owner("t1", "alice");
    for n in [1, 2] {
        catalog
            .create(&NewBatch {
                id: bid(n),
                owner: alice.clone(),
                endpoint: "/v1/chat/completions".parse().unwrap(),
                input_file_id: fid(n),
                completion_window: "24h".parse().unwrap(),
                metadata: None,
                output_expires_after: None,
                sealed_headers: SealedBytes::from_stored(b"sealed".to_vec()),
                trace_context: Some(TraceContext::from_stored(PARENT, None).unwrap()),
            })
            .await
            .unwrap();
    }
    assert!(
        !try_exec(
            &pg.pool,
            &batches,
            &format!(
                "UPDATE {{b}} SET traceparent = NULL, tracestate = 'a=1' WHERE id = '{}'",
                bid(1)
            ),
        )
        .await,
        "a tracestate needs a traceparent"
    );
    exec(
        &pg.pool,
        &batches,
        &format!(
            "UPDATE {{b}} SET traceparent = 'garbage' WHERE id = '{}'",
            bid(1)
        ),
    )
    .await;
    let me = WorkerId::generate(&OpensslRandom).unwrap();
    let mut claimed = worker
        .claim(&me, Duration::from_secs(60), 10)
        .await
        .unwrap();
    claimed.sort_by(|a, b| a.info.id.cmp(&b.info.id));
    let found: Vec<(BatchId, BatchStatus, bool)> = claimed
        .iter()
        .map(|owned| {
            (
                owned.info.id.clone(),
                owned.info.status,
                owned.trace_context.is_some(),
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (bid(1), BatchStatus::Validating, false),
            (bid(2), BatchStatus::Validating, true)
        ],
        "a malformed trace context is dropped, never failing the batch"
    );
}
