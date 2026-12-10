//! The worker schema upgrade from version 1, the ledger without dispatch
//! columns, against a real Postgres: lines survive and dispatch without a
//! span or prompt hash, new lines store theirs, concurrent initialization
//! upgrades once, unknown versions are refused, and the new columns are
//! constrained.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use batch_gateway_core::batches::{
    ledger::{BatchLedger as _, BatchRequestId, LineSpan, NewLine, PrefixHash},
    model::BatchId,
};
use batch_gateway_postgres::{
    batches::{
        schema::{batches_table, initialize_batches_schema},
        worker::{
            PostgresWorkerCatalog,
            schema::{
                WORKER_SCHEMA_VERSION, WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER,
                initialize_worker_schema, worker_version_table,
            },
        },
    },
    schema::{SchemaError, TableName},
};
use common::Postgres;
use sqlx::{AssertSqlSafe, PgPool};
use tokio::task::JoinSet;

/// The DDL of the worker tables at schema version 1, before the dispatch
/// columns; `{b}` is the batches table.
const DISPATCH_V1_DDL: &str = "\
CREATE TABLE {b}_req (
  batch_id            TEXT    NOT NULL CONSTRAINT {b}_req_fkey REFERENCES {b} (id) ON DELETE CASCADE,
  ordinal             BIGINT  NOT NULL CHECK (ordinal >= 0),
  custom_id           TEXT    NOT NULL,
  request_id          TEXT    NOT NULL,
  model               TEXT,
  state               TEXT    NOT NULL CHECK (state IN ('pending','assigned','enqueued','done')),
  token               TEXT,
  attempts            INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  status_code         INTEGER CHECK (status_code BETWEEN 100 AND 599),
  response_request_id TEXT,
  body                BYTEA,
  body_key            TEXT,
  error_code          TEXT,
  error_message       TEXT,
  CONSTRAINT {b}_req_pkey PRIMARY KEY (batch_id, ordinal),
  CHECK (state <> 'pending' OR token IS NULL),
  CHECK (state NOT IN ('assigned','enqueued') OR token IS NOT NULL),
  CHECK ((state = 'done') = (status_code IS NOT NULL OR error_code IS NOT NULL)),
  CHECK (status_code IS NULL OR error_code IS NULL),
  CHECK ((status_code IS NULL) = (response_request_id IS NULL)),
  CHECK (status_code IS NULL OR ((body IS NULL) <> (body_key IS NULL))),
  CHECK (status_code IS NOT NULL OR (body IS NULL AND body_key IS NULL)),
  CHECK ((error_code IS NULL) = (error_message IS NULL))
);
CREATE TABLE {b}_fin (
  batch_id   TEXT   NOT NULL CONSTRAINT {b}_fin_fkey REFERENCES {b} (id) ON DELETE CASCADE,
  epoch      BIGINT NOT NULL CHECK (epoch > 0),
  started_at BIGINT NOT NULL,
  CONSTRAINT {b}_fin_pkey PRIMARY KEY (batch_id, epoch)
);
CREATE INDEX {b}_req_disp_idx ON {b}_req (batch_id, state, ordinal) WHERE state <> 'done';
CREATE INDEX {b}_req_tok_idx ON {b}_req (request_id, token);
CREATE TABLE {b}_wrk_version (version BIGINT CONSTRAINT {b}_wrk_ver_pkey PRIMARY KEY);
INSERT INTO {b}_wrk_version (version) VALUES (1);
";

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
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
        worker_version_table(batches)
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A current batches table holding one `in_progress` batch, with version 1
/// worker tables holding three of its lines: two pending (the first naming
/// model `m`) and one done.
async fn seed_v1(pg: &Postgres, prefix: &str) -> TableName {
    let batches = batches_table(&pg.table_name(prefix)).unwrap();
    initialize_batches_schema(&pg.pool, &batches).await.unwrap();
    exec(
        &pg.pool,
        &batches,
        &format!(
            "INSERT INTO {{b}} (id, tenant_id, owner_issuer, owner_subject, endpoint, \
                               input_file_id, completion_window, status, created_at, \
                               expires_at, in_progress_at, total_requests, completed_requests) \
             VALUES ('{one}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', \
                     '24h', 'in_progress', 100, 4000000000, 101, 3, 1)",
            one = bid(1),
            f = 9
        ),
    )
    .await;
    exec(&pg.pool, &batches, DISPATCH_V1_DDL).await;
    exec(
        &pg.pool,
        &batches,
        &format!(
            "INSERT INTO {{b}}_req (batch_id, ordinal, custom_id, request_id, model, state, \
                                   status_code, response_request_id, body) VALUES \
             ('{one}', 0, 'a', '{a}', 'm', 'pending', NULL, NULL, NULL), \
             ('{one}', 1, 'b', '{b}', NULL, 'pending', NULL, NULL, NULL), \
             ('{one}', 2, 'c', '{c}', NULL, 'done', 200, 'r', '\\x7b7d')",
            one = bid(1),
            a = BatchRequestId::derive(&bid(1), "a"),
            b = BatchRequestId::derive(&bid(1), "b"),
            c = BatchRequestId::derive(&bid(1), "c"),
        ),
    )
    .await;
    batches
}

#[tokio::test]
async fn a_ledger_without_dispatch_columns_is_upgraded_in_place() {
    let pg = Postgres::start().await;
    let batches = seed_v1(&pg, "worker_v1").await;
    assert_eq!(
        versions(&pg.pool, &batches).await,
        [WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER]
    );
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), batches.clone())
        .await
        .unwrap();
    assert_eq!(versions(&pg.pool, &batches).await, [WORKER_SCHEMA_VERSION]);
    initialize_worker_schema(&pg.pool, &batches).await.unwrap();
    assert_eq!(versions(&pg.pool, &batches).await, [WORKER_SCHEMA_VERSION]);

    let lines = worker.dispatchable(&bid(1), None, 10).await.unwrap();
    let found: Vec<(u64, Option<&str>, PrefixHash, Option<LineSpan>)> = lines
        .iter()
        .map(|line| {
            (
                line.ordinal,
                line.model.as_deref(),
                line.prefix_hash,
                line.span,
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (1, None, PrefixHash::NONE, None),
            (0, Some("m"), PrefixHash::NONE, None),
        ],
        "old lines dispatch without a span or prompt hash"
    );

    exec(
        &pg.pool,
        &batches,
        &format!(
            "INSERT INTO {{b}} (id, tenant_id, owner_issuer, owner_subject, endpoint, \
                               input_file_id, completion_window, status, created_at, expires_at) \
             VALUES ('{two}', 't1', 'i', 'alice', '/v1/chat/completions', 'file-{f:032x}', \
                     '24h', 'validating', 100, 4000000000)",
            two = bid(2),
            f = 9
        ),
    )
    .await;
    let span = LineSpan {
        offset: 7,
        length: 3,
    };
    worker
        .insert_lines(
            &bid(2),
            &[NewLine {
                ordinal: 0,
                custom_id: "x".to_owned(),
                request_id: BatchRequestId::derive(&bid(2), "x"),
                model: None,
                prefix_hash: PrefixHash::of("sys"),
                span,
            }],
        )
        .await
        .unwrap();
    let stored: (i64, Option<i64>, Option<i64>) = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT prefix_hash, line_offset, line_length FROM {batches}_req WHERE batch_id = $1"
    )))
    .bind(bid(2).as_str())
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        (i64::from(PrefixHash::of("sys").value()), Some(7), Some(3)),
        "new lines store their span and prompt hash"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_initialization_upgrades_once() {
    let pg = Postgres::start().await;
    let batches = seed_v1(&pg, "worker_race").await;
    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let (pool, batches) = (pg.pool.clone(), batches.clone());
        tasks.spawn(async move { initialize_worker_schema(&pool, &batches).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(versions(&pg.pool, &batches).await, [WORKER_SCHEMA_VERSION]);
    let constraints: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_constraint WHERE conname = $1")
            .bind(batches.derived("_req_span_chk"))
            .fetch_one(&pg.pool)
            .await
            .unwrap();
    assert_eq!(constraints, 1);
    let indexes: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_indexes WHERE indexname = $1")
        .bind(batches.derived("_req_ord_idx"))
        .fetch_one(&pg.pool)
        .await
        .unwrap();
    assert_eq!(indexes, 1);
}

#[tokio::test]
async fn unknown_versions_are_not_upgraded() {
    let pg = Postgres::start().await;
    let batches = seed_v1(&pg, "worker_v99").await;
    exec(
        &pg.pool,
        &batches,
        "UPDATE {b}_wrk_version SET version = 99",
    )
    .await;
    let error = initialize_worker_schema(&pg.pool, &batches)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            SchemaError::VersionMismatch { stored: 99, expected, .. }
                if *expected == WORKER_SCHEMA_VERSION
        ),
        "{error:?}"
    );
    let columns: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = $1 AND column_name = 'prefix_hash'",
    )
    .bind(format!("{batches}_req"))
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(columns, 0, "a refused upgrade changes nothing");
}

#[tokio::test]
async fn a_current_ledger_missing_its_dispatch_columns_is_incompatible() {
    let pg = Postgres::start().await;
    let batches = seed_v1(&pg, "worker_v2_broken").await;
    exec(&pg.pool, &batches, "UPDATE {b}_wrk_version SET version = 2").await;
    let error = initialize_worker_schema(&pg.pool, &batches)
        .await
        .unwrap_err();
    let SchemaError::Incompatible(message) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    assert!(
        message.contains("missing columns: prefix_hash, line_offset, line_length"),
        "{message}"
    );
}

#[tokio::test]
async fn dispatch_columns_are_constrained() {
    let pg = Postgres::start().await;
    let batches = seed_v1(&pg, "worker_checks").await;
    initialize_worker_schema(&pg.pool, &batches).await.unwrap();
    for (ordinal, (values, accepted)) in (10_u32..).zip([
        ("0, 0, 0", true),
        ("4294967295, NULL, NULL", true),
        ("4294967296, 0, 1", false),
        ("-1, 0, 1", false),
        ("1, 0, NULL", false),
        ("1, NULL, 3", false),
        ("1, -1, 3", false),
        ("1, 0, -3", false),
    ]) {
        let sql = format!(
            "INSERT INTO {{b}}_req (batch_id, ordinal, custom_id, request_id, state, \
                                   prefix_hash, line_offset, line_length) \
             VALUES ('{one}', {ordinal}, 'z', 'z', 'pending', {values})",
            one = bid(1)
        );
        assert_eq!(
            try_exec(&pg.pool, &batches, &sql).await,
            accepted,
            "{values}"
        );
    }
}
