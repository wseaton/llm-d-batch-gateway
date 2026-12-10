//! Containers, schema setup and deterministic sources shared by the integration tests.

#![allow(dead_code, reason = "each test binary uses a different subset")]

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use llm_d_async_producer::clock::TokenSource;
use llm_d_async_producer::producer::SubmitOutcome;
use llm_d_async_producer::wire::{Request, RequestId, RequestToken, UnixSeconds};
use serde_json::value::RawValue;
use sqlx::PgPool;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// Hands out distinct claim-owner tokens in sequence, so leases are predictable without
/// randomness.
#[derive(Clone, Debug)]
pub struct SequentialTokens {
    prefix: u64,
    next: Arc<AtomicU64>,
}

impl SequentialTokens {
    pub fn shared(prefix: u64) -> Self {
        Self {
            prefix,
            next: Arc::new(AtomicU64::new(1)),
        }
    }
}

impl TokenSource for SequentialTokens {
    fn token(&self) -> std::io::Result<RequestToken> {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&self.prefix.to_be_bytes());
        bytes[8..].copy_from_slice(&n.to_be_bytes());
        Ok(RequestToken::from_bytes(bytes))
    }
}

/// A deterministic request token derived from `seed`; distinct seeds give distinct tokens.
pub fn token_of(seed: &str) -> RequestToken {
    let half = |salt: u8| {
        let mut hasher = DefaultHasher::new();
        (salt, seed).hash(&mut hasher);
        hasher.finish().to_be_bytes()
    };
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&half(0));
    bytes[8..].copy_from_slice(&half(1));
    RequestToken::from_bytes(bytes)
}

pub fn raw(json: &str) -> Box<RawValue> {
    RawValue::from_string(json.to_owned()).unwrap()
}

pub fn unix_in(offset: Duration) -> UnixSeconds {
    UnixSeconds::from_system_time(SystemTime::now() + offset)
}

/// A request due in an hour whose token is derived from its id.
pub fn request(id: &str, payload: Option<&str>) -> Request {
    request_due(id, unix_in(Duration::from_secs(3_600)), payload)
}

pub fn request_due(id: &str, deadline: UnixSeconds, payload: Option<&str>) -> Request {
    Request::new(
        RequestId::new(id).unwrap(),
        token_of(id),
        UnixSeconds::from_system_time(SystemTime::now()),
        deadline,
        payload.map(raw),
    )
}

/// `request` with its token replaced, a new generation of the same id.
pub fn regenerated(mut request: Request, seed: &str) -> Request {
    request.token = token_of(seed);
    request
}

/// Panics unless every outcome is `Enqueued`.
pub fn assert_enqueued(outcomes: &[SubmitOutcome]) {
    for (index, outcome) in outcomes.iter().enumerate() {
        assert!(
            matches!(outcome, SubmitOutcome::Enqueued),
            "request {index}: {outcome:?}"
        );
    }
}

pub fn id(id: &str) -> RequestId {
    RequestId::new(id).unwrap()
}

pub async fn start_redis(args: &[&str]) -> (ContainerAsync<GenericImage>, u16) {
    let mut cmd = vec!["redis-server".to_owned()];
    cmd.extend(args.iter().map(|arg| (*arg).to_owned()));
    let container = GenericImage::new("docker.io/library/redis", "7-alpine")
        .with_exposed_port(ContainerPort::Tcp(6379))
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .with_cmd(cmd)
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    (container, port)
}

pub async fn redis_client(port: u16) -> redis::aio::MultiplexedConnection {
    redis::Client::open(format!("redis://127.0.0.1:{port}/0"))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

pub const POSTGRES_PASSWORD: &str = "postgres";

pub async fn start_postgres() -> (ContainerAsync<GenericImage>, u16, PgPool) {
    let container = GenericImage::new("docker.io/library/postgres", "16")
        .with_exposed_port(ContainerPort::Tcp(5432))
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", POSTGRES_PASSWORD)
        .with_cmd(["postgres", "-c", "fsync=off"])
        .start()
        .await
        .unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = postgres_url(port);
    for _ in 0..100 {
        if let Ok(pool) = PgPool::connect(&url).await
            && sqlx::query("SELECT 1").execute(&pool).await.is_ok()
        {
            return (container, port, pool);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("postgres on port {port} never accepted connections");
}

pub fn postgres_url(port: u16) -> String {
    format!("postgres://postgres:{POSTGRES_PASSWORD}@127.0.0.1:{port}/postgres")
}

/// The worker's migrations in version order, as it embeds them.
pub const MIGRATIONS: [(i32, &str, &str); 2] = [
    (
        1,
        "initial_schema",
        include_str!("../fixtures/0001_initial_schema.sql"),
    ),
    (
        2,
        "result_claims",
        include_str!("../fixtures/0002_result_claims.sql"),
    ),
];

/// Applies the first `count` migrations and records them the way the worker does.
pub async fn migrate(pool: &PgPool, count: usize) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS async_schema_migrations (
            version    INTEGER PRIMARY KEY,
            name       TEXT NOT NULL,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    for (version, name, sql) in MIGRATIONS.into_iter().take(count) {
        sqlx::raw_sql(sql).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO async_schema_migrations (version, name) VALUES ($1, $2)")
            .bind(version)
            .bind(name)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}
