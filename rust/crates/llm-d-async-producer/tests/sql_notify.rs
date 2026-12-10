//! Result notifications of the Postgres producer against a real Postgres carrying the worker's
//! own migrations, notified the way a worker with `notify_results` notifies.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use llm_d_async_producer::clock::SystemClock;
use llm_d_async_producer::producer::{Producer, Received};
use llm_d_async_producer::sql::notify::{LISTENER_APPLICATION_NAME, result_channel};
use llm_d_async_producer::sql::{SqlConfig, SqlProducer};
use llm_d_async_producer::wire::QueueName;
use sqlx::PgPool;

use common::{SequentialTokens, migrate, postgres_url, start_postgres};

/// The result route of every test.
const ROUTE: &str = "result-sql";

/// A poll interval no test waits out.
const LONG_POLL: Duration = Duration::from_secs(30);

/// The most a woken receive may take.
const PROMPT: Duration = Duration::from_secs(5);

type TestProducer = SqlProducer<SystemClock, SequentialTokens>;

async fn producer(port: u16, notifications: bool, poll_interval: Duration) -> TestProducer {
    let mut config = SqlConfig::new(postgres_url(port), QueueName::new(ROUTE).unwrap());
    config.poll_interval = poll_interval;
    config.result_notifications = notifications;
    SqlProducer::open(config, SystemClock, SequentialTokens::shared(1))
        .await
        .unwrap()
}

async fn migrated() -> (
    testcontainers::ContainerAsync<testcontainers::GenericImage>,
    u16,
    PgPool,
) {
    let (container, port, pool) = start_postgres().await;
    migrate(&pool, 2).await;
    (container, port, pool)
}

async fn wait_connected(producer: &TestProducer, connected: bool) {
    let mut state = producer.result_listener_connected().unwrap();
    tokio::time::timeout(PROMPT, state.wait_for(|state| *state == connected))
        .await
        .unwrap()
        .unwrap();
}

/// Insert a result for `id` and, when `notify`, notify its route in the same transaction, as
/// the worker's `Store.Ack` does: `SELECT pg_notify(c, '') FROM unnest($1::text[]) AS c`. The
/// channel is computed by the server from the documented SQL expression.
async fn write_result(pool: &PgPool, id: &str, notify: bool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO async_results (route, id, request_token, payload, created_at) \
         VALUES ($1, $2, $3, $4, 0)",
    )
    .bind(ROUTE)
    .bind(id)
    .bind(format!("t-{id}"))
    .bind(format!(
        r#"{{"id":"{id}","status_code":200,"payload":"{{}}"}}"#
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    if notify {
        sqlx::query(
            "SELECT pg_notify(c, '') FROM unnest(ARRAY[ \
               'async_results_' || left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 32) \
             ]) AS c",
        )
        .bind(ROUTE)
        .execute(&mut *tx)
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
}

/// Receive with a 20 second budget while `write` runs after a short pause; returns what was
/// received and how long the receive took.
async fn receive_during(
    producer: &TestProducer,
    write: impl Future<Output = ()>,
) -> (Received, Duration) {
    let started = Instant::now();
    let receive = async {
        let received = producer
            .receive(NonZeroUsize::new(10).unwrap(), Duration::from_secs(20))
            .await;
        (received, started.elapsed())
    };
    let write = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        write.await;
    };
    let (received, ()) = tokio::join!(receive, write);
    received
}

async fn listener_backends(pool: &PgPool) -> Vec<i32> {
    sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE application_name = $1")
        .bind(LISTENER_APPLICATION_NAME)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn wait_listener_backends(pool: &PgPool, count: usize) -> Vec<i32> {
    let started = Instant::now();
    loop {
        let backends = listener_backends(pool).await;
        if backends.len() == count {
            return backends;
        }
        assert!(
            started.elapsed() < PROMPT,
            "expected {count} listener backends, found {backends:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn ids(received: &Received) -> Vec<String> {
    assert!(received.error.is_none(), "{:?}", received.error);
    received
        .deliveries
        .iter()
        .map(|delivery| delivery.result.as_ref().unwrap().id.as_str().to_owned())
        .collect()
}

#[test]
fn the_channel_matches_the_documented_vector() {
    assert_eq!(
        result_channel(ROUTE),
        "async_results_6b958c756adc62e636a41524017f9535"
    );
}

#[tokio::test]
async fn the_channel_matches_the_server_side_expression() {
    let (_pg, _port, pool) = migrated().await;
    for route in [ROUTE, "results", "Résultats/ü", &"r".repeat(500)] {
        let server: String = sqlx::query_scalar(
            "SELECT 'async_results_' || left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 32)",
        )
        .bind(route)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(result_channel(route), server, "{route}");
    }
}

#[tokio::test]
async fn a_notification_wakes_receive_long_before_the_poll_interval() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, LONG_POLL).await;
    wait_connected(&producer, true).await;

    let (received, elapsed) = receive_during(&producer, write_result(&pool, "r1", true)).await;
    assert_eq!(ids(&received), ["r1"]);
    assert!(elapsed < PROMPT, "woken after {elapsed:?}");

    let (received, elapsed) = receive_during(&producer, write_result(&pool, "r2", true)).await;
    assert_eq!(ids(&received), ["r2"]);
    assert!(elapsed < PROMPT, "woken after {elapsed:?}");
    producer.close().await.unwrap();
}

#[tokio::test]
async fn a_notification_during_the_claim_is_not_lost() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, LONG_POLL).await;
    wait_connected(&producer, true).await;
    for round in 0..20 {
        let id = format!("race{round}");
        let pause = Duration::from_millis(round % 5);
        let started = Instant::now();
        let receive = producer.receive(NonZeroUsize::new(10).unwrap(), Duration::from_secs(20));
        let write = async {
            tokio::time::sleep(pause).await;
            write_result(&pool, &id, true).await;
        };
        let (received, ()) = tokio::join!(receive, write);
        assert_eq!(ids(&received), std::slice::from_ref(&id), "round {round}");
        assert!(
            started.elapsed() < PROMPT,
            "round {round} woken after {:?}",
            started.elapsed()
        );
    }
    producer.close().await.unwrap();
}

#[tokio::test]
async fn notifications_with_any_payload_or_no_result_only_wake() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, Duration::from_millis(200)).await;
    wait_connected(&producer, true).await;
    let channel = result_channel(ROUTE);
    for payload in ["", "unexpected content", "{\"id\":\"forged\"}"] {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(&channel)
            .bind(payload)
            .execute(&pool)
            .await
            .unwrap();
    }
    let received = producer
        .receive(NonZeroUsize::new(10).unwrap(), Duration::from_millis(500))
        .await;
    assert!(ids(&received).is_empty());
    assert_eq!(
        producer.result_listener_connected().map(|c| *c.borrow()),
        Some(true)
    );

    let (received, _) = receive_during(&producer, write_result(&pool, "after", true)).await;
    assert_eq!(ids(&received), ["after"]);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn a_lost_listener_falls_back_to_polling_and_reconnects() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, Duration::from_secs(1)).await;
    wait_connected(&producer, true).await;
    let [backend] = wait_listener_backends(&pool, 1).await[..] else {
        panic!("one listener backend");
    };

    let mut connected = producer.result_listener_connected().unwrap();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(backend)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(terminated);
    tokio::time::timeout(PROMPT, connected.wait_for(|state| !*state))
        .await
        .unwrap()
        .unwrap();

    write_result(&pool, "polled", false).await;
    let received = producer
        .receive(NonZeroUsize::new(10).unwrap(), Duration::from_secs(5))
        .await;
    assert_eq!(ids(&received), ["polled"]);

    tokio::time::timeout(Duration::from_secs(15), connected.wait_for(|state| *state))
        .await
        .unwrap()
        .unwrap();
    let [reconnected] = wait_listener_backends(&pool, 1).await[..] else {
        panic!("one listener backend after reconnecting");
    };
    assert_ne!(reconnected, backend);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn after_reconnecting_a_notification_wakes_promptly_again() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, LONG_POLL).await;
    wait_connected(&producer, true).await;
    let [backend] = wait_listener_backends(&pool, 1).await[..] else {
        panic!("one listener backend");
    };
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(backend)
        .execute(&pool)
        .await
        .unwrap();
    let mut connected = producer.result_listener_connected().unwrap();
    tokio::time::timeout(PROMPT, connected.wait_for(|state| !*state))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), connected.wait_for(|state| *state))
        .await
        .unwrap()
        .unwrap();

    let (received, elapsed) =
        receive_during(&producer, write_result(&pool, "reconnected", true)).await;
    assert_eq!(ids(&received), ["reconnected"]);
    assert!(elapsed < PROMPT, "woken after {elapsed:?}");
    producer.close().await.unwrap();
}

#[tokio::test]
async fn close_ends_the_listener_session() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, LONG_POLL).await;
    wait_connected(&producer, true).await;
    wait_listener_backends(&pool, 1).await;

    producer.close().await.unwrap();
    wait_listener_backends(&pool, 0).await;
    assert_eq!(
        producer.result_listener_connected().map(|c| *c.borrow()),
        Some(false)
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn without_notifications_there_is_no_listener_and_receive_polls() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, false, Duration::from_millis(50)).await;
    assert!(producer.result_listener_connected().is_none());
    assert!(listener_backends(&pool).await.is_empty());

    let (received, _) = receive_during(&producer, write_result(&pool, "plain", true)).await;
    assert_eq!(ids(&received), ["plain"]);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn a_result_without_a_notification_is_still_polled() {
    let (_pg, port, pool) = migrated().await;
    let producer = producer(port, true, Duration::from_millis(500)).await;
    wait_connected(&producer, true).await;

    let (received, elapsed) = receive_during(&producer, write_result(&pool, "quiet", false)).await;
    assert_eq!(ids(&received), ["quiet"]);
    assert!(elapsed < PROMPT, "polled after {elapsed:?}");
    producer.close().await.unwrap();
}
