//! Postgres notifications wake a worker whose poll intervals are a minute
//! long: a created batch is claimed and a cancelled one is cancelled within
//! seconds, a worker without them still claims by polling, no wake-up is lost under concurrent creates, the listener
//! recovers from a terminated session, and shutdown closes it. One test owns
//! its Postgres, so the listener's session is the only one in it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::{Duration, Instant};

use batch_gateway_core::batches::{
    headers::PassThroughHeaders,
    model::{BatchId, BatchStatus},
    service::BatchService as _,
};
use batch_gateway_postgres::batches::notify::LISTENER_APPLICATION_NAME;
use common::{Gateway, RunningWorker, Scenario, Transport, chat, line};

/// Well under the minute-long poll intervals, well over a notification.
const PROMPT: Duration = Duration::from_secs(5);

const LISTENER: &str = "batch_gateway_worker_listener_connected";

fn input(prefix: &str, count: usize) -> String {
    (0..count)
        .map(|i| line(&format!("{prefix}-{i}"), &chat(&format!("{prefix} {i}"), 4)) + "\n")
        .collect()
}

/// A scenario on a parked queue whose claim, renewal and progress intervals
/// are a minute, so only a notification acts within [`PROMPT`].
async fn slow_scenario<'g>(
    gateway: &'g Gateway,
    transport: &Transport,
    name: &str,
) -> Scenario<'g> {
    let mut scenario = gateway.scenario(name, transport).await;
    scenario.park();
    for (key, value) in [
        ("claim_interval_ms", 60_000),
        ("lease_ttl_ms", 180_000),
        ("lease_renew_interval_ms", 60_000),
        ("poll_interval_ms", 60_000),
        ("max_concurrent_batches", 64),
    ] {
        scenario.config[key] = value.into();
    }
    scenario
}

/// Wait until batch `id` has been claimed; return how long that took.
async fn claimed_within(scenario: &Scenario<'_>, id: &BatchId, limit: Duration) -> Duration {
    let started = Instant::now();
    loop {
        if scenario.ownership(id).await.0 >= 1 {
            return started.elapsed();
        }
        assert!(
            started.elapsed() < limit,
            "{id} was not claimed within {limit:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn listener_backends(gateway: &Gateway) -> Vec<i32> {
    sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE application_name = $1")
        .bind(LISTENER_APPLICATION_NAME)
        .fetch_all(&gateway.pool)
        .await
        .unwrap()
}

async fn until(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !check().await {
        assert!(started.elapsed() < PROMPT, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn connected(worker: &RunningWorker) {
    until("the batch listener connects", async || {
        worker.value(LISTENER, &[("listener", "batches")]) == 1.0
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn notifications_wake_claims_and_cancellations() {
    let ((_postgres, pg_port), (_redis, redis_port)) =
        tokio::join!(common::start_postgres(), common::start_redis());
    let gateway = Gateway::new(pg_port).await;
    let transport = Transport::Redis { port: redis_port };

    let mut polling = slow_scenario(&gateway, &transport, "polling").await;
    polling.config["batch_notifications"] = false.into();
    polling.config["claim_interval_ms"] = 3_000.into();
    let worker = polling.worker().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(worker.value(LISTENER, &[("listener", "batches")]), 0.0);
    assert!(listener_backends(&gateway).await.is_empty());
    let polled = polling
        .create(&input("polling", 1), "24h", PassThroughHeaders::default())
        .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        polling.ownership(&polled.id).await.0,
        0,
        "without notifications the claim waits for the poll interval"
    );
    claimed_within(&polling, &polled.id, PROMPT).await;
    worker.stop().await;

    let scenario = slow_scenario(&gateway, &transport, "notified").await;
    let worker = scenario.worker().await;
    connected(&worker).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let first = scenario
        .create(&input("created", 2), "24h", PassThroughHeaders::default())
        .await;
    let took = claimed_within(&scenario, &first.id, PROMPT).await;
    eprintln!("claimed {took:?} after create");

    for round in 0..5 {
        let inputs: Vec<String> = (0..4)
            .map(|n| input(&format!("burst-{round}-{n}"), 1))
            .collect();
        let created = futures::future::join_all(
            inputs
                .iter()
                .map(|lines| scenario.create(lines, "24h", PassThroughHeaders::default())),
        )
        .await;
        for batch in &created {
            claimed_within(&scenario, &batch.id, PROMPT).await;
        }
    }

    until("the first batch's lines are enqueued", async || {
        scenario.lines_in(&first.id, "enqueued").await == 2
    })
    .await;
    let cancelled_at = Instant::now();
    scenario
        .service
        .cancel(&gateway.owner, &first.id)
        .await
        .unwrap();
    let batch = scenario.terminal(&first.id, PROMPT).await;
    assert_eq!(batch.status, BatchStatus::Cancelled, "{batch:?}");
    eprintln!("cancelled {:?} after the request", cancelled_at.elapsed());

    let before = listener_backends(&gateway).await;
    assert_eq!(before.len(), 1, "one listener per worker process");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(before[0])
        .fetch_one(&gateway.pool)
        .await
        .unwrap();
    assert!(terminated);
    until("the listener reconnects on a new session", async || {
        let after = listener_backends(&gateway).await;
        after.len() == 1 && after != before
    })
    .await;
    connected(&worker).await;
    let later = scenario
        .create(
            &input("after-reconnect", 1),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    claimed_within(&scenario, &later.id, PROMPT).await;

    worker.stop().await;
    assert!(
        listener_backends(&gateway).await.is_empty(),
        "shutdown closes the listener"
    );
}
