//! The Postgres producer against a real Postgres carrying the worker's own migrations.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use llm_d_async_producer::clock::{OpensslTokens, SystemClock, TokenSource};
use llm_d_async_producer::producer::{
    Delivery, Producer, ProducerError, SubmitOutcome, UnparsableReason,
};
use llm_d_async_producer::sql::{OpenError, SqlConfig, SqlProducer, partition_of};
use llm_d_async_producer::wire::{InvalidRequest, QueueName, Request, UnixSeconds};
use sqlx::PgPool;

use common::{
    SequentialTokens, assert_enqueued, id, migrate, postgres_url, regenerated, request,
    request_due, start_postgres, unix_in,
};

/// A producer drawing claim owners from [`SequentialTokens`].
type TestProducer = SqlProducer<SystemClock, SequentialTokens>;

async fn open(
    port: u16,
    owners: &SequentialTokens,
    configure: impl FnOnce(&mut SqlConfig),
) -> Result<TestProducer, OpenError> {
    let mut config = SqlConfig::new(postgres_url(port), QueueName::new("results").unwrap());
    config.request_queue = QueueName::new("requests").unwrap();
    config.poll_interval = Duration::from_millis(10);
    configure(&mut config);
    SqlProducer::open(config, SystemClock, owners.clone()).await
}

async fn producer(port: u16, owners: &SequentialTokens) -> TestProducer {
    open(port, owners, |_| {}).await.unwrap()
}

async fn submit(producer: &impl Producer, requests: &[Request]) {
    assert_enqueued(&producer.submit_many(requests).await.unwrap());
}

async fn row_tokens(pool: &PgPool) -> BTreeMap<String, Vec<String>> {
    let mut by_id: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows(pool).await {
        by_id.entry(row.id).or_default().push(row.request_token);
    }
    by_id
}

async fn db_now_millis(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint")
        .fetch_one(pool)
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

#[derive(Debug, sqlx::FromRow)]
struct Row {
    id: String,
    request_token: String,
    queue: String,
    partition_id: i32,
    deadline: i64,
    not_before: i64,
    dispatch_epoch: i64,
    cancelled: i16,
    envelope: String,
    payload: Vec<u8>,
    created_at: i64,
}

async fn rows(pool: &PgPool) -> Vec<Row> {
    sqlx::query_as(
        "SELECT id, request_token, queue, partition_id, deadline, not_before, dispatch_epoch, \
            cancelled, envelope, payload, created_at \
         FROM async_requests ORDER BY deadline, created_at",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn write_result(pool: &PgPool, route: &str, id: &str, token: &str, payload: &str) {
    sqlx::query(
        "INSERT INTO async_results (route, id, request_token, payload, created_at) \
         VALUES ($1, $2, $3, $4, 0)",
    )
    .bind(route)
    .bind(id)
    .bind(token)
    .bind(payload)
    .execute(pool)
    .await
    .unwrap();
}

fn result_record(id: &str) -> String {
    format!(r#"{{"id":"{id}","status_code":200,"payload":"{{}}"}}"#)
}

fn limit(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

async fn receive_now(producer: &impl Producer, n: usize) -> Vec<Delivery> {
    let received = producer.receive(limit(n), Duration::from_secs(5)).await;
    assert!(received.error.is_none(), "{:?}", received.error);
    assert!(!received.deliveries.is_empty(), "a result was pending");
    received.deliveries
}

async fn assert_nothing_to_receive(producer: &impl Producer) {
    let received = producer.receive(limit(1), Duration::from_millis(150)).await;
    assert!(received.error.is_none(), "{:?}", received.error);
    assert!(
        received.deliveries.is_empty(),
        "no result should be deliverable"
    );
}

async fn result_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM async_results")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn open_checks_the_schema_version() {
    let (_pg, port, pool) = start_postgres().await;
    let owners = SequentialTokens::shared(1);

    assert!(matches!(
        open(port, &owners, |_| {}).await,
        Err(OpenError::SchemaMissing)
    ));
    let tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(tables, 0, "the producer never runs DDL");

    migrate(&pool, 1).await;
    match open(port, &owners, |_| {}).await {
        Err(OpenError::SchemaBehind {
            found: 1,
            expected: 2,
        }) => {}
        other => panic!("{other:?}"),
    }

    sqlx::raw_sql(common::MIGRATIONS[1].2)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO async_schema_migrations (version, name) VALUES (2, 'result_claims')")
        .execute(&pool)
        .await
        .unwrap();
    open(port, &owners, |_| {}).await.unwrap();

    sqlx::query(
        "INSERT INTO async_schema_migrations (version, name) VALUES (3, 'from_the_future')",
    )
    .execute(&pool)
    .await
    .unwrap();
    open(port, &owners, |_| {}).await.unwrap();
}

#[tokio::test]
async fn open_rejects_unusable_config() {
    let (_pg, port, _pool) = migrated().await;
    let owners = SequentialTokens::shared(2);
    for (want, configure) in [
        (
            "poll_interval must be positive",
            (|c: &mut SqlConfig| c.poll_interval = Duration::ZERO) as fn(&mut SqlConfig),
        ),
        ("lease_ttl must be positive", |c: &mut SqlConfig| {
            c.lease_ttl = Duration::ZERO
        }),
        ("max_connections must be positive", |c: &mut SqlConfig| {
            c.max_connections = 0
        }),
    ] {
        match open(port, &owners, configure).await {
            Err(OpenError::Config(error)) => assert_eq!(error.to_string(), want),
            other => panic!("{want}: {other:?}"),
        }
    }
    assert!(matches!(
        open(port, &owners, |c| c.url =
            "postgres://postgres:wrong@127.0.0.1:1/postgres".into())
        .await,
        Err(OpenError::Sql(_))
    ));
}

#[tokio::test]
async fn submit_writes_the_worker_columns() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(3);
    let producer = producer(port, &owners).await;
    let before = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap();

    let mut with_everything = request("req-1", Some(r#"{ "prompt" : "req-1" }"#));
    with_everything.metadata.insert("tenant".into(), "t".into());
    with_everything.headers.insert("x-h".into(), "v".into());
    with_everything.endpoint = Some("/v1/chat/completions".into());
    with_everything.model = Some("m".into());
    let without_payload = request("a", None);
    submit(
        &producer,
        &[with_everything.clone(), without_payload.clone()],
    )
    .await;

    let stored = rows(&pool).await;
    assert_eq!(stored.len(), 2);
    for (row, sent) in stored.iter().zip([&with_everything, &without_payload]) {
        assert_eq!(row.id, sent.id.as_str());
        assert_eq!(row.request_token, sent.token.as_str());
        assert_eq!(row.queue, "requests");
        assert_eq!(row.partition_id, partition_of(&sent.id));
        assert_eq!(row.deadline, sent.deadline.0);
        assert_eq!(
            (row.not_before, row.dispatch_epoch, row.cancelled),
            (0, 0, 0)
        );
        assert!(row.created_at >= before);
    }
    assert_eq!(stored[0].partition_id, 17);
    assert_eq!(stored[1].created_at, stored[0].created_at + 1);
    assert_eq!(stored[0].payload, br#"{ "prompt" : "req-1" }"#);
    assert!(stored[1].payload.is_empty());
    assert_eq!(
        stored[0].envelope,
        format!(
            r#"{{"internal":{{"request_token":"{}","request_queue_name":"requests","result_queue_name":"results"}},"request_kind":"plain","data":{{"id":"req-1","created":{},"deadline":{},"payload":null,"metadata":{{"tenant":"t"}},"headers":{{"x-h":"v"}},"endpoint":"/v1/chat/completions","model":"m"}}}}"#,
            with_everything.token, with_everything.created.0, with_everything.deadline.0
        )
    );
}

#[tokio::test]
async fn submit_many_is_all_or_nothing() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(4);
    let producer = producer(port, &owners).await;
    let past = unix_in(Duration::ZERO);

    for (bad, rule) in [
        (
            request_due("expired", UnixSeconds(past.0 - 60), None),
            InvalidRequest::DeadlineExpired(UnixSeconds(past.0 - 60)),
        ),
        (
            request_due("zero", UnixSeconds(0), None),
            InvalidRequest::DeadlineNotPositive(UnixSeconds(0)),
        ),
        (
            request("array", Some("[1]")),
            InvalidRequest::PayloadNotObject,
        ),
    ] {
        match producer
            .submit_many(&[request("ok-1", None), bad, request("ok-2", None)])
            .await
        {
            Err(ProducerError::InvalidRequest { index: 1, source }) => assert_eq!(source, rule),
            other => panic!("{other:?}"),
        }
    }
    assert!(
        rows(&pool).await.is_empty(),
        "a batch with an invalid request enqueues nothing"
    );

    assert!(producer.submit_many(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn resubmitting_the_same_tokens_is_idempotent() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(14);
    let producer = producer(port, &owners).await;
    let first = request("first", Some(r#"{"p":1}"#));
    submit(&producer, std::slice::from_ref(&first)).await;
    let original = rows(&pool).await.remove(0);

    let second = request("second", None);
    submit(&producer, &[first.clone(), second.clone(), second.clone()]).await;
    let stored = rows(&pool).await;
    assert_eq!(
        row_tokens(&pool).await,
        BTreeMap::from([
            ("first".to_owned(), vec![first.token.to_string()]),
            ("second".to_owned(), vec![second.token.to_string()]),
        ]),
        "a retried commit keeps one row per (id, token)"
    );
    let kept = stored.iter().find(|row| row.id == "first").unwrap();
    assert_eq!(
        (kept.created_at, &kept.envelope),
        (original.created_at, &original.envelope),
        "the existing row is left as it was"
    );

    let next_generation = regenerated(first.clone(), "next");
    submit(&producer, std::slice::from_ref(&next_generation)).await;
    assert_eq!(row_tokens(&pool).await["first"].len(), 2);
}

#[tokio::test]
async fn submit_many_chunks_one_transaction() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(5);
    let producer = producer(port, &owners).await;
    let deadline = unix_in(Duration::from_secs(3_600));
    let lines: Vec<_> = (0..2_500)
        .map(|i| request_due(&format!("line-{i:04}"), deadline, Some(r#"{"p":1}"#)))
        .collect();
    let outcomes = producer.submit_many(&lines).await.unwrap();
    assert_eq!(outcomes.len(), 2_500);
    assert_enqueued(&outcomes);

    let stored = rows(&pool).await;
    assert_eq!(stored.len(), 2_500);
    for (i, row) in stored.iter().enumerate() {
        assert_eq!(
            row.id,
            format!("line-{i:04}"),
            "equal deadlines keep submission order"
        );
        assert_eq!(row.request_token, lines[i].token.as_str());
        assert_eq!(
            row.created_at,
            stored[0].created_at + i64::try_from(i).unwrap()
        );
    }
}

#[tokio::test]
async fn a_server_rejection_rejects_only_the_refused_request() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(15);
    let producer = producer(port, &owners).await;
    sqlx::query("ALTER TABLE async_requests ADD CONSTRAINT no_poison CHECK (id <> 'poison')")
        .execute(&pool)
        .await
        .unwrap();
    let mut lines: Vec<_> = (0..1_500)
        .map(|i| request(&format!("line-{i:04}"), None))
        .collect();
    lines.insert(1_200, request("poison", None));

    let outcomes = producer.submit_many(&lines).await.unwrap();
    assert_eq!(outcomes.len(), 1_501);
    for (index, outcome) in outcomes.iter().enumerate() {
        match outcome {
            SubmitOutcome::Rejected(error) if index == 1_200 => {
                assert!(matches!(**error, ProducerError::Sql(_)), "{error:?}");
                assert!(format!("{error:?}").contains("23514"), "{error:?}");
            }
            SubmitOutcome::Enqueued if index != 1_200 => {}
            other => panic!("request {index}: {other:?}"),
        }
    }
    let stored = row_tokens(&pool).await;
    assert_eq!(
        stored.len(),
        1_500,
        "every healthy request is enqueued once"
    );
    assert!(!stored.contains_key("poison"));

    sqlx::query("ALTER TABLE async_requests DROP CONSTRAINT no_poison")
        .execute(&pool)
        .await
        .unwrap();
    submit(&producer, &lines).await;
    let stored = row_tokens(&pool).await;
    assert_eq!(stored.len(), 1_501);
    for line in &lines {
        assert_eq!(
            stored[line.id.as_str()],
            [line.token.to_string()],
            "the refused request was not written, and the rest are not written twice"
        );
    }
}

#[tokio::test]
async fn a_terminated_connection_is_unknown_and_a_same_token_retry_inserts_once() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(16);
    let producer = producer(port, &owners).await;
    let lines: Vec<_> = (0..50)
        .map(|i| request(&format!("line-{i:02}"), None))
        .collect();

    let mut lock = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE async_requests IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let submitting = producer.submit_many(&lines);
    let terminating = async {
        let blocked = loop {
            let waiting: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO async_requests%'",
            )
            .fetch_optional(&pool)
            .await
            .unwrap();
            if let Some(pid) = waiting {
                break pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(blocked)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(terminated);
    };
    let (outcomes, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(submitting, terminating)
    })
    .await
    .expect("the blocked insert was terminated");
    lock.rollback().await.unwrap();

    let outcomes = outcomes.unwrap();
    assert_eq!(outcomes.len(), 50);
    for (index, outcome) in outcomes.iter().enumerate() {
        let SubmitOutcome::Unknown(error) = outcome else {
            panic!("a terminated session is not the request's fault, request {index}: {outcome:?}");
        };
        assert!(
            format!("{error:?}").contains("57P01"),
            "the server reports the termination before commit: {error:?}"
        );
    }
    assert!(rows(&pool).await.is_empty());

    submit(&producer, &lines).await;
    let stored = row_tokens(&pool).await;
    assert_eq!(stored.len(), 50);
    for line in &lines {
        assert_eq!(stored[line.id.as_str()], [line.token.to_string()]);
    }
}

#[tokio::test]
async fn dispatch_order_is_deadline_then_submission() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(6);
    let producer = producer(port, &owners).await;
    let shared = unix_in(Duration::from_secs(86_400));
    let lines: Vec<_> = (0..20)
        .map(|i| request_due(&format!("line-{i:02}"), shared, None))
        .collect();
    submit(&producer, &lines).await;
    submit(
        &producer,
        &[request_due(
            "earlier-deadline",
            UnixSeconds(shared.0 - 1),
            None,
        )],
    )
    .await;

    sqlx::query(
        "INSERT INTO async_partitions (queue, partition_id, owner, epoch, lease_expires_ms) \
         SELECT 'requests', p, 'worker', 1, 9223372036854775807 FROM generate_series(0, 63) AS p",
    )
    .execute(&pool)
    .await
    .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let mut dispatched = Vec::new();
    loop {
        let batch: Vec<(String,)> =
            sqlx::query_as("SELECT id FROM async_dispatch('worker', 'requests', $1, 1)")
                .bind(i64::try_from(now).unwrap())
                .fetch_all(&pool)
                .await
                .unwrap();
        if batch.is_empty() {
            break;
        }
        dispatched.extend(batch.into_iter().map(|(id,)| id));
    }
    let mut want = vec!["earlier-deadline".to_owned()];
    want.extend((0..20).map(|i| format!("line-{i:02}")));
    assert_eq!(
        dispatched, want,
        "the worker's own pick dispatches in this order"
    );
}

#[tokio::test]
async fn cancel_flags_every_generation_in_every_queue() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(7);
    let first = producer(port, &owners).await;
    let other_queue = open(port, &owners, |c| {
        c.request_queue = QueueName::new("other").unwrap()
    })
    .await
    .unwrap();
    submit(&first, &[request("keep", None), request("drop", None)]).await;
    submit(&first, &[regenerated(request("drop", None), "second")]).await;
    submit(&other_queue, &[regenerated(request("drop", None), "third")]).await;

    first
        .cancel(&[id("drop"), id("never-submitted")])
        .await
        .unwrap();
    first.cancel(&[]).await.unwrap();

    let flags: BTreeMap<(String, String, String), i16> = rows(&pool)
        .await
        .into_iter()
        .map(|row| ((row.id, row.queue, row.request_token), row.cancelled))
        .collect();
    assert_eq!(flags.len(), 4);
    for ((id, _, _), cancelled) in &flags {
        assert_eq!(*cancelled, i16::from(id == "drop"), "{id}");
    }
}

#[tokio::test]
async fn receive_leases_until_ack() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(8);
    let producer = producer(port, &owners).await;
    for i in 0..3 {
        write_result(
            &pool,
            "results",
            &format!("r{i}"),
            &format!("t{i}"),
            &result_record(&format!("r{i}")),
        )
        .await;
    }
    write_result(&pool, "elsewhere", "x", "tx", &result_record("x")).await;

    let got = receive_now(&producer, 10).await;
    assert_eq!(got.len(), 3);
    for (i, delivery) in got.iter().enumerate() {
        let result = delivery.result.as_ref().unwrap();
        assert_eq!(
            result.id.to_string(),
            format!("r{i}"),
            "deliveries come back in write order"
        );
        assert_eq!(
            result.request_token.as_ref().unwrap().as_str(),
            format!("t{i}")
        );
        assert_eq!(result.status_code, Some(200));
    }
    assert_eq!(result_count(&pool).await, 4, "receiving deletes nothing");
    assert_eq!(producer.depth().await.unwrap().pending_results, 0);
    assert_nothing_to_receive(&producer).await;

    producer.ack(&got[0].lease).await.unwrap();
    producer.ack(&got[0].lease).await.unwrap();
    assert_eq!(result_count(&pool).await, 3);
    for delivery in &got[1..] {
        producer.ack(&delivery.lease).await.unwrap();
    }
    assert_eq!(result_count(&pool).await, 1, "another route's result stays");
}

#[tokio::test]
async fn receive_takes_the_token_from_the_row() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(9);
    let producer = producer(port, &owners).await;
    write_result(
        &pool,
        "results",
        "legacy",
        "row-legacy",
        r#"{"id":"legacy"}"#,
    )
    .await;
    write_result(
        &pool,
        "results",
        "stale",
        "row-stale",
        r#"{"id":"stale","request_token":"not-this-generation"}"#,
    )
    .await;

    let got = receive_now(&producer, 10).await;
    let tokens: Vec<&str> = got
        .iter()
        .map(|d| {
            d.result
                .as_ref()
                .unwrap()
                .request_token
                .as_ref()
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(tokens, ["row-legacy", "row-stale"]);
}

#[tokio::test]
async fn lapsed_claim_moves_to_the_next_receiver() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(10);
    let crashed = open(port, &owners, |c| c.lease_ttl = Duration::from_millis(100))
        .await
        .unwrap();
    let replacement = producer(port, &owners).await;
    write_result(&pool, "results", "r0", "t0", &result_record("r0")).await;

    let lost = receive_now(&crashed, 1).await.remove(0);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let recovered = receive_now(&replacement, 1).await.remove(0);
    assert_eq!(
        lost.result.as_ref().unwrap(),
        recovered.result.as_ref().unwrap()
    );
    assert_ne!(lost.lease, recovered.lease);

    assert!(matches!(
        crashed.renew(&lost.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    assert!(matches!(
        crashed.ack(&lost.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    assert_eq!(
        result_count(&pool).await,
        1,
        "the fenced ack left the result for its new owner"
    );

    replacement.renew(&recovered.lease).await.unwrap();
    replacement.ack(&recovered.lease).await.unwrap();
    assert_nothing_to_receive(&replacement).await;
    crashed.ack(&lost.lease).await.unwrap();
    assert!(
        matches!(
            crashed.renew(&lost.lease).await,
            Err(ProducerError::OwnershipLost)
        ),
        "there is nothing left to renew"
    );
}

#[tokio::test]
async fn lapsed_claim_nobody_took_can_still_be_acked_but_not_renewed() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(11);
    let slow = open(port, &owners, |c| c.lease_ttl = Duration::from_millis(50))
        .await
        .unwrap();
    write_result(&pool, "results", "r0", "t0", &result_record("r0")).await;

    let delivery = receive_now(&slow, 1).await.remove(0);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(matches!(
        slow.renew(&delivery.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    slow.ack(&delivery.lease).await.unwrap();
    assert_eq!(result_count(&pool).await, 0);
}

#[tokio::test]
async fn renew_keeps_a_claim_past_its_original_ttl() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(17);
    let holder = open(port, &owners, |c| c.lease_ttl = Duration::from_millis(400))
        .await
        .unwrap();
    let rival = producer(port, &owners).await;
    write_result(&pool, "results", "r0", "t0", &result_record("r0")).await;
    let delivery = receive_now(&holder, 1).await.remove(0);

    let renewed_until = Instant::now() + Duration::from_millis(1_200);
    while Instant::now() < renewed_until {
        let before = db_now_millis(&pool).await;
        holder.renew(&delivery.lease).await.unwrap();
        let expires: i64 = sqlx::query_scalar("SELECT claim_expires_ms FROM async_results")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            (before + 400..before + 600).contains(&expires),
            "renewal sets a full TTL from the database clock: {expires} vs {before}"
        );
        let stolen = rival.receive(limit(1), Duration::ZERO).await;
        assert!(stolen.error.is_none() && stolen.deliveries.is_empty());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let taken = receive_now(&rival, 1).await.remove(0);
    assert_eq!(
        taken.result.as_ref().unwrap(),
        delivery.result.as_ref().unwrap()
    );
    assert!(matches!(
        holder.renew(&delivery.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    assert!(matches!(
        holder.ack(&delivery.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    rival.ack(&taken.lease).await.unwrap();
}

#[tokio::test]
async fn receive_gives_up_after_max_wait() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(18);
    let producer = open(port, &owners, |c| {
        c.poll_interval = Duration::from_millis(50)
    })
    .await
    .unwrap();

    let started = Instant::now();
    let received = producer.receive(limit(5), Duration::from_millis(300)).await;
    let waited = started.elapsed();
    assert!(received.deliveries.is_empty() && received.error.is_none());
    assert!(
        waited >= Duration::from_millis(300) && waited < Duration::from_secs(2),
        "{waited:?}"
    );
    let instant = producer.receive(limit(5), Duration::ZERO).await;
    assert!(instant.deliveries.is_empty() && instant.error.is_none());

    let dropped = tokio::time::timeout(
        Duration::from_millis(100),
        producer.receive(limit(5), Duration::from_secs(30)),
    )
    .await;
    assert!(dropped.is_err());
    write_result(
        &pool,
        "results",
        "after-drop",
        "t",
        &result_record("after-drop"),
    )
    .await;
    let delivered = receive_now(&producer, 5).await;
    assert_eq!(
        delivered[0].result.as_ref().unwrap().id.as_str(),
        "after-drop",
        "a dropped wait leases nothing"
    );
}

#[tokio::test]
async fn a_failed_receive_reports_the_error_with_no_deliveries() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(19);
    let producer = producer(port, &owners).await;
    sqlx::query("ALTER FUNCTION async_claim_results(TEXT, TEXT, BIGINT, INTEGER) RENAME TO moved")
        .execute(&pool)
        .await
        .unwrap();
    let received = producer.receive(limit(5), Duration::from_secs(5)).await;
    assert!(received.deliveries.is_empty());
    assert!(
        matches!(received.error, Some(ProducerError::Sql(_))),
        "{:?}",
        received.error
    );
}

#[tokio::test]
async fn openssl_tokens_drive_a_full_round_trip() {
    let (_pg, port, pool) = migrated().await;
    let mut config = SqlConfig::new(postgres_url(port), QueueName::new("results").unwrap());
    config.request_queue = QueueName::new("requests").unwrap();
    config.poll_interval = Duration::from_millis(10);
    let producer = SqlProducer::open(config, SystemClock, OpensslTokens)
        .await
        .unwrap();
    let mut sent = request("minted", None);
    sent.token = OpensslTokens.token().unwrap();
    submit(&producer, std::slice::from_ref(&sent)).await;
    assert_eq!(row_tokens(&pool).await["minted"], [sent.token.to_string()]);

    write_result(
        &pool,
        "results",
        "minted",
        sent.token.as_str(),
        &result_record("minted"),
    )
    .await;
    let delivery = receive_now(&producer, 1).await.remove(0);
    assert_eq!(
        delivery.result.as_ref().unwrap().request_token.as_ref(),
        Some(&sent.token)
    );
    producer.renew(&delivery.lease).await.unwrap();
    producer.ack(&delivery.lease).await.unwrap();
    assert_eq!(result_count(&pool).await, 0);
}

#[tokio::test]
async fn unparsable_rows_are_leased_with_their_identity() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(12);
    let producer = producer(port, &owners).await;
    write_result(&pool, "results", "bad", "row-token", "not json").await;
    write_result(
        &pool,
        "results",
        "good",
        "good-token",
        &result_record("good"),
    )
    .await;

    let got = receive_now(&producer, 10).await;
    let bad = got[0].result.as_ref().unwrap_err();
    assert_eq!(bad.id.as_ref().unwrap().as_str(), "bad");
    assert_eq!(bad.request_token.as_ref().unwrap().as_str(), "row-token");
    assert_eq!(bad.raw, b"not json");
    assert!(matches!(bad.reason, UnparsableReason::Json(_)));
    assert_eq!(got[1].result.as_ref().unwrap().id.as_str(), "good");

    producer.ack(&got[0].lease).await.unwrap();
    producer.ack(&got[1].lease).await.unwrap();
    assert_eq!(result_count(&pool).await, 0);
}

#[tokio::test]
async fn depth_counts_pending_work() {
    let (_pg, port, pool) = migrated().await;
    let owners = SequentialTokens::shared(13);
    let producer = producer(port, &owners).await;
    submit(&producer, &[request("a", None), request("b", None)]).await;
    write_result(&pool, "results", "x", "tx", &result_record("x")).await;
    write_result(&pool, "results", "y", "ty", &result_record("y")).await;

    let depth = producer.depth().await.unwrap();
    assert_eq!((depth.pending_requests, depth.pending_results), (2, 2));
    let leased = receive_now(&producer, 1).await;
    assert_eq!(producer.depth().await.unwrap().pending_results, 1);
    producer.ack(&leased[0].lease).await.unwrap();

    producer.close().await.unwrap();
    assert!(matches!(producer.depth().await, Err(ProducerError::Sql(_))));
}
