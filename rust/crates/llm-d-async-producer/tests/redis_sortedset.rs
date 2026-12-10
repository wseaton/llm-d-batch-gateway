//! The Redis sorted-set producer against a real Redis 7.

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
use llm_d_async_producer::redis_sortedset::{OpenError, RedisConfig, RedisProducer};
use llm_d_async_producer::wire::{InvalidRequest, QueueName, Request, RequestId, UnixSeconds};
use redis::AsyncCommands;
use redis::aio::MultiplexedConnection;
use serde_json::Value;

use common::{
    SequentialTokens, assert_enqueued, id, regenerated, request, request_due, start_redis, unix_in,
};

const SEQ_CAP: i64 = 2_097_151;

/// A producer drawing claim owners from [`SequentialTokens`].
type TestProducer = RedisProducer<SystemClock, SequentialTokens>;

async fn producer<T: TokenSource>(
    port: u16,
    owners: T,
    configure: impl FnOnce(&mut RedisConfig),
) -> RedisProducer<SystemClock, T> {
    let mut config = RedisConfig::new(
        format!("redis://127.0.0.1:{port}/0"),
        QueueName::new("results").unwrap(),
    );
    config.request_queue = QueueName::new("requests").unwrap();
    config.lease_ttl = Duration::from_secs(60);
    config.reclaim_interval = Duration::from_millis(5);
    configure(&mut config);
    RedisProducer::open(config, SystemClock, owners)
        .await
        .unwrap()
}

async fn default_producer(port: u16, prefix: u64) -> TestProducer {
    producer(port, SequentialTokens::shared(prefix), |_| {}).await
}

async fn submit(producer: &impl Producer, requests: &[Request]) {
    assert_enqueued(&producer.submit_many(requests).await.unwrap());
}

fn score(deadline: i64, seq: i64) -> f64 {
    deadline as f64 + seq.clamp(0, SEQ_CAP) as f64 / 2_097_152.0
}

fn now_millis() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

async fn members(conn: &mut MultiplexedConnection, queue: &str) -> Vec<(Value, f64)> {
    let raw: Vec<(String, f64)> = conn.zrange_withscores(queue, 0, -1).await.unwrap();
    raw.into_iter()
        .map(|(member, score)| (serde_json::from_str(&member).unwrap(), score))
        .collect()
}

async fn queued_tokens(conn: &mut MultiplexedConnection) -> BTreeMap<String, Vec<String>> {
    let mut by_id: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (envelope, _) in members(conn, "requests").await {
        by_id
            .entry(envelope["data"]["id"].as_str().unwrap().to_owned())
            .or_default()
            .push(
                envelope["internal"]["request_token"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
    }
    by_id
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
    let received = producer.receive(limit(1), Duration::from_millis(200)).await;
    assert!(received.error.is_none(), "{:?}", received.error);
    assert!(
        received.deliveries.is_empty(),
        "no result should be deliverable"
    );
}

fn result_record(id: &str, token: &str) -> String {
    format!(
        r#"{{"id":"{id}","status_code":200,"payload":"{{\"ok\":true}}","request_token":"{token}"}}"#
    )
}

async fn client_ids(conn: &mut MultiplexedConnection) -> Vec<String> {
    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .arg("TYPE")
        .arg("normal")
        .query_async(conn)
        .await
        .unwrap();
    let own: i64 = redis::cmd("CLIENT")
        .arg("ID")
        .query_async(conn)
        .await
        .unwrap();
    list.lines()
        .filter_map(|line| line.split(' ').find_map(|f| f.strip_prefix("id=")))
        .filter(|client| *client != own.to_string())
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn submit_writes_the_worker_key_layout() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 1).await;
    let mut conn = common::redis_client(port).await;

    let mut submitted = request(
        "test-123",
        Some(r#"{"model":"gpt","prompt":"Hello, world!"}"#),
    );
    submitted.metadata.insert("user".into(), "test-user".into());
    let deadline = submitted.deadline.0;
    let token = submitted.token.clone();
    submit(&producer, std::slice::from_ref(&submitted)).await;

    let queued = members(&mut conn, "requests").await;
    assert_eq!(queued.len(), 1);
    let (envelope, queued_score) = &queued[0];
    assert_eq!(envelope["request_kind"], "plain");
    assert_eq!(envelope["internal"]["request_token"], token.as_str());
    assert_eq!(envelope["internal"]["request_queue_name"], "requests");
    assert_eq!(envelope["internal"]["result_queue_name"], "results");
    assert_eq!(envelope["internal"]["enqueue_seq"], 1);
    assert_eq!(envelope["data"]["id"], "test-123");
    assert_eq!(envelope["data"]["deadline"], deadline);
    assert_eq!(envelope["data"]["metadata"]["user"], "test-user");
    assert_eq!(envelope["data"]["payload"]["prompt"], "Hello, world!");
    assert_eq!(*queued_score, score(deadline, 1));
    let member: Vec<String> = conn.zrange("requests", 0, -1).await.unwrap();
    assert!(member[0].contains(r#""payload":{"model":"gpt","prompt":"Hello, world!"}"#));
    assert!(!member[0].contains("payload_ref"));

    let active: String = conn.get("request-active:test-123").await.unwrap();
    assert_eq!(active, token.as_str());
    let active_ttl: i64 = conn.pttl("request-active:test-123").await.unwrap();
    let until_deadline = deadline * 1000 - now_millis();
    assert!(
        (until_deadline - active_ttl).abs() < 2_000,
        "{active_ttl} vs {until_deadline}"
    );

    let seq_key = format!("request-seq:requests:{deadline}");
    let seq: String = conn.get(&seq_key).await.unwrap();
    assert_eq!(seq, "1");
    let seq_ttl: i64 = conn.ttl(&seq_key).await.unwrap();
    assert!(
        (until_deadline / 1000 + 3_600 - seq_ttl).abs() <= 2,
        "{seq_ttl}"
    );

    let guard_ttl: i64 = conn
        .pttl(format!("request-enqueued:requests:{token}"))
        .await
        .unwrap();
    assert!((110_000..=120_000).contains(&guard_ttl), "{guard_ttl}");

    let keys: Vec<String> = conn.keys("*").await.unwrap();
    assert_eq!(keys.len(), 4, "{keys:?}");
}

#[tokio::test]
async fn scores_by_deadline_then_submission_order() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 2).await;
    let mut conn = common::redis_client(port).await;
    let shared = unix_in(Duration::from_secs(86_400));

    let lines: Vec<_> = (0..1_000)
        .map(|i| {
            let id = format!("line-{i:04}");
            request_due(&id, shared, Some(&format!(r#"{{"prompt":"{id}"}}"#)))
        })
        .collect();
    submit(&producer, &lines).await;
    submit(
        &producer,
        &[request_due(
            "earlier-deadline",
            UnixSeconds(shared.0 - 1),
            Some("{}"),
        )],
    )
    .await;

    let queued = members(&mut conn, "requests").await;
    let order: Vec<&str> = queued
        .iter()
        .map(|(envelope, _)| envelope["data"]["id"].as_str().unwrap())
        .collect();
    let mut want = vec!["earlier-deadline".to_owned()];
    want.extend((0..1_000).map(|i| format!("line-{i:04}")));
    assert_eq!(order, want);
    for (envelope, queued_score) in &queued {
        let seq = envelope["internal"]["enqueue_seq"].as_i64().unwrap();
        let deadline = envelope["data"]["deadline"].as_i64().unwrap();
        assert_eq!(*queued_score, score(deadline, seq), "{envelope}");
    }
    assert_eq!(
        queued[0].0["internal"]["enqueue_seq"], 1,
        "each deadline counts from 1"
    );
    for (i, (envelope, _)) in queued.iter().skip(1).enumerate() {
        assert_eq!(envelope["internal"]["enqueue_seq"], i + 1);
        assert_eq!(
            envelope["internal"]["request_token"],
            lines[i].token.as_str()
        );
    }
}

#[tokio::test]
async fn score_matches_at_the_sequence_cap() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 3).await;
    let mut conn = common::redis_client(port).await;
    let deadline = unix_in(Duration::from_secs(3_600));
    let _: () = conn
        .set(format!("request-seq:requests:{}", deadline.0), SEQ_CAP - 2)
        .await
        .unwrap();

    for name in ["a", "b", "c"] {
        submit(&producer, &[request_due(name, deadline, Some("{}"))]).await;
    }
    let mut by_seq = BTreeMap::new();
    for (envelope, queued_score) in members(&mut conn, "requests").await {
        let seq = envelope["internal"]["enqueue_seq"].as_i64().unwrap();
        assert_eq!(queued_score, score(deadline.0, seq));
        by_seq.insert(seq, queued_score);
    }
    assert_eq!(
        by_seq.keys().copied().collect::<Vec<_>>(),
        [SEQ_CAP - 1, SEQ_CAP, SEQ_CAP + 1]
    );
    assert!(by_seq[&(SEQ_CAP - 1)] < by_seq[&SEQ_CAP]);
    assert_eq!(
        by_seq[&SEQ_CAP],
        by_seq[&(SEQ_CAP + 1)],
        "sequences past the cap tie"
    );
    assert!(by_seq[&(SEQ_CAP + 1)] < (deadline.0 + 1) as f64);
}

#[tokio::test]
async fn enqueue_sequence_is_per_queue() {
    let (_redis, port) = start_redis(&[]).await;
    let owners = SequentialTokens::shared(4);
    let queue_a = producer(port, owners.clone(), |c| {
        c.request_queue = QueueName::new("queue-a").unwrap();
    })
    .await;
    let queue_b = producer(port, owners, |c| {
        c.request_queue = QueueName::new("queue-b").unwrap();
    })
    .await;
    let mut conn = common::redis_client(port).await;
    let deadline = unix_in(Duration::from_secs(3_600));

    submit(&queue_a, &[request_due("a1", deadline, None)]).await;
    submit(&queue_b, &[request_due("b1", deadline, None)]).await;
    submit(&queue_a, &[request_due("a2", deadline, None)]).await;

    let seqs = |queued: Vec<(Value, f64)>| {
        queued
            .into_iter()
            .map(|(envelope, _)| envelope["internal"]["enqueue_seq"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(seqs(members(&mut conn, "queue-a").await), [1, 2]);
    assert_eq!(seqs(members(&mut conn, "queue-b").await), [1]);
}

#[tokio::test]
async fn resubmitting_the_same_token_enqueues_once() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 5).await;
    let mut conn = common::redis_client(port).await;
    let first = request("r1", Some(r#"{"model":"test"}"#));
    let deadline = first.deadline.0;

    submit(&producer, std::slice::from_ref(&first)).await;
    submit(&producer, &[first.clone(), first.clone()]).await;
    assert_eq!(
        queued_tokens(&mut conn).await,
        BTreeMap::from([("r1".to_owned(), vec![first.token.to_string()])])
    );
    let seq: String = conn
        .get(format!("request-seq:requests:{deadline}"))
        .await
        .unwrap();
    assert_eq!(seq, "1", "a repeat does not draw a sequence number");

    let second = regenerated(first.clone(), "second generation");
    submit(&producer, std::slice::from_ref(&second)).await;
    let mut tokens = vec![first.token.to_string(), second.token.to_string()];
    tokens.sort();
    let mut queued = queued_tokens(&mut conn).await;
    queued.values_mut().for_each(|t| t.sort());
    assert_eq!(
        queued,
        BTreeMap::from([("r1".to_owned(), tokens)]),
        "a new token is a new generation"
    );
}

#[tokio::test]
async fn rejects_invalid_requests_without_writing() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 6).await;
    let mut conn = common::redis_client(port).await;
    let past = unix_in(Duration::ZERO);

    let cases = [
        (
            "expired",
            request_due("late", UnixSeconds(past.0 - 60), None),
            InvalidRequest::DeadlineExpired(UnixSeconds(past.0 - 60)),
        ),
        (
            "zero deadline",
            request_due("zero", UnixSeconds(0), None),
            InvalidRequest::DeadlineNotPositive(UnixSeconds(0)),
        ),
        (
            "string payload",
            request("s", Some(r#""hi""#)),
            InvalidRequest::PayloadNotObject,
        ),
        (
            "number payload",
            request("n", Some("42")),
            InvalidRequest::PayloadNotObject,
        ),
        (
            "array payload",
            request("a", Some(r#"[{"model":"m"}]"#)),
            InvalidRequest::PayloadNotObject,
        ),
        (
            "bool payload",
            request("b", Some("true")),
            InvalidRequest::PayloadNotObject,
        ),
    ];
    for (name, bad, rule) in cases {
        match producer
            .submit_many(&[request("ok-1", None), bad, request("ok-2", None)])
            .await
        {
            Err(ProducerError::InvalidRequest { index: 1, source }) => {
                assert_eq!(source, rule, "{name}");
            }
            other => panic!("{name}: {other:?}"),
        }
    }
    let keys: Vec<String> = conn.keys("*").await.unwrap();
    assert!(keys.is_empty(), "a rejected call writes nothing: {keys:?}");

    submit(
        &producer,
        &[
            request("null", Some("null")),
            request("absent", None),
            request("object", Some(r#"{"model":"m"}"#)),
            request("empty object", Some("{}")),
        ],
    )
    .await;
    let count: u64 = conn.zcard("requests").await.unwrap();
    assert_eq!(count, 4);
    assert!(producer.submit_many(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn server_errors_reject_only_their_own_requests_at_absolute_indices() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 7).await;
    let mut conn = common::redis_client(port).await;
    let healthy = unix_in(Duration::from_secs(3_600));
    let poisoned = UnixSeconds(healthy.0 + 60);
    let _: () = conn
        .set(
            format!("request-seq:requests:{}", poisoned.0),
            "not-a-number",
        )
        .await
        .unwrap();
    let lines: Vec<Request> = (0..1_500)
        .map(|i| {
            let deadline = if i == 3 || i == 1_203 {
                poisoned
            } else {
                healthy
            };
            request_due(&format!("line-{i:04}"), deadline, None)
        })
        .collect();

    let outcomes = producer.submit_many(&lines).await.unwrap();
    assert_eq!(outcomes.len(), 1_500);
    for (index, outcome) in outcomes.iter().enumerate() {
        match outcome {
            SubmitOutcome::Rejected(error) if index == 3 || index == 1_203 => {
                assert!(
                    format!("{:?}", error).contains("not an integer"),
                    "{error:?}"
                );
            }
            SubmitOutcome::Enqueued if index != 3 && index != 1_203 => {}
            other => panic!("request {index}: {other:?}"),
        }
    }
    let count: u64 = conn.zcard("requests").await.unwrap();
    assert_eq!(count, 1_498);

    let same_token = producer.submit_many(&lines[3..4]).await.unwrap();
    assert!(
        matches!(same_token[..], [SubmitOutcome::Enqueued]),
        "the guard set by the failed run reports success, which is why Rejected needs a new token"
    );
    assert!(!queued_tokens(&mut conn).await.contains_key("line-0003"));

    let _: () = conn
        .del(format!("request-seq:requests:{}", poisoned.0))
        .await
        .unwrap();
    let retried = [
        regenerated(lines[3].clone(), "retry-3"),
        regenerated(lines[1_203].clone(), "retry-1203"),
    ];
    submit(&producer, &retried).await;
    let queued = queued_tokens(&mut conn).await;
    assert_eq!(queued.len(), 1_500);
    assert_eq!(queued["line-0003"], [retried[0].token.to_string()]);
    assert_eq!(queued["line-1203"], [retried[1].token.to_string()]);
}

#[tokio::test]
async fn a_read_only_server_is_unknown_and_a_same_token_retry_enqueues_once() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 17).await;
    let mut admin = common::redis_client(port).await;
    let lines: Vec<Request> = (0..20)
        .map(|i| request(&format!("line-{i:02}"), None))
        .collect();

    let _: () = redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(1)
        .query_async(&mut admin)
        .await
        .unwrap();
    let outcomes = producer.submit_many(&lines).await.unwrap();
    for (index, outcome) in outcomes.iter().enumerate() {
        let SubmitOutcome::Unknown(error) = outcome else {
            panic!("a read-only server refuses every request alike, request {index}: {outcome:?}");
        };
        assert!(
            format!("{error:?}").to_uppercase().contains("READONLY"),
            "{error:?}"
        );
    }
    let guards: Vec<String> = admin.keys("request-enqueued:*").await.unwrap();
    assert!(guards.is_empty(), "nothing was written: {guards:?}");

    let _: () = redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async(&mut admin)
        .await
        .unwrap();
    submit(&producer, &lines).await;
    let queued = queued_tokens(&mut admin).await;
    assert_eq!(queued.len(), 20);
    for line in &lines {
        assert_eq!(queued[line.id.as_str()], [line.token.to_string()]);
    }
}

#[tokio::test]
async fn an_out_of_memory_server_is_unknown() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 18).await;
    let mut admin = common::redis_client(port).await;
    let _: () = admin.set("ballast", "x".repeat(4 << 20)).await.unwrap();
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("maxmemory")
        .arg("1mb")
        .query_async(&mut admin)
        .await
        .unwrap();
    let lines = [request("line-0", None)];
    let outcomes = producer.submit_many(&lines).await.unwrap();
    let [SubmitOutcome::Unknown(error)] = &outcomes[..] else {
        panic!("{outcomes:?}");
    };
    assert!(
        format!("{error:?}").to_uppercase().contains("OOM"),
        "{error:?}"
    );
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("maxmemory")
        .arg("0")
        .query_async(&mut admin)
        .await
        .unwrap();
    submit(&producer, &lines).await;
    assert_eq!(queued_tokens(&mut admin).await.len(), 1);
}

#[tokio::test]
async fn a_timed_out_submit_is_unknown_and_a_same_token_retry_enqueues_once() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = producer(port, SequentialTokens::shared(8), |c| {
        c.response_timeout = Duration::from_millis(300);
    })
    .await;
    let mut admin = common::redis_client(port).await;
    let lines: Vec<Request> = (0..1_500)
        .map(|i| request(&format!("line-{i:04}"), None))
        .collect();

    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(1_500)
        .arg("WRITE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let outcomes = producer.submit_many(&lines).await.unwrap();
    assert_eq!(outcomes.len(), 1_500);
    for (index, outcome) in outcomes.iter().enumerate() {
        assert!(
            matches!(outcome, SubmitOutcome::Unknown(_)),
            "request {index}: {outcome:?}"
        );
    }

    tokio::time::sleep(Duration::from_millis(1_700)).await;
    let applied: u64 = admin.zcard("requests").await.unwrap();
    assert_eq!(
        applied, 1_000,
        "the first round trip ran once the pause ended; the second was never sent"
    );

    submit(&producer, &lines).await;
    let queued = queued_tokens(&mut admin).await;
    assert_eq!(queued.len(), 1_500);
    for (line, tokens) in lines.iter().zip(queued.values()) {
        assert_eq!(tokens, &[line.token.to_string()]);
    }
}

#[tokio::test]
async fn a_killed_connection_is_unknown_and_a_same_token_retry_enqueues_once() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 9).await;
    let mut admin = common::redis_client(port).await;
    let lines: Vec<Request> = (0..10)
        .map(|i| request(&format!("line-{i}"), None))
        .collect();

    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(10_000)
        .arg("WRITE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let submitting = producer.submit_many(&lines);
    let killing = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        for client in client_ids(&mut admin).await {
            let _: () = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("ID")
                .arg(client)
                .query_async(&mut admin)
                .await
                .unwrap();
        }
        let _: () = redis::cmd("CLIENT")
            .arg("UNPAUSE")
            .query_async(&mut admin)
            .await
            .unwrap();
    };
    let (outcomes, ()) = tokio::join!(submitting, killing);
    for (index, outcome) in outcomes.unwrap().iter().enumerate() {
        assert!(
            matches!(outcome, SubmitOutcome::Unknown(_)),
            "request {index}: {outcome:?}"
        );
    }
    let applied: u64 = admin.zcard("requests").await.unwrap();
    assert_eq!(applied, 0, "the killed client's commands never ran");

    let mut retried = producer.submit_many(&lines).await.unwrap();
    for _ in 0..50 {
        if retried
            .iter()
            .all(|outcome| matches!(outcome, SubmitOutcome::Enqueued))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        retried = producer.submit_many(&lines).await.unwrap();
    }
    assert_enqueued(&retried);
    let queued = queued_tokens(&mut admin).await;
    assert_eq!(queued.len(), 10);
    for (line, tokens) in lines.iter().zip(queued.values()) {
        assert_eq!(tokens, &[line.token.to_string()]);
    }
}

#[tokio::test]
async fn large_payloads_travel_in_bounded_round_trips() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 10).await;
    let mut conn = common::redis_client(port).await;
    let filler = "x".repeat(1 << 20);
    let lines: Vec<Request> = (0..12)
        .map(|i| {
            request(
                &format!("big-{i:02}"),
                Some(&format!(r#"{{"prompt":"{filler}"}}"#)),
            )
        })
        .collect();
    submit(&producer, &lines).await;
    let count: u64 = conn.zcard("requests").await.unwrap();
    assert_eq!(count, 12);
}

#[tokio::test]
async fn cancel_copies_the_active_token() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 11).await;
    let mut conn = common::redis_client(port).await;
    let first = request("req-1", None);
    let second = request("req-2", None);
    submit(&producer, &[first.clone(), second.clone()]).await;

    producer
        .cancel(&[id("req-1"), id("unknown-request"), id("req-2")])
        .await
        .unwrap();
    producer.cancel(&[]).await.unwrap();

    let marker: String = conn.get("request-cancel:req-1").await.unwrap();
    assert_eq!(marker, first.token.as_str());
    let marker: String = conn.get("request-cancel:req-2").await.unwrap();
    assert_eq!(marker, second.token.as_str());
    let ttl: i64 = conn.ttl("request-cancel:req-1").await.unwrap();
    assert!((604_790..=604_800).contains(&ttl), "{ttl}");
    let unknown: bool = conn.exists("request-cancel:unknown-request").await.unwrap();
    assert!(!unknown);
    let unknown: bool = conn.exists("request-active:unknown-request").await.unwrap();
    assert!(!unknown);
}

#[tokio::test]
async fn cancel_marks_only_the_latest_generation() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 12).await;
    let mut conn = common::redis_client(port).await;

    let first = request("reused-id", Some(r#"{"model":"test"}"#));
    submit(&producer, std::slice::from_ref(&first)).await;
    producer.cancel(&[id("reused-id")]).await.unwrap();
    let second = regenerated(first.clone(), "second");
    submit(&producer, std::slice::from_ref(&second)).await;

    let marker: String = conn.get("request-cancel:reused-id").await.unwrap();
    assert_eq!(
        marker,
        first.token.as_str(),
        "the queued first generation stays cancelled"
    );
    let active: String = conn.get("request-active:reused-id").await.unwrap();
    assert_eq!(active, second.token.as_str());

    producer.cancel(&[id("reused-id")]).await.unwrap();
    let marker: String = conn.get("request-cancel:reused-id").await.unwrap();
    assert_eq!(
        marker,
        second.token.as_str(),
        "a second cancel moves to the latest generation"
    );
}

#[tokio::test]
async fn payload_keys_store_the_payload_apart() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = producer(port, SequentialTokens::shared(13), |c| {
        c.payload_keys = true
    })
    .await;
    let mut conn = common::redis_client(port).await;
    let first_payload = r#"{"model":"m","prompt":"a long prompt"}"#;
    let first = request("r1", Some(first_payload));
    let second = regenerated(request("r1", Some(r#"{"prompt":"second"}"#)), "second");
    let empty = request("empty", None);
    submit(&producer, &[first.clone(), second.clone(), empty.clone()]).await;

    let member: Vec<String> = conn.zrange("requests", 0, -1).await.unwrap();
    assert_eq!(member.len(), 3);
    for queued in &member {
        assert!(!queued.contains("prompt"), "{queued}");
        assert!(queued.contains(r#""payload":null"#), "{queued}");
    }
    for (sent, want) in [
        (&first, first_payload),
        (&second, r#"{"prompt":"second"}"#),
        (&empty, ""),
    ] {
        let key = format!("request-payload:{}:{}", sent.id, sent.token);
        assert!(
            member
                .iter()
                .any(|m| m.contains(&format!(r#""payload_ref":"{key}""#)))
        );
        let stored: String = conn.get(&key).await.unwrap();
        assert_eq!(stored, want);
        let ttl: i64 = conn.pttl(&key).await.unwrap();
        let until_deadline = 3_600_000 - 2_000;
        assert!(
            ttl > until_deadline && ttl <= 3_600_000 + 600_000 + 1_000,
            "{ttl}"
        );
    }
}

#[tokio::test]
async fn openssl_tokens_drive_a_full_round_trip() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = producer(port, OpensslTokens, |_| {}).await;
    let mut conn = common::redis_client(port).await;
    let mut sent = request("minted", None);
    sent.token = OpensslTokens.token().unwrap();
    submit(&producer, std::slice::from_ref(&sent)).await;
    assert_eq!(
        queued_tokens(&mut conn).await["minted"],
        [sent.token.to_string()]
    );

    let _: () = conn
        .lpush("results", result_record("minted", sent.token.as_str()))
        .await
        .unwrap();
    let delivery = receive_now(&producer, 1).await.remove(0);
    assert_eq!(
        delivery.result.as_ref().unwrap().request_token.as_ref(),
        Some(&sent.token)
    );
    producer.renew(&delivery.lease).await.unwrap();
    producer.ack(&delivery.lease).await.unwrap();
    assert_nothing_to_receive(&producer).await;
}

#[tokio::test]
async fn flushed_scripts_are_reloaded_and_each_request_runs_once() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 30).await;
    let mut conn = common::redis_client(port).await;
    let flush = || redis::cmd("SCRIPT").arg("FLUSH").to_owned();

    let _: () = flush().query_async(&mut conn).await.unwrap();
    let sent = [request("a", None), request("b", None), request("c", None)];
    submit(&producer, &sent).await;
    let queued = queued_tokens(&mut conn).await;
    assert_eq!(queued.len(), 3, "{queued:?}");
    for one in &sent {
        assert_eq!(queued[one.id.as_str()], [one.token.to_string()]);
    }

    for one in &sent {
        let _: () = conn
            .lpush(
                "results",
                result_record(one.id.as_str(), one.token.as_str()),
            )
            .await
            .unwrap();
    }
    let _: () = flush().query_async(&mut conn).await.unwrap();
    let mut ids: Vec<String> = receive_now(&producer, 10)
        .await
        .iter()
        .map(|delivery| delivery.result.as_ref().unwrap().id.to_string())
        .collect();
    ids.sort();
    assert_eq!(ids, ["a", "b", "c"]);
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    assert_eq!(claimed, 3);
}

#[tokio::test]
async fn receive_is_non_destructive_until_ack() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 14).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", result_record("result-1", "generation-1"))
        .await
        .unwrap();

    let mut deliveries = receive_now(&producer, 10).await;
    assert_eq!(deliveries.len(), 1);
    let delivery = deliveries.remove(0);
    let result = delivery.result.as_ref().unwrap();
    assert_eq!(result.id.as_str(), "result-1");
    assert_eq!(
        result.request_token.as_ref().unwrap().as_str(),
        "generation-1"
    );
    assert_eq!(result.status_code, Some(200));
    assert_eq!(result.body().unwrap().as_ref(), br#"{"ok":true}"#);

    let pending: u64 = conn.llen("results").await.unwrap();
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    let owners: u64 = conn.hlen("results:result-claim-owners").await.unwrap();
    let idx: u64 = conn.zcard("results:result-claims-idx").await.unwrap();
    assert_eq!((pending, claimed, owners, idx), (0, 1, 1, 1));
    assert_nothing_to_receive(&producer).await;

    producer.ack(&delivery.lease).await.unwrap();
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    let owners: u64 = conn.hlen("results:result-claim-owners").await.unwrap();
    let idx: u64 = conn.zcard("results:result-claims-idx").await.unwrap();
    assert_eq!((claimed, owners, idx), (0, 0, 0));
    let tombstones: u64 = conn.zcard("results:result-ack-tombstones").await.unwrap();
    assert_eq!(tombstones, 1);
    let tombstone_ttl: i64 = conn.ttl("results:result-ack-tombstones").await.unwrap();
    assert!(tombstone_ttl > 0);

    producer.ack(&delivery.lease).await.unwrap();
    assert_nothing_to_receive(&producer).await;
}

#[tokio::test]
async fn receive_takes_a_batch_oldest_first() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 15).await;
    let mut conn = common::redis_client(port).await;
    for i in 0..5 {
        let _: () = conn
            .lpush("results", result_record(&format!("r{i}"), &format!("t{i}")))
            .await
            .unwrap();
    }

    let first = receive_now(&producer, 3).await;
    let second = receive_now(&producer, 3).await;
    let ids: Vec<String> = first
        .iter()
        .chain(&second)
        .map(|d| d.result.as_ref().unwrap().id.to_string())
        .collect();
    assert_eq!(ids, ["r0", "r1", "r2", "r3", "r4"]);
    let depth = producer.depth().await.unwrap();
    assert_eq!(depth.pending_results, 0);
    for delivery in first.iter().chain(&second) {
        producer.ack(&delivery.lease).await.unwrap();
    }
}

#[tokio::test]
async fn receive_gives_up_after_max_wait() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = producer(port, SequentialTokens::shared(16), |c| {
        c.reclaim_interval = Duration::from_millis(50);
    })
    .await;
    let mut conn = common::redis_client(port).await;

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
    assert!(dropped.is_err(), "the wait was cut short by the caller");
    let _: () = conn
        .lpush("results", result_record("after-drop", "t"))
        .await
        .unwrap();
    let delivered = receive_now(&producer, 5).await;
    assert_eq!(
        delivered[0].result.as_ref().unwrap().id.as_str(),
        "after-drop",
        "a dropped wait leases nothing"
    );
}

#[tokio::test]
async fn a_lost_receive_reply_strands_leases_only_until_their_ttl() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = producer(port, SequentialTokens::shared(17), |c| {
        c.response_timeout = Duration::from_millis(300);
        c.lease_ttl = Duration::from_millis(500);
    })
    .await;
    let mut admin = common::redis_client(port).await;
    for (id, token) in [("r0", "t0"), ("r1", "t1")] {
        let _: () = admin
            .lpush("results", result_record(id, token))
            .await
            .unwrap();
    }

    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(800)
        .arg("WRITE")
        .query_async(&mut admin)
        .await
        .unwrap();
    let lost = producer.receive(limit(5), Duration::ZERO).await;
    assert!(lost.deliveries.is_empty());
    assert!(
        matches!(lost.error, Some(ProducerError::Redis(ref e)) if e.is_timeout()),
        "{:?}",
        lost.error
    );

    tokio::time::sleep(Duration::from_millis(600)).await;
    let stranded: u64 = admin.zcard("results:result-claims-idx").await.unwrap();
    let pending: u64 = admin.llen("results").await.unwrap();
    assert_eq!(
        (stranded, pending),
        (2, 0),
        "the round trip ran after the pause and leased both results to nobody"
    );

    let mut ids = Vec::new();
    while ids.len() < 2 {
        for delivery in receive_now(&producer, 5).await {
            ids.push(delivery.result.as_ref().unwrap().id.to_string());
            producer.ack(&delivery.lease).await.unwrap();
        }
    }
    assert_eq!(ids, ["r0", "r1"], "both come back once their TTL lapses");
}

#[tokio::test]
async fn expired_lease_returns_to_the_list_and_fences_the_stale_owner() {
    let (_redis, port) = start_redis(&[]).await;
    let owners = SequentialTokens::shared(18);
    let first = producer(port, owners.clone(), |_| {}).await;
    let second = producer(port, owners, |_| {}).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", result_record("result-1", "generation-1"))
        .await
        .unwrap();

    let stale = receive_now(&first, 1).await.remove(0);
    let claim_ids: Vec<Vec<u8>> = conn
        .zrange("results:result-claims-idx", 0, -1)
        .await
        .unwrap();
    assert_eq!(claim_ids, [b"result-1\0generation-1".to_vec()]);
    let _: () = conn
        .zadd("results:result-claims-idx", &claim_ids[0], -1)
        .await
        .unwrap();

    assert!(matches!(
        first.renew(&stale.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    assert!(matches!(
        first.ack(&stale.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    assert_eq!(claimed, 1, "a fenced ack leaves the claim in place");

    let redelivered = receive_now(&second, 1).await.remove(0);
    let (stale_result, new_result) = (
        stale.result.as_ref().unwrap(),
        redelivered.result.as_ref().unwrap(),
    );
    assert_eq!(stale_result, new_result);
    assert_ne!(stale.lease, redelivered.lease);

    assert!(matches!(
        first.renew(&stale.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    assert!(matches!(
        first.ack(&stale.lease).await,
        Err(ProducerError::OwnershipLost)
    ));
    second.renew(&redelivered.lease).await.unwrap();
    second.ack(&redelivered.lease).await.unwrap();
    first.ack(&stale.lease).await.unwrap();
}

#[tokio::test]
async fn renew_extends_the_lease() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 19).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", result_record("result-1", "generation-1"))
        .await
        .unwrap();
    let delivery = receive_now(&producer, 1).await.remove(0);

    let old_expiry = (now_millis() + 1_000) as f64;
    let _: () = conn
        .zadd(
            "results:result-claims-idx",
            b"result-1\0generation-1".as_slice(),
            old_expiry,
        )
        .await
        .unwrap();
    producer.renew(&delivery.lease).await.unwrap();
    let renewed: f64 = conn
        .zscore(
            "results:result-claims-idx",
            b"result-1\0generation-1".as_slice(),
        )
        .await
        .unwrap();
    assert!(renewed > old_expiry + 50_000.0, "{renewed} vs {old_expiry}");
}

#[tokio::test]
async fn generations_of_one_id_are_isolated() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 20).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", result_record("shared-id", "generation-1"))
        .await
        .unwrap();
    let _: () = conn
        .lpush("results", result_record("shared-id", "generation-2"))
        .await
        .unwrap();

    let both = receive_now(&producer, 2).await;
    let generations: Vec<&str> = both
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
    assert_eq!(generations, ["generation-1", "generation-2"]);
    producer.ack(&both[0].lease).await.unwrap();
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    assert_eq!(claimed, 1);
    producer.ack(&both[1].lease).await.unwrap();
}

#[tokio::test]
async fn legacy_result_without_token_is_claimed_by_id() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 21).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", r#"{"id":"legacy","payload":"done"}"#)
        .await
        .unwrap();

    let delivery = receive_now(&producer, 1).await.remove(0);
    let result = delivery.result.as_ref().unwrap();
    assert_eq!(result.id.as_str(), "legacy");
    assert_eq!(result.request_token, None);
    let claim_ids: Vec<String> = conn
        .zrange("results:result-claims-idx", 0, -1)
        .await
        .unwrap();
    assert_eq!(claim_ids, ["legacy"]);
    producer.ack(&delivery.lease).await.unwrap();
}

#[tokio::test]
async fn tombstoned_duplicates_are_dropped() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 22).await;
    let mut conn = common::redis_client(port).await;
    let record = result_record("result-1", "generation-1");
    let _: () = conn.lpush("results", &record).await.unwrap();
    let delivery = receive_now(&producer, 1).await.remove(0);
    producer.ack(&delivery.lease).await.unwrap();

    let _: () = conn.lpush("results", &record).await.unwrap();
    let _: () = conn
        .lpush("results", result_record("result-2", "generation-1"))
        .await
        .unwrap();
    let next = receive_now(&producer, 5).await;
    assert_eq!(next.len(), 1, "the acknowledged duplicate is dropped");
    assert_eq!(next[0].result.as_ref().unwrap().id.as_str(), "result-2");
    let pending: u64 = conn.llen("results").await.unwrap();
    assert_eq!(pending, 0);
    producer.ack(&next[0].lease).await.unwrap();

    let _: () = conn.lpush("results", &record).await.unwrap();
    assert_nothing_to_receive(&producer).await;

    let _: () = conn
        .zadd(
            "results:result-ack-tombstones",
            b"result-1\0generation-1".as_slice(),
            -1,
        )
        .await
        .unwrap();
    let _: () = conn.lpush("results", &record).await.unwrap();
    let again = receive_now(&producer, 1).await;
    assert_eq!(
        again[0].result.as_ref().unwrap().id.as_str(),
        "result-1",
        "an expired tombstone no longer suppresses"
    );
    producer.ack(&again[0].lease).await.unwrap();
}

#[tokio::test]
async fn unparsable_results_stay_leased_and_do_not_block_the_route() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 23).await;
    let mut conn = common::redis_client(port).await;
    let _: () = conn
        .lpush("results", result_record("valid", "generation-1"))
        .await
        .unwrap();
    let go_rejected = r#"{"id":"schema-skew","request_token":"gen-9","status_code":"not-a-number","payload":"invalid"}"#;
    let lua_rejected = r#"{"id":123,"payload":"invalid"}"#;
    let _: () = conn
        .rpush("results", &[go_rejected, lua_rejected])
        .await
        .unwrap();

    let deliveries = receive_now(&producer, 3).await;
    assert_eq!(deliveries.len(), 3);
    let unparsable: Vec<_> = deliveries[..2]
        .iter()
        .map(|d| d.result.as_ref().unwrap_err())
        .collect();
    assert_eq!(unparsable[0].raw, lua_rejected.as_bytes());
    assert_eq!(unparsable[0].id, None);
    assert_eq!(unparsable[1].raw, go_rejected.as_bytes());
    assert_eq!(
        unparsable[1].id.as_ref().map(RequestId::as_str),
        Some("schema-skew"),
        "a record the script parsed keeps its identity"
    );
    assert_eq!(
        unparsable[1].request_token.as_ref().map(|t| t.as_str()),
        Some("gen-9")
    );
    for bad in &unparsable {
        assert!(matches!(bad.reason, UnparsableReason::Json(_)));
    }
    assert_eq!(deliveries[2].result.as_ref().unwrap().id.as_str(), "valid");
    producer.ack(&deliveries[2].lease).await.unwrap();

    let claimed: Vec<String> = conn.hvals("results:result-claimed").await.unwrap();
    assert_eq!(claimed.len(), 2);
    assert!(
        claimed.contains(&go_rejected.to_owned()) && claimed.contains(&lua_rejected.to_owned())
    );

    let claim_ids: Vec<Vec<u8>> = conn
        .zrange("results:result-claims-idx", 0, -1)
        .await
        .unwrap();
    for claim_id in &claim_ids {
        let _: () = conn
            .zadd("results:result-claims-idx", claim_id, -1)
            .await
            .unwrap();
    }
    let redelivered = receive_now(&producer, 5).await;
    assert_eq!(redelivered.len(), 2, "expired unparsable claims come back");
    assert!(redelivered.iter().all(|d| d.result.is_err()));

    for delivery in &redelivered {
        producer.ack(&delivery.lease).await.unwrap();
    }
    let claimed: u64 = conn.hlen("results:result-claimed").await.unwrap();
    assert_eq!(claimed, 0, "acking an unparsable record drops it");
}

#[tokio::test]
async fn routes_are_isolated() {
    let (_redis, port) = start_redis(&[]).await;
    let owners = SequentialTokens::shared(24);
    let alpha = producer(port, owners.clone(), |c| {
        c.result_queue = QueueName::new("results:$alpha").unwrap();
    })
    .await;
    let beta = producer(port, owners, |c| {
        c.result_queue = QueueName::new("results:$beta").unwrap();
    })
    .await;
    let mut conn = common::redis_client(port).await;

    let alpha_request = request("alpha-request", None);
    submit(&alpha, std::slice::from_ref(&alpha_request)).await;
    submit(&beta, &[request("beta-request", None)]).await;
    let routes: Vec<(String, String)> = members(&mut conn, "requests")
        .await
        .into_iter()
        .map(|(e, _)| {
            (
                e["data"]["id"].as_str().unwrap().to_owned(),
                e["internal"]["result_queue_name"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        })
        .collect();
    assert!(routes.contains(&("alpha-request".into(), "results:$alpha".into())));
    assert!(routes.contains(&("beta-request".into(), "results:$beta".into())));

    let _: () = conn
        .lpush(
            "results:$alpha",
            result_record("alpha-request", alpha_request.token.as_str()),
        )
        .await
        .unwrap();
    let _: () = conn
        .lpush("results:$beta", result_record("beta", "token-beta"))
        .await
        .unwrap();
    let alpha_delivery = receive_now(&alpha, 5).await;
    let beta_delivery = receive_now(&beta, 5).await;
    assert_eq!(alpha_delivery.len(), 1);
    assert_eq!(
        alpha_delivery[0]
            .result
            .as_ref()
            .unwrap()
            .request_token
            .as_ref(),
        Some(&alpha_request.token)
    );
    assert_eq!(
        beta_delivery[0].result.as_ref().unwrap().id.as_str(),
        "beta"
    );
    alpha.ack(&alpha_delivery[0].lease).await.unwrap();
    beta.ack(&beta_delivery[0].lease).await.unwrap();
}

#[tokio::test]
async fn depth_counts_pending_requests_and_results() {
    let (_redis, port) = start_redis(&[]).await;
    let producer = default_producer(port, 25).await;
    let mut conn = common::redis_client(port).await;
    submit(
        &producer,
        &[request("a", None), request("b", None), request("c", None)],
    )
    .await;
    let _: () = conn
        .lpush("results", result_record("x", "t1"))
        .await
        .unwrap();
    let _: () = conn
        .lpush("results", result_record("y", "t2"))
        .await
        .unwrap();

    let depth = producer.depth().await.unwrap();
    assert_eq!((depth.pending_requests, depth.pending_results), (3, 2));
    let leased = receive_now(&producer, 1).await;
    assert_eq!(producer.depth().await.unwrap().pending_results, 1);
    producer.ack(&leased[0].lease).await.unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn open_checks_config_and_credentials() {
    let (_redis, port) = start_redis(&["--requirepass", "producer-secret"]).await;
    let owners = SequentialTokens::shared(26);
    let open = |url: String, configure: fn(&mut RedisConfig)| {
        let mut config = RedisConfig::new(url, QueueName::new("results").unwrap());
        configure(&mut config);
        RedisProducer::open(config, SystemClock, owners.clone())
    };

    let unauthenticated = open(format!("redis://127.0.0.1:{port}/0"), |_| {}).await;
    match unauthenticated {
        Err(OpenError::Redis(error)) => assert!(error.to_string().contains("NOAUTH"), "{error}"),
        other => panic!("{other:?}"),
    }
    let authenticated = open(
        format!("redis://default:producer-secret@127.0.0.1:{port}/0"),
        |_| {},
    )
    .await
    .unwrap();
    assert_enqueued(
        &authenticated
            .submit_many(&[request("auth-test", Some(r#"{"test":true}"#))])
            .await
            .unwrap(),
    );

    for (field, configure) in [
        (
            "lease_ttl",
            (|c: &mut RedisConfig| c.lease_ttl = Duration::ZERO) as fn(&mut RedisConfig),
        ),
        ("reclaim_interval", |c: &mut RedisConfig| {
            c.reclaim_interval = Duration::ZERO;
        }),
        ("response_timeout", |c: &mut RedisConfig| {
            c.response_timeout = Duration::ZERO;
        }),
    ] {
        match open(
            format!("redis://default:producer-secret@127.0.0.1:{port}/0"),
            configure,
        )
        .await
        {
            Err(OpenError::Config(error)) => {
                assert_eq!(error.to_string(), format!("{field} must be positive"));
            }
            other => panic!("{field}: {other:?}"),
        }
    }
    assert!(matches!(
        open("not a url".into(), |_| {}).await,
        Err(OpenError::Redis(_))
    ));
}
