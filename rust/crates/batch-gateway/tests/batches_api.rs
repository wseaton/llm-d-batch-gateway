//! The Batch routes end to end: creation, validation, listing,
//! cancellation and pass-through header sealing.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use batch_gateway_core::api::body::MALFORMED_JSON_MESSAGE;
use serde_json::{Value, json as object};

use crate::common::{
    Gateway, Options, Postgres, assert_error, batch_line, envelope, error_of, json,
};

/// Upload a batch input file and return its id.
async fn input_file(gateway: &Gateway, tenant: &str) -> String {
    let file = gateway
        .upload(tenant, "batch", "input.jsonl", batch_line("1").into_bytes())
        .await;
    file["id"].as_str().unwrap().to_owned()
}

/// Ids of a list response.
fn ids(list: &Value) -> Vec<String> {
    list["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|batch| batch["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_routes_round_trip() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = input_file(&gateway, "t1").await;
    let response = gateway
        .post("t1", "/v1/batches")
        .json(&object!({
            "input_file_id": file_id,
            "endpoint": "/v1/embeddings",
            "completion_window": "24h",
            "metadata": {"k": "v"},
            "output_expires_after": {"anchor": "created_at", "seconds": 7200},
        }))
        .send()
        .await
        .unwrap();
    let batch = json(response, 200).await;
    let id = batch["id"].as_str().unwrap().to_owned();
    assert!(id.starts_with("batch_") && id.len() == 38, "{id}");
    assert_eq!(batch["object"], "batch");
    assert_eq!(batch["endpoint"], "/v1/embeddings");
    assert_eq!(batch["input_file_id"], file_id.as_str());
    assert_eq!(batch["completion_window"], "24h");
    assert_eq!(batch["status"], "validating");
    assert_eq!(batch["metadata"], object!({"k": "v"}));
    assert_eq!(
        batch["request_counts"],
        object!({"total": 0, "completed": 0, "failed": 0})
    );
    assert_eq!(
        batch["expires_at"].as_i64().unwrap() - batch["created_at"].as_i64().unwrap(),
        24 * 3600
    );
    assert_eq!(batch["output_file_id"], Value::Null);
    assert_eq!(batch["error_file_id"], Value::Null);

    let retrieved = json(
        gateway
            .get("t1", &format!("/v1/batches/{id}"))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(retrieved, batch);
    let list = json(gateway.get("t1", "/v1/batches").send().await.unwrap(), 200).await;
    assert_eq!(list["object"], "list");
    assert_eq!(list["data"], object!([batch]));
    assert_eq!(list["first_id"], id.as_str());
    assert_eq!(list["last_id"], id.as_str());
    assert_eq!(list["has_more"], false);
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_follows_the_batch_status() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = input_file(&gateway, "t1").await;
    let unclaimed = gateway.create_batch("t1", &file_id).await;
    let running = gateway.create_batch("t1", &file_id).await;
    let finished = gateway.create_batch("t1", &file_id).await;
    let id = |batch: &Value| batch["id"].as_str().unwrap().to_owned();
    let cancel = |batch_id: String| {
        gateway
            .post("t1", &format!("/v1/batches/{batch_id}/cancel"))
            .send()
    };

    let cancelled = json(cancel(id(&unclaimed)).await.unwrap(), 200).await;
    assert_eq!(cancelled["status"], "cancelled");
    assert!(cancelled["cancelling_at"].as_i64().is_some());
    assert!(cancelled["cancelled_at"].as_i64().is_some());
    let again = json(cancel(id(&unclaimed)).await.unwrap(), 200).await;
    assert_eq!(again, cancelled);

    Gateway::sql(
        &postgres,
        &format!(
            "UPDATE batch_gateway_batches SET status = 'in_progress', in_progress_at = created_at WHERE id = '{}'",
            id(&running)
        ),
    )
    .await;
    let cancelling = json(cancel(id(&running)).await.unwrap(), 200).await;
    assert_eq!(cancelling["status"], "cancelling");
    assert!(cancelling["cancelling_at"].as_i64().is_some());
    assert_eq!(cancelling["cancelled_at"], Value::Null);
    let still = json(cancel(id(&running)).await.unwrap(), 200).await;
    assert_eq!(still, cancelling);

    for status in ["completed", "failed", "expired", "finalizing"] {
        Gateway::sql(
            &postgres,
            &format!(
                "UPDATE batch_gateway_batches SET status = '{status}', in_progress_at = created_at, \
                 finalizing_at = created_at, completed_at = created_at, failed_at = created_at, \
                 expired_at = created_at WHERE id = '{}'",
                id(&finished)
            ),
        )
        .await;
        assert_error(
            cancel(id(&finished)).await.unwrap(),
            409,
            "invalid_request_error",
            &format!("Cannot cancel a batch with status '{status}'."),
            None,
        )
        .await;
    }
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_creation_errors() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = input_file(&gateway, "t1").await;
    let other = gateway
        .upload("t1", "user_data", "u.txt", b"x".to_vec())
        .await;
    let other_id = other["id"].as_str().unwrap().to_owned();
    let valid = object!({
        "input_file_id": file_id,
        "endpoint": "/v1/chat/completions",
        "completion_window": "24h",
    });
    let with = |key: &str, value: Value| {
        let mut body = valid.clone();
        body[key] = value;
        body
    };
    let without = |key: &str| {
        let mut body = valid.clone();
        body.as_object_mut().unwrap().remove(key);
        body
    };
    let missing_file = "file-0123456789abcdef0123456789abcdef";
    let wrong_purpose = format!(
        "Input file {other_id} has purpose 'user_data'; a batch input file must have purpose 'batch'."
    );
    let cases: Vec<(Value, &str, Option<&str>)> = vec![
        (
            without("input_file_id"),
            "invalid `input_file_id`: required parameter is missing",
            Some("input_file_id"),
        ),
        (
            without("endpoint"),
            "invalid `endpoint`: required parameter is missing",
            Some("endpoint"),
        ),
        (
            without("completion_window"),
            "invalid `completion_window`: required parameter is missing",
            Some("completion_window"),
        ),
        (
            with("color", object!("blue")),
            "Unrecognized request argument supplied: color",
            Some("color"),
        ),
        (
            with("endpoint", object!(42)),
            "Invalid value for 'endpoint': invalid type: integer `42`, expected a string",
            Some("endpoint"),
        ),
        (
            with("endpoint", object!("/v1/fine_tuning")),
            "invalid `endpoint`: unsupported endpoint `/v1/fine_tuning`",
            Some("endpoint"),
        ),
        (
            with("completion_window", object!("400d")),
            "invalid `completion_window`: must be a duration such as `24h` made of whole-number h, m and s components",
            Some("completion_window"),
        ),
        (
            with("completion_window", object!("9999h")),
            "invalid `completion_window`: must be between 1 and 2592000 seconds",
            Some("completion_window"),
        ),
        (
            with("input_file_id", object!(missing_file)),
            "No such File object: file-0123456789abcdef0123456789abcdef",
            Some("input_file_id"),
        ),
        (
            with("input_file_id", object!(other_id.clone())),
            &wrong_purpose,
            Some("input_file_id"),
        ),
        (
            object!([1, 2]),
            "The request body must be a JSON object.",
            None,
        ),
    ];
    let mut expected = Vec::new();
    let mut actual = Vec::new();
    for (body, message, param) in cases {
        expected.push((400, envelope("invalid_request_error", message, param)));
        actual.push(
            error_of(
                gateway
                    .post("t1", "/v1/batches")
                    .json(&body)
                    .send()
                    .await
                    .unwrap(),
            )
            .await,
        );
    }
    assert_eq!(actual, expected);
    assert_error(
        gateway
            .post("t1", "/v1/batches")
            .header("content-type", "application/json")
            .body("{not json")
            .send()
            .await
            .unwrap(),
        400,
        "invalid_request_error",
        MALFORMED_JSON_MESSAGE,
        None,
    )
    .await;
    let padding = "x".repeat(32 * 1024);
    assert_error(
        gateway
            .post("t1", "/v1/batches")
            .json(&with("metadata", object!({"k": padding})))
            .send()
            .await
            .unwrap(),
        413,
        "invalid_request_error",
        "The request body exceeds the limit of 16384 bytes.",
        None,
    )
    .await;
    let list = json(gateway.get("t1", "/v1/batches").send().await.unwrap(), 200).await;
    assert_eq!(list["data"], object!([]));
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_lists_page_newest_first() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = input_file(&gateway, "t1").await;
    let mut created = Vec::new();
    for _ in 0..5 {
        created.push(
            gateway.create_batch("t1", &file_id).await["id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    let all = json(
        gateway
            .get("t1", "/v1/batches?limit=100")
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let newest_first = ids(&all);
    let stamps: Vec<i64> = all["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|batch| batch["created_at"].as_i64().unwrap())
        .collect();
    assert!(
        stamps.windows(2).all(|pair| pair[0] >= pair[1]),
        "{stamps:?}"
    );
    let mut sorted = newest_first.clone();
    sorted.sort();
    created.sort();
    assert_eq!(sorted, created);
    let mut walked = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let path = after.as_ref().map_or_else(
            || "/v1/batches?limit=2".to_owned(),
            |after| format!("/v1/batches?limit=2&after={after}"),
        );
        let page = json(gateway.get("t1", &path).send().await.unwrap(), 200).await;
        let page_ids = ids(&page);
        assert!(!page_ids.is_empty() && page_ids.len() <= 2);
        walked.extend(page_ids.clone());
        if page["has_more"] == false {
            break;
        }
        after = page_ids.last().cloned();
    }
    assert_eq!(walked, newest_first);
    let ignored = json(
        gateway
            .get("t1", "/v1/batches?order=asc&limit=100&unknown=1")
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(ids(&ignored), newest_first);

    let cases = [
        (
            "/v1/batches?limit=101",
            400,
            "Invalid value for 'limit': limit must be between 1 and 100",
            Some("limit"),
        ),
        (
            "/v1/batches?after=batch_00000000000000000000000000000000",
            404,
            "No such Batch object for the 'after' cursor.",
            Some("after"),
        ),
    ];
    let mut expected = Vec::new();
    let mut actual = Vec::new();
    for (path, status, message, param) in cases {
        expected.push((status, envelope("invalid_request_error", message, param)));
        actual.push(error_of(gateway.get("t1", path).send().await.unwrap()).await);
    }
    assert_eq!(actual, expected);
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pass_through_headers_are_sealed_at_rest() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            pass_through_headers: "[X-Upstream-Token]",
            ..Options::default()
        },
    )
    .await;
    let file_id = input_file(&gateway, "t1").await;
    let secret = "very-secret-upstream-token-value";
    let batch = json(
        gateway
            .post("t1", "/v1/batches")
            .header("x-upstream-token", secret)
            .json(&object!({
                "input_file_id": file_id,
                "endpoint": "/v1/chat/completions",
                "completion_window": "24h",
            }))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let stored: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT pass_through_headers FROM batch_gateway_batches WHERE id = $1")
            .bind(batch["id"].as_str().unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    let stored = stored.unwrap();
    assert!(!stored.is_empty());
    assert!(
        !stored
            .windows(secret.len())
            .any(|window| window == secret.as_bytes()),
        "the header value is stored in plaintext"
    );
    pool.close().await;
    gateway.stop().await;
}

/// The stored `(traceparent, tracestate)` of batch `id`.
async fn stored_trace(postgres: &Postgres, id: &str) -> (Option<String>, Option<String>) {
    let pool = sqlx::PgPool::connect(&postgres.url).await.unwrap();
    let stored =
        sqlx::query_as("SELECT traceparent, tracestate FROM batch_gateway_batches WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    stored
}

#[tokio::test(flavor = "multi_thread")]
async fn create_stores_the_client_trace_context_when_spans_are_not_exported() {
    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file_id = input_file(&gateway, "t1").await;
    type Stored = (Option<&'static str>, Option<&'static str>);
    let cases: [(&[(&str, &str)], Stored); 6] = [
        (
            &[
                ("traceparent", PARENT),
                ("tracestate", "a=1"),
                ("tracestate", "b=2"),
            ],
            (Some(PARENT), Some("a=1,b=2")),
        ),
        (
            &[("TraceParent", PARENT), ("tracestate", "Bad Key=1")],
            (Some(PARENT), None),
        ),
        (
            &[("traceparent", "00-garbage"), ("tracestate", "a=1")],
            (None, None),
        ),
        (
            &[("traceparent", PARENT), ("traceparent", PARENT)],
            (None, None),
        ),
        (&[("tracestate", "a=1")], (None, None)),
        (&[], (None, None)),
    ];
    for (headers, expected) in cases {
        let mut request = gateway.post("t1", "/v1/batches").json(&object!({
            "input_file_id": file_id,
            "endpoint": "/v1/chat/completions",
            "completion_window": "24h",
        }));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let batch = json(request.send().await.unwrap(), 200).await;
        let stored = stored_trace(&postgres, batch["id"].as_str().unwrap()).await;
        assert_eq!(
            (stored.0.as_deref(), stored.1.as_deref()),
            expected,
            "{headers:?}"
        );
    }
    gateway.stop().await;
}
