//! The Files routes end to end: uploads, downloads, listing, deletion,
//! limits, aborted uploads and tenant isolation.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures::StreamExt as _;
use reqwest::{Body, multipart};
use serde_json::Value;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::common::{
    Gateway, Options, Postgres, assert_error, envelope, error_of, eventually, json,
};

/// Deterministic content: byte `i` is a function of `i`.
fn pattern(offset: usize, len: usize) -> Vec<u8> {
    (offset..offset + len)
        .map(|i| u8::try_from((i * 31 + i / 251) % 256).unwrap())
        .collect()
}

/// A request body of `total` pattern bytes in 64 KiB chunks without a
/// length, counting the bytes handed to the client.
fn counted_stream(total: usize, sent: Arc<AtomicUsize>) -> Body {
    const CHUNK: usize = 64 * 1024;
    let chunks = (0..total.div_ceil(CHUNK)).map(move |n| {
        let offset = n * CHUNK;
        let len = CHUNK.min(total - offset);
        (offset, len)
    });
    Body::wrap_stream(futures::stream::iter(chunks).map(move |(offset, len)| {
        sent.fetch_add(len, Ordering::SeqCst);
        Ok::<_, Infallible>(Bytes::from(pattern(offset, len)))
    }))
}

/// Ids of a list response.
fn ids(list: &Value) -> Vec<String> {
    list["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn file_routes_round_trip() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let content = b"{\"a\":1}\n{\"b\":2}\n".to_vec();

    let file = gateway
        .upload("t1", "batch", "input.jsonl", content.clone())
        .await;
    let id = file["id"].as_str().unwrap().to_owned();
    assert!(id.starts_with("file-") && id.len() == 37, "{id}");
    assert_eq!(file["object"], "file");
    assert_eq!(file["bytes"], content.len());
    assert_eq!(file["filename"], "input.jsonl");
    assert_eq!(file["purpose"], "batch");
    assert_eq!(file["status"], "processed");
    assert!(file["created_at"].as_i64().unwrap() > 1_700_000_000);
    let expires_at = file["expires_at"].as_i64().unwrap();
    assert_eq!(
        expires_at - file["created_at"].as_i64().unwrap(),
        90 * 24 * 3600,
        "the Go gateway's default lifetime"
    );

    let retrieved = json(
        gateway
            .get("t1", &format!("/v1/files/{id}"))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(retrieved, file);

    let list = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    assert_eq!(list["object"], "list");
    assert_eq!(list["data"], serde_json::json!([file.clone()]));
    assert_eq!(list["first_id"], id.as_str());
    assert_eq!(list["last_id"], id.as_str());
    assert_eq!(list["has_more"], false);

    let filtered = json(
        gateway
            .get("t1", "/v1/files?purpose=assistants")
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(filtered["data"], serde_json::json!([]));

    let download = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(download.status(), 200);
    let header = |name: &str| {
        download
            .headers()
            .get(name)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(header("content-type"), "application/octet-stream");
    assert_eq!(header("content-length"), content.len().to_string());
    assert_eq!(
        header("content-disposition"),
        "attachment; filename=\"input.jsonl\"; filename*=UTF-8''input.jsonl"
    );
    assert_eq!(download.bytes().await.unwrap().as_ref(), content.as_slice());

    let deleted = json(
        gateway
            .delete("t1", &format!("/v1/files/{id}"))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(
        deleted,
        serde_json::json!({"id": id, "object": "file", "deleted": true})
    );
    for path in [format!("/v1/files/{id}"), format!("/v1/files/{id}/content")] {
        assert_error(
            gateway.get("t1", &path).send().await.unwrap(),
            404,
            "invalid_request_error",
            &format!("No such File object: {id}"),
            Some("id"),
        )
        .await;
    }
    assert_error(
        gateway
            .delete("t1", &format!("/v1/files/{id}"))
            .send()
            .await
            .unwrap(),
        404,
        "invalid_request_error",
        &format!("No such File object: {id}"),
        Some("id"),
    )
    .await;
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_fields_and_headers() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            default_expires_after: Some(86_400),
            ..Options::default()
        },
    )
    .await;

    let defaulted = gateway
        .upload("t1", "user_data", "a.txt", b"x".to_vec())
        .await;
    assert_eq!(
        defaulted["expires_at"].as_i64().unwrap() - defaulted["created_at"].as_i64().unwrap(),
        86_400
    );

    let form = multipart::Form::new()
        .part(
            "file",
            multipart::Part::bytes(b"hello".to_vec()).file_name("r\u{e9}sum\u{e9} \"1\".txt"),
        )
        .text("purpose", "batch")
        .text("expires_after[anchor]", "created_at")
        .text("expires_after[seconds]", "3600");
    let file = json(
        gateway
            .post("t1", "/v1/files")
            .multipart(form)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(
        file["expires_at"].as_i64().unwrap() - file["created_at"].as_i64().unwrap(),
        3600
    );
    assert_eq!(file["filename"], "r\u{e9}sum\u{e9} \"1\".txt");
    let id = file["id"].as_str().unwrap();
    let download = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        download.headers()["content-disposition"].to_str().unwrap(),
        "attachment; filename=\"r_sum_ _1_.txt\"; filename*=UTF-8''r%C3%A9sum%C3%A9%20%221%22.txt"
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_validation_errors() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file = || multipart::Part::bytes(b"x".to_vec()).file_name("a.jsonl");
    let cases: Vec<(multipart::Form, &str, Option<&str>)> = vec![
        (
            multipart::Form::new().text("purpose", "batch"),
            "Missing required parameter: 'file'.",
            Some("file"),
        ),
        (
            multipart::Form::new().part("file", file()),
            "Missing required parameter: 'purpose'.",
            Some("purpose"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .text("color", "blue")
                .part("file", file()),
            "Unrecognized request argument supplied: color",
            Some("color"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .text("purpose", "batch")
                .part("file", file()),
            "The parameter 'purpose' must appear once.",
            Some("purpose"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .part("file", file())
                .part("file", file()),
            "The parameter 'file' must appear once.",
            Some("file"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "nope")
                .part("file", file()),
            "invalid `purpose`: unsupported purpose `nope`",
            Some("purpose"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .text("expires_after[anchor]", "created_at")
                .part("file", file()),
            "expires_after[anchor] and expires_after[seconds] must be provided together.",
            Some("expires_after[seconds]"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .text("expires_after[anchor]", "last_active_at")
                .text("expires_after[seconds]", "3600")
                .part("file", file()),
            "invalid `expires_after[anchor]`: unsupported anchor `last_active_at`; the only anchor is `created_at`",
            Some("expires_after[anchor]"),
        ),
        (
            multipart::Form::new()
                .text("purpose", "batch")
                .text("expires_after[anchor]", "created_at")
                .text("expires_after[seconds]", "60")
                .part("file", file()),
            "invalid `expires_after[seconds]`: must be between 3600 and 2592000",
            Some("expires_after[seconds]"),
        ),
    ];
    let mut expected = Vec::new();
    let mut actual = Vec::new();
    for (form, message, param) in cases {
        expected.push((400, envelope("invalid_request_error", message, param)));
        actual.push(
            error_of(
                gateway
                    .post("t1", "/v1/files")
                    .multipart(form)
                    .send()
                    .await
                    .unwrap(),
            )
            .await,
        );
    }
    assert_eq!(actual, expected);

    let response = gateway
        .post("t1", "/v1/files")
        .header("content-type", "multipart/form-data; boundary=x")
        .body("--x\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch")
        .send()
        .await
        .unwrap();
    let body = json(response, 400).await;
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("The multipart form is malformed: "),
        "{body}"
    );
    let response = gateway
        .post("t1", "/v1/files")
        .json(&serde_json::json!({"purpose": "batch"}))
        .send()
        .await
        .unwrap();
    let body = json(response, 400).await;
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("The multipart form is malformed: "),
        "{body}"
    );

    let list = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    assert_eq!(list["data"], serde_json::json!([]));
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn large_upload_streams_both_ways() {
    const SIZE: usize = 48 * 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            max_file_bytes: 64 * 1024 * 1024,
            ..Options::default()
        },
    )
    .await;
    let sent = Arc::new(AtomicUsize::new(0));
    let form = multipart::Form::new().text("purpose", "batch").part(
        "file",
        multipart::Part::stream(counted_stream(SIZE, Arc::clone(&sent))).file_name("big.jsonl"),
    );
    let file = json(
        gateway
            .post("t1", "/v1/files")
            .multipart(form)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(file["bytes"], SIZE);
    let id = file["id"].as_str().unwrap();

    let response = gateway
        .get("t1", &format!("/v1/files/{id}/content"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.content_length(),
        Some(u64::try_from(SIZE).unwrap())
    );
    let mut stream = response.bytes_stream();
    let mut offset = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        assert_eq!(
            chunk.as_ref(),
            pattern(offset, chunk.len()).as_slice(),
            "at {offset}"
        );
        offset += chunk.len();
    }
    assert_eq!(offset, SIZE);
    let metrics = gateway.metrics().await;
    assert!(metrics.contains(&format!("batch_gateway_file_upload_bytes_total {SIZE}")));
    assert!(metrics.contains(&format!("batch_gateway_file_download_bytes_total {SIZE}")));
    gateway.stop().await;
}

/// Whether `bytes` hold a response head and a body of its `content-length`.
fn complete_response(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    head.lines()
        .find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length: ")
                .and_then(|length| length.trim().parse::<usize>().ok())
        })
        .is_some_and(|length| body.len() >= length)
}

/// Send only the head of an upload declaring `length` body bytes and read
/// the response.
async fn declared_length_upload(gateway: &Gateway, length: usize) -> (u16, Value) {
    let address = gateway.api.trim_start_matches("http://").to_owned();
    let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
    let head = format!(
        "POST /v1/files HTTP/1.1\r\nhost: {address}\r\n{}: t1\r\n{}: {}\r\n\
         content-type: multipart/form-data; boundary=b\r\ncontent-length: {length}\r\n\r\n",
        common::TENANT_HEADER,
        common::PROXY_TOKEN_HEADER,
        common::PROXY_TOKEN
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    let mut buffer = vec![0; 8192];
    while !complete_response(&response) {
        let read = stream.read(&mut buffer).await.unwrap();
        assert!(read > 0, "connection closed before the response");
        response.extend_from_slice(&buffer[..read]);
    }
    parse_response(&response)
}

/// The status and JSON body of a raw response.
fn parse_response(bytes: &[u8]) -> (u16, Value) {
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

/// Upload `total` bytes as a chunked multipart body over a raw connection,
/// reading the response while still writing. Returns the status, the JSON
/// body and how many file bytes were written before the server stopped
/// reading.
async fn chunked_upload(gateway: &Gateway, total: usize) -> (u16, Value, usize) {
    const CHUNK: usize = 64 * 1024;
    let address = gateway.api.trim_start_matches("http://").to_owned();
    let stream = tokio::net::TcpStream::connect(&address).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();
    let sent = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&sent);
    let writing = tokio::spawn(async move {
        let head = format!(
            "POST /v1/files HTTP/1.1\r\nhost: {address}\r\n{}: t1\r\n{}: {}\r\n\
             content-type: multipart/form-data; boundary=b\r\ntransfer-encoding: chunked\r\n\r\n",
            common::TENANT_HEADER,
            common::PROXY_TOKEN_HEADER,
            common::PROXY_TOKEN
        );
        writer.write_all(head.as_bytes()).await?;
        let preamble = "--b\r\ncontent-disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n\
             --b\r\ncontent-disposition: form-data; name=\"file\"; filename=\"big.jsonl\"\r\n\r\n";
        writer
            .write_all(format!("{:x}\r\n{preamble}\r\n", preamble.len()).as_bytes())
            .await?;
        let mut offset = 0;
        while offset < total {
            let chunk = pattern(offset, CHUNK);
            writer
                .write_all(format!("{CHUNK:x}\r\n").as_bytes())
                .await?;
            writer.write_all(&chunk).await?;
            writer.write_all(b"\r\n").await?;
            offset += CHUNK;
            counter.store(offset, Ordering::SeqCst);
        }
        writer.write_all(b"8\r\n\r\n--b--\r\n\r\n0\r\n\r\n").await?;
        Ok::<_, std::io::Error>(())
    });
    let mut response = Vec::new();
    let mut buffer = vec![0; 8192];
    while let Ok(read) = reader.read(&mut buffer).await {
        if read == 0 {
            break;
        }
        response.extend_from_slice(&buffer[..read]);
        if complete_response(&response) {
            break;
        }
    }
    writing.abort();
    let (status, body) = parse_response(&response);
    (status, body, sent.load(Ordering::SeqCst))
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_uploads_are_cut_off() {
    const LIMIT: u64 = 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            roles: "[api, gc]",
            max_file_bytes: LIMIT,
            ..Options::default()
        },
    )
    .await;

    let (status, body) = declared_length_upload(&gateway, 4 * 1024 * 1024).await;
    assert_eq!(status, 413);
    assert_eq!(
        body,
        envelope(
            "invalid_request_error",
            &format!(
                "The request body exceeds the limit of {} bytes.",
                LIMIT + 64 * 1024
            ),
            None
        )
    );

    let (status, body, sent) = chunked_upload(&gateway, 64 * 1024 * 1024).await;
    assert_eq!(status, 400);
    assert_eq!(
        body,
        envelope(
            "invalid_request_error",
            "File exceeds the maximum upload size.",
            Some("file")
        )
    );
    assert!(sent < 16 * 1024 * 1024, "the client sent {sent} bytes");

    let list = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    assert_eq!(list["data"], serde_json::json!([]));
    let store = gateway.dir.path().join("store");
    eventually("the rejected upload's bytes to be purged", || {
        let store = store.clone();
        async move { common::TempDir::files_in(&store).is_empty() }
    })
    .await;
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_disconnect_aborts_the_upload_and_frees_quota() {
    const QUOTA: u64 = 2 * 1024 * 1024;
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            roles: "[api, gc]",
            max_file_bytes: QUOTA,
            tenant_quota_bytes: QUOTA,
            ..Options::default()
        },
    )
    .await;
    let sent = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&sent);
    let first = futures::stream::iter([Ok::<_, Infallible>(Bytes::from(pattern(0, 1024 * 1024)))])
        .inspect(move |chunk| {
            if let Ok(bytes) = chunk {
                counter.fetch_add(bytes.len(), Ordering::SeqCst);
            }
        });
    let body = Body::wrap_stream(first.chain(futures::stream::pending()));
    let form = multipart::Form::new().text("purpose", "batch").part(
        "file",
        multipart::Part::stream(body).file_name("stuck.jsonl"),
    );
    let request = gateway.post("t1", "/v1/files").multipart(form);
    let upload = tokio::spawn(async move { request.send().await });
    eventually("the first megabyte to be sent", || {
        let sent = Arc::clone(&sent);
        async move { sent.load(Ordering::SeqCst) >= 1024 * 1024 }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_error(
        gateway
            .upload_response("t1", "batch", "second.jsonl", vec![b'y'; 1024])
            .await,
        400,
        "invalid_request_error",
        "File storage limit exceeded.",
        Some("file"),
    )
    .await;

    upload.abort();
    assert!(upload.await.unwrap_err().is_cancelled());

    let full = vec![b'z'; usize::try_from(QUOTA).unwrap() - 1024];
    eventually("the aborted upload's quota to be freed", || {
        let gateway = &gateway;
        let full = full.clone();
        async move {
            gateway
                .upload_response("t1", "batch", "full.jsonl", full)
                .await
                .status()
                == 200
        }
    })
    .await;
    let list = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    let data = list["data"].as_array().unwrap();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0]["filename"], "full.jsonl");
    let store = gateway.dir.path().join("store");
    eventually("only the completed file to remain in the store", || {
        let store = store.clone();
        async move { common::TempDir::files_in(&store).len() == 1 }
    })
    .await;
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn file_lists_page_in_both_orders() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let mut uploaded = Vec::new();
    for n in 0..5 {
        let file = gateway
            .upload("t1", "batch", &format!("{n}.jsonl"), vec![b'a'; n + 1])
            .await;
        uploaded.push(file["id"].as_str().unwrap().to_owned());
    }
    let all = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    let newest_first = ids(&all);
    let created: Vec<i64> = all["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["created_at"].as_i64().unwrap())
        .collect();
    assert!(
        created.windows(2).all(|pair| pair[0] >= pair[1]),
        "{created:?}"
    );
    let mut sorted = newest_first.clone();
    sorted.sort();
    uploaded.sort();
    assert_eq!(sorted, uploaded);
    let mut oldest_first = newest_first.clone();
    oldest_first.reverse();

    for (order, expected) in [("desc", &newest_first), ("asc", &oldest_first)] {
        let mut walked = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut path = format!("/v1/files?limit=2&order={order}");
            if let Some(after) = &after {
                path.push_str(&format!("&after={after}"));
            }
            let page = json(gateway.get("t1", &path).send().await.unwrap(), 200).await;
            let page_ids = ids(&page);
            assert!(page_ids.len() <= 2);
            assert_eq!(page["first_id"], page_ids[0].as_str());
            assert_eq!(page["last_id"], page_ids[page_ids.len() - 1].as_str());
            walked.extend(page_ids.clone());
            if page["has_more"] == false {
                break;
            }
            after = page_ids.last().cloned();
        }
        assert_eq!(&walked, expected, "{order}");
    }

    for n in 5..21 {
        gateway
            .upload("t1", "batch", &format!("{n}.jsonl"), vec![b'a'; 1])
            .await;
    }
    let first = json(gateway.get("t1", "/v1/files").send().await.unwrap(), 200).await;
    assert_eq!(ids(&first).len(), 20, "the default limit is 20");
    assert_eq!(first["has_more"], true);

    let cases = [
        (
            "/v1/files?limit=abc",
            400,
            "Invalid value for 'limit': 'abc' is not a valid integer.",
            Some("limit"),
        ),
        (
            "/v1/files?limit=0",
            400,
            "Invalid value for 'limit': limit must be between 1 and 10000",
            Some("limit"),
        ),
        (
            "/v1/files?order=sideways",
            400,
            "Invalid value for 'order': unknown variant `sideways`, expected `asc` or `desc`",
            Some("order"),
        ),
        (
            "/v1/files?after=file-00000000000000000000000000000000",
            404,
            "No such File object for the 'after' cursor.",
            Some("after"),
        ),
        (
            "/v1/files?after=nonsense",
            404,
            "No such File object for the 'after' cursor.",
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
async fn tenants_cannot_see_each_others_files_or_batches() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(&postgres, Options::default()).await;
    let file = gateway
        .upload(
            "alice",
            "batch",
            "a.jsonl",
            common::batch_line("1").into_bytes(),
        )
        .await;
    let file_id = file["id"].as_str().unwrap();
    let batch = gateway.create_batch("alice", file_id).await;
    let batch_id = batch["id"].as_str().unwrap();

    let missing_file = format!("No such File object: {file_id}");
    for request in [
        gateway.get("bob", &format!("/v1/files/{file_id}")),
        gateway.get("bob", &format!("/v1/files/{file_id}/content")),
        gateway.delete("bob", &format!("/v1/files/{file_id}")),
    ] {
        assert_error(
            request.send().await.unwrap(),
            404,
            "invalid_request_error",
            &missing_file,
            Some("id"),
        )
        .await;
    }
    let missing_batch = format!("No such Batch object: {batch_id}");
    for request in [
        gateway.get("bob", &format!("/v1/batches/{batch_id}")),
        gateway.post("bob", &format!("/v1/batches/{batch_id}/cancel")),
    ] {
        assert_error(
            request.send().await.unwrap(),
            404,
            "invalid_request_error",
            &missing_batch,
            Some("id"),
        )
        .await;
    }
    for path in ["/v1/files", "/v1/batches"] {
        let list = json(gateway.get("bob", path).send().await.unwrap(), 200).await;
        assert_eq!(list["data"], serde_json::json!([]), "{path}");
    }
    assert_error(
        gateway
            .post("bob", "/v1/batches")
            .json(&serde_json::json!({
                "input_file_id": file_id,
                "endpoint": "/v1/chat/completions",
                "completion_window": "24h",
            }))
            .send()
            .await
            .unwrap(),
        400,
        "invalid_request_error",
        &missing_file,
        Some("input_file_id"),
    )
    .await;
    let still_there = json(
        gateway
            .get("alice", &format!("/v1/files/{file_id}"))
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    assert_eq!(still_there["id"], file_id);
    gateway.stop().await;
}
