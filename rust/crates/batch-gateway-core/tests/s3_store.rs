//! The S3 byte store against SeaweedFS, an S3-compatible server that verifies
//! SigV4 signatures, built through [`S3Settings`].

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{sync::Arc, time::Duration};

use batch_gateway_core::{
    files::store::{
        FileStore as _, FileStoreError,
        cloud::{HttpClientSettings, S3Settings},
        crypto::OpensslCryptoProvider,
    },
    secret::Secret,
};
use bytes::Bytes;
use futures::StreamExt as _;
use object_store::{
    ClientOptions, ObjectStore as _, ObjectStoreExt as _, RetryConfig, aws::AmazonS3Builder,
    path::Path,
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};

const BUCKET: &str = "files";
const ACCESS_KEY: &str = "testkey";
const SECRET_KEY: &str = "testsecret";

const IDENTITIES: &str = r#"{"identities":[{"name":"test","credentials":[{"accessKey":"testkey","secretKey":"testsecret"}],"actions":["Admin","Read","Write","List","Tagging"]}]}"#;

/// A running SeaweedFS with one bucket, and its S3 endpoint. Starting is
/// retried because podman can race another container for a host port.
async fn seaweedfs() -> (ContainerAsync<GenericImage>, String) {
    let mut attempt = 0;
    let container = loop {
        attempt += 1;
        let started = GenericImage::new("chrislusf/seaweedfs", "4.57")
            .with_exposed_port(8333.tcp())
            .with_wait_for(WaitFor::message_on_either_std(format!(
                "created bucket {BUCKET}"
            )))
            .with_copy_to("/etc/s3.json", IDENTITIES.as_bytes().to_vec())
            .with_cmd([
                "mini",
                "-dir=/data",
                "-s3.config=/etc/s3.json",
                &format!("-bucket={BUCKET}"),
            ])
            .with_startup_timeout(Duration::from_secs(120))
            .start()
            .await;
        match started {
            Ok(container) => break container,
            Err(error) if attempt < 3 => {
                eprintln!("retrying seaweedfs start: {error}");
            }
            Err(error) => panic!("seaweedfs did not start: {error}"),
        }
    };
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(8333).await.unwrap();
    (container, format!("http://{host}:{port}"))
}

fn settings(endpoint: &str) -> S3Settings {
    S3Settings {
        bucket: BUCKET.to_owned(),
        region: Some("us-east-1".to_owned()),
        endpoint: Some(endpoint.to_owned()),
        allow_http: true,
        access_key_id: Some(ACCESS_KEY.to_owned()),
        secret_access_key: Some(Secret::new(SECRET_KEY)),
        ..S3Settings::default()
    }
}

#[tokio::test]
async fn s3_store_conformance() {
    let (_container, endpoint) = seaweedfs().await;
    let store = settings(&endpoint).build().unwrap();
    assert_eq!(store.identity().as_str(), "s3://files");
    let multipart_keys = common::conformance(&store).await;

    let raw = raw(&endpoint);
    for key in &multipart_keys {
        let meta = raw.head(&Path::from(key.as_str())).await.unwrap();
        let etag = meta.e_tag.unwrap_or_default();
        assert!(
            etag.trim_matches('"').ends_with("-3"),
            "a three-part multipart upload has a multipart ETag, got {etag}"
        );
    }
    let ranged = raw
        .get_range(
            &Path::from(multipart_keys[0].as_str()),
            8_388_600..8_388_620,
        )
        .await
        .unwrap();
    assert_eq!(ranged.as_ref(), &common::body(8_388_620)[8_388_600..]);

    for key in &multipart_keys {
        store.delete(key).await.unwrap();
        assert!(matches!(
            common::read_all(&store, key).await,
            Err(FileStoreError::NotFound)
        ));
    }
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(raw.list(None))
        .await
        .unwrap();
    assert!(listed.is_empty(), "every object was deleted: {listed:?}");
}

/// The bucket without the byte store's prefix.
fn raw(endpoint: &str) -> object_store::aws::AmazonS3 {
    AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region("us-east-1")
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_access_key_id(ACCESS_KEY)
        .with_secret_access_key(SECRET_KEY)
        .with_crypto_provider(Arc::new(OpensslCryptoProvider))
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_prefix_holds_every_object() {
    let (_container, endpoint) = seaweedfs().await;
    let store = S3Settings {
        prefix: Some("env-1/batch".to_owned()),
        ..settings(&endpoint)
    }
    .build()
    .unwrap();
    assert_eq!(store.identity().as_str(), "s3://files/env-1/batch");
    let key = "t-abc/file-1.jsonl";
    common::write(&store, key, b"line\n", 2).await;
    store.copy(key, "spill/batch_1/input").await.unwrap();
    assert_eq!(common::read_all(&store, key).await.unwrap(), b"line\n");

    let raw = raw(&endpoint);
    let mut listed: Vec<String> = futures::TryStreamExt::try_collect::<Vec<_>>(raw.list(None))
        .await
        .unwrap()
        .into_iter()
        .map(|meta| meta.location.to_string())
        .collect();
    listed.sort();
    assert_eq!(
        listed,
        [
            "env-1/batch/spill/batch_1/input",
            "env-1/batch/t-abc/file-1.jsonl"
        ]
    );
    store.delete(key).await.unwrap();
    store.delete("spill/batch_1/input").await.unwrap();
    let left: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(raw.list(None))
        .await
        .unwrap();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn s3_rejects_bad_credentials() {
    let (_container, endpoint) = seaweedfs().await;
    let store = S3Settings {
        secret_access_key: Some(Secret::new("wrong")),
        ..settings(&endpoint)
    }
    .build()
    .unwrap();
    let key = common::key();
    let mut writer = store.begin_write(&key, 3).await.unwrap();
    writer
        .write_chunk(bytes::Bytes::from_static(b"abc"))
        .await
        .unwrap();
    assert!(
        writer.finish().await.is_err(),
        "a bad signature must not publish"
    );
    assert!(matches!(
        common::read_all(&store, &key).await,
        Err(FileStoreError::ObjectStore(_))
    ));
}

/// Consume a stream of `len` bytes slowly: a pause after every 256 KiB.
async fn consume_slowly<E>(
    mut stream: impl futures::Stream<Item = Result<Bytes, E>> + Unpin,
    pause: Duration,
) -> Result<usize, E> {
    let (mut read, mut since_pause) = (0, 0);
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        read += chunk.len();
        since_pause += chunk.len();
        if since_pause >= 256 * 1024 {
            since_pause = 0;
            tokio::time::sleep(pause).await;
        }
    }
    Ok(read)
}

#[tokio::test]
async fn a_slow_consumer_outlives_any_total_timeout() {
    let (_container, endpoint) = seaweedfs().await;
    let store = S3Settings {
        client: HttpClientSettings {
            read_timeout: Duration::from_secs(1),
            max_retries: 0,
            ..HttpClientSettings::default()
        },
        ..settings(&endpoint)
    }
    .build()
    .unwrap();
    let key = common::key();
    let content = common::body(4 * 1024 * 1024);
    common::write(&store, &key, &content, 1 << 20).await;

    let pause = Duration::from_millis(300);
    let started = tokio::time::Instant::now();
    let read = consume_slowly(store.read(&key).await.unwrap(), pause)
        .await
        .unwrap();
    assert_eq!(read, content.len());
    assert!(
        started.elapsed() > Duration::from_secs(3),
        "the read spanned several read-timeout windows"
    );

    let bounded = AmazonS3Builder::new()
        .with_bucket_name(BUCKET)
        .with_region("us-east-1")
        .with_endpoint(&endpoint)
        .with_access_key_id(ACCESS_KEY)
        .with_secret_access_key(SECRET_KEY)
        .with_client_options(
            ClientOptions::new()
                .with_allow_http(true)
                .with_timeout(Duration::from_secs(2)),
        )
        .with_retry(RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        })
        .with_crypto_provider(Arc::new(OpensslCryptoProvider))
        .build()
        .unwrap();
    let stream = bounded
        .get(&Path::from(key.as_str()))
        .await
        .unwrap()
        .into_stream();
    assert!(
        consume_slowly(stream, pause).await.is_err(),
        "the same read under a whole-request timeout fails"
    );
}
