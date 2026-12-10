//! The HTTP listeners: header read timeout, connection cap, TLS and mutual
//! TLS over HTTP/1.1 and HTTP/2, and graceful shutdown over TLS.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "tests fail loudly"
)]

mod common;

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use futures::StreamExt as _;
use openssl::{
    asn1::Asn1Time,
    bn::{BigNum, MsbOption},
    ec::{EcGroup, EcKey},
    hash::MessageDigest,
    nid::Nid,
    pkey::{PKey, Private},
    rsa::Rsa,
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, ExtendedKeyUsage, KeyUsage, SubjectAlternativeName},
    },
};
use reqwest::{Certificate, Client, Identity, Version};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
};

use crate::common::{Gateway, Options, Postgres, TENANT_HEADER, TempDir, json};

/// A certificate and its key, in PEM.
struct Issued {
    /// The certificate.
    cert: X509,
    /// Its key.
    key: PKey<Private>,
}

impl Issued {
    /// A self-signed CA named `name`.
    fn ca(name: &str) -> Self {
        let key = ec_key();
        let mut builder = certificate_builder(name, &key);
        builder.set_issuer_name(&subject(name)).unwrap();
        builder
            .append_extension(BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        builder
            .append_extension(
                KeyUsage::new()
                    .critical()
                    .key_cert_sign()
                    .crl_sign()
                    .build()
                    .unwrap(),
            )
            .unwrap();
        builder.sign(&key, MessageDigest::sha256()).unwrap();
        Self {
            cert: builder.build(),
            key,
        }
    }

    /// A server certificate for `localhost` and 127.0.0.1.
    fn server(&self) -> Self {
        let key = ec_key();
        let mut builder = certificate_builder("localhost", &key);
        builder.set_issuer_name(self.cert.subject_name()).unwrap();
        let san = SubjectAlternativeName::new()
            .dns("localhost")
            .ip("127.0.0.1")
            .build(&builder.x509v3_context(Some(&self.cert), None))
            .unwrap();
        builder.append_extension(san).unwrap();
        builder
            .append_extension(ExtendedKeyUsage::new().server_auth().build().unwrap())
            .unwrap();
        self.sign(builder, key)
    }

    /// A client certificate named `name`.
    fn client(&self, name: &str) -> Self {
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut builder = certificate_builder(name, &key);
        builder.set_issuer_name(self.cert.subject_name()).unwrap();
        builder
            .append_extension(ExtendedKeyUsage::new().client_auth().build().unwrap())
            .unwrap();
        self.sign(builder, key)
    }

    /// Finish `builder`, signed by this CA.
    fn sign(&self, mut builder: openssl::x509::X509Builder, key: PKey<Private>) -> Self {
        builder
            .append_extension(
                KeyUsage::new()
                    .critical()
                    .digital_signature()
                    .build()
                    .unwrap(),
            )
            .unwrap();
        builder.sign(&self.key, MessageDigest::sha256()).unwrap();
        Self {
            cert: builder.build(),
            key,
        }
    }

    /// The certificate in PEM.
    fn cert_pem(&self) -> Vec<u8> {
        self.cert.to_pem().unwrap()
    }

    /// The key in PKCS #8 PEM.
    fn key_pem(&self) -> Vec<u8> {
        self.key.private_key_to_pem_pkcs8().unwrap()
    }

    /// Write the certificate and key into `dir` as `<name>.pem` and
    /// `<name>.key`.
    fn write(&self, dir: &Path, name: &str) -> (PathBuf, PathBuf) {
        let cert = dir.join(format!("{name}.pem"));
        let key = dir.join(format!("{name}.key"));
        std::fs::write(&cert, self.cert_pem()).unwrap();
        std::fs::write(&key, self.key_pem()).unwrap();
        (cert, key)
    }

    /// A reqwest identity of this certificate.
    fn identity(&self) -> Identity {
        Identity::from_pkcs8_pem(&self.cert_pem(), &self.key_pem()).unwrap()
    }
}

/// A fresh P-256 key.
fn ec_key() -> PKey<Private> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
    PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap()
}

/// The name `CN=<name>`.
fn subject(name: &str) -> openssl::x509::X509Name {
    let mut subject = X509NameBuilder::new().unwrap();
    subject.append_entry_by_nid(Nid::COMMONNAME, name).unwrap();
    subject.build()
}

/// A certificate for `key` named `name`, valid from yesterday to tomorrow.
fn certificate_builder(name: &str, key: &PKey<Private>) -> openssl::x509::X509Builder {
    let mut builder = X509::builder().unwrap();
    builder.set_version(2).unwrap();
    let mut serial = BigNum::new().unwrap();
    serial.rand(128, MsbOption::MAYBE_ZERO, false).unwrap();
    builder
        .set_serial_number(&serial.to_asn1_integer().unwrap())
        .unwrap();
    builder.set_subject_name(&subject(name)).unwrap();
    builder.set_pubkey(key).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let day = 24 * 60 * 60;
    builder
        .set_not_before(&Asn1Time::from_unix(i64::try_from(now - day).unwrap()).unwrap())
        .unwrap();
    builder
        .set_not_after(&Asn1Time::from_unix(i64::try_from(now + day).unwrap()).unwrap())
        .unwrap();
    builder
}

/// A TLS client trusting only `ca`.
fn tls_client(ca: &Issued) -> reqwest::ClientBuilder {
    Client::builder()
        .tls_certs_only([Certificate::from_pem(&ca.cert_pem()).unwrap()])
        .timeout(Duration::from_secs(10))
}

/// `https://localhost:<port>` of `address`.
fn https(address: SocketAddr) -> String {
    format!("https://localhost:{}", address.port())
}

/// The bound API address of `gateway`.
fn api_address(gateway: &Gateway) -> SocketAddr {
    gateway.running.as_ref().unwrap().api_address().unwrap()
}

/// Send a complete `GET /health` on `stream`, keeping the connection open.
async fn send_health(stream: &mut TcpStream) {
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .unwrap();
}

/// Read until the end of a response head; empty when the server closed
/// the connection first.
async fn read_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut byte).await {
            Ok(0) | Err(_) => break,
            Ok(_) => head.push(byte[0]),
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

/// Read until the server closes the connection, returning the bytes read
/// and how long it took.
async fn read_until_closed(stream: &mut TcpStream) -> (Vec<u8>, Duration) {
    let started = Instant::now();
    let mut received = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => received.extend_from_slice(&buffer[..read]),
        }
    }
    (received, started.elapsed())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_slow_to_send_its_request_head_is_disconnected() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            api_settings: "  connections:\n    header_read_timeout: 1\n".to_owned(),
            ..Options::default()
        },
    )
    .await;
    let address = api_address(&gateway);

    let mut partial = TcpStream::connect(address).await.unwrap();
    partial
        .write_all(b"GET /health HTTP/1.1\r\nHost: te")
        .await
        .unwrap();
    let (received, elapsed) =
        tokio::time::timeout(Duration::from_secs(5), read_until_closed(&mut partial))
            .await
            .expect("a partial request head keeps the connection open");
    assert!(
        !String::from_utf8_lossy(&received).contains(" 200 "),
        "{received:?}"
    );
    assert!(elapsed >= Duration::from_millis(800), "{elapsed:?}");

    let mut silent = TcpStream::connect(address).await.unwrap();
    let (received, elapsed) =
        tokio::time::timeout(Duration::from_secs(5), read_until_closed(&mut silent))
            .await
            .expect("a connection that sends nothing stays open");
    assert!(!String::from_utf8_lossy(&received).contains(" 200 "));
    assert!(elapsed >= Duration::from_millis(800), "{elapsed:?}");

    let mut prompt = TcpStream::connect(address).await.unwrap();
    send_health(&mut prompt).await;
    let (received, elapsed) =
        tokio::time::timeout(Duration::from_secs(5), read_until_closed(&mut prompt))
            .await
            .expect("an idle kept-alive connection stays open");
    let received = String::from_utf8(received).unwrap();
    assert!(received.starts_with("HTTP/1.1 200"), "{received}");
    assert_eq!(received.matches("HTTP/1.1").count(), 1, "{received}");
    assert!(
        elapsed >= Duration::from_millis(800),
        "the kept-alive connection closed before the timeout: {elapsed:?}"
    );
    gateway.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_connection_cap_holds_and_frees_slots_on_close() {
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            api_settings: "  connections:\n    max_connections: 2\n    header_read_timeout: 60\n"
                .to_owned(),
            ..Options::default()
        },
    )
    .await;
    let address = api_address(&gateway);
    let first = TcpStream::connect(address).await.unwrap();
    let second = TcpStream::connect(address).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (answered, mut answers) = tokio::sync::mpsc::unbounded_channel();
    for name in ["third", "fourth"] {
        let mut waiting = TcpStream::connect(address).await.unwrap();
        let answered = answered.clone();
        tokio::spawn(async move {
            send_health(&mut waiting).await;
            let head = read_head(&mut waiting).await;
            answered.send((name, head)).unwrap();
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(waiting);
        });
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(1), answers.recv())
            .await
            .is_err(),
        "a connection over the cap was served"
    );

    drop(first);
    let (served, head) = tokio::time::timeout(Duration::from_secs(5), answers.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert!(
        tokio::time::timeout(Duration::from_secs(1), answers.recv())
            .await
            .is_err(),
        "closing one connection freed two slots"
    );

    drop(second);
    let (other, head) = tokio::time::timeout(Duration::from_secs(5), answers.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert_ne!(served, other);
    gateway.stop().await;
}

/// TLS settings of a listener, as YAML indented by two spaces.
fn tls_settings(cert: &Path, key: &Path, client_ca: Option<&Path>) -> String {
    let client_ca = client_ca.map_or(String::new(), |path| {
        format!("    client_ca_file: {}\n", path.display())
    });
    format!(
        "  tls:\n    cert_file: {}\n    key_file: {}\n    handshake_timeout: 1\n{client_ca}",
        cert.display(),
        key.display()
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_serves_http1_and_http2_and_drains_on_shutdown() {
    const SIZE: usize = 8 * 1024 * 1024;
    let certs = TempDir::new();
    let ca = Issued::ca("test-ca");
    let (cert, key) = ca.server().write(certs.path(), "server");
    let settings = tls_settings(&cert, &key, None);
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            max_file_bytes: 16 * 1024 * 1024,
            api_settings: settings.clone(),
            observability_settings: settings,
            ..Options::default()
        },
    )
    .await;
    let api = https(api_address(&gateway));
    let obs = https(gateway.running.as_ref().unwrap().observability_address());

    let http1 = tls_client(&ca).http1_only().build().unwrap();
    let http2 = tls_client(&ca).build().unwrap();
    for (client, version) in [(&http1, Version::HTTP_11), (&http2, Version::HTTP_2)] {
        let response = client
            .get(format!("{api}/v1/files"))
            .header(TENANT_HEADER, "t1")
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.version(), version);
        assert_eq!(json(response, 200).await["object"], "list");
        let ready = client.get(format!("{obs}/ready")).send().await.unwrap();
        assert_eq!(ready.version(), version);
        assert_eq!(ready.status(), 200);
    }

    let plaintext = gateway.api.clone();
    assert!(
        Client::new()
            .get(format!("{plaintext}/health"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .is_err(),
        "a plaintext request to a TLS port got an HTTP response"
    );
    let mut raw = TcpStream::connect(api_address(&gateway)).await.unwrap();
    send_health(&mut raw).await;
    let (received, _elapsed) =
        tokio::time::timeout(Duration::from_secs(5), read_until_closed(&mut raw))
            .await
            .expect("the TLS port kept a plaintext connection open");
    assert!(!received.starts_with(b"HTTP/"), "{received:?}");
    let mut silent = TcpStream::connect(api_address(&gateway)).await.unwrap();
    let (_received, elapsed) =
        tokio::time::timeout(Duration::from_secs(5), read_until_closed(&mut silent))
            .await
            .expect("a client that never starts the handshake stays connected");
    assert!(elapsed >= Duration::from_millis(800), "{elapsed:?}");
    assert_eq!(
        http2
            .get(format!("{api}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        200,
        "failed handshakes leave the listener serving"
    );

    let content: Vec<u8> = (0..SIZE).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let form = reqwest::multipart::Form::new()
        .text("purpose", "batch")
        .part(
            "file",
            reqwest::multipart::Part::bytes(content.clone()).file_name("big.jsonl"),
        );
    let file = json(
        http2
            .post(format!("{api}/v1/files"))
            .header(TENANT_HEADER, "t1")
            .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
            .multipart(form)
            .send()
            .await
            .unwrap(),
        200,
    )
    .await;
    let id = file["id"].as_str().unwrap();
    let response = http2
        .get(format!("{api}/v1/files/{id}/content"))
        .header(TENANT_HEADER, "t1")
        .header(common::PROXY_TOKEN_HEADER, common::PROXY_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.version(), Version::HTTP_2);
    let mut stream = response.bytes_stream();
    let mut received = stream.next().await.unwrap().unwrap().to_vec();
    let stopping = tokio::spawn(gateway.running.take().unwrap().shutdown());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !stopping.is_finished(),
        "shutdown did not wait for the download"
    );
    while let Some(chunk) = stream.next().await {
        received.extend_from_slice(&chunk.unwrap());
    }
    assert!(received == content, "the download was cut short");
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mutual_tls_admits_only_clients_of_the_configured_ca() {
    let certs = TempDir::new();
    let ca = Issued::ca("test-ca");
    let other_ca = Issued::ca("other-ca");
    let (cert, key) = ca.server().write(certs.path(), "server");
    let client_ca = certs.path().join("client-ca.pem");
    std::fs::write(&client_ca, ca.cert_pem()).unwrap();
    let postgres = Postgres::start().await;
    let mut gateway = Gateway::start(
        &postgres,
        Options {
            api_settings: tls_settings(&cert, &key, Some(&client_ca)),
            ..Options::default()
        },
    )
    .await;
    let api = https(api_address(&gateway));

    for client in [tls_client(&ca).http1_only(), tls_client(&ca)] {
        let trusted = client
            .identity(ca.client("tenant-a").identity())
            .build()
            .unwrap();
        let response = trusted.get(format!("{api}/health")).send().await.unwrap();
        assert_eq!(response.status(), 200);
    }

    let untrusted = tls_client(&ca)
        .identity(other_ca.client("intruder").identity())
        .build()
        .unwrap();
    assert!(
        untrusted.get(format!("{api}/health")).send().await.is_err(),
        "a client certificate of another CA was accepted"
    );
    let anonymous = tls_client(&ca).build().unwrap();
    assert!(
        anonymous.get(format!("{api}/health")).send().await.is_err(),
        "a client without a certificate was accepted"
    );
    gateway.stop().await;
}

/// Run `batch-gateway --check` on `text`.
fn check(text: &str) -> std::process::Output {
    let dir = TempDir::new();
    let path = dir.path().join("config.yaml");
    std::fs::write(&path, text).unwrap();
    Command::new(env!("CARGO_BIN_EXE_batch-gateway"))
        .args(["--check"])
        .env("BATCH_GATEWAY_CONFIG", &path)
        .env("BATCH_GATEWAY_PROXY_TOKEN", common::PROXY_TOKEN)
        .env_remove("BATCH_GATEWAY_PROXY_TOKEN_FILE")
        .env_remove("BATCH_GATEWAY_POSTGRES_URL")
        .env_remove("BATCH_GATEWAY_POSTGRES_URL_FILE")
        .output()
        .unwrap()
}

#[test]
fn check_loads_the_tls_files() {
    let certs = TempDir::new();
    let ca = Issued::ca("test-ca");
    let (cert, key) = ca.server().write(certs.path(), "server");
    let (_other_cert, other_key) = ca.server().write(certs.path(), "other");
    let client_ca = certs.path().join("client-ca.pem");
    std::fs::write(&client_ca, ca.cert_pem()).unwrap();
    let missing = certs.path().join("missing.pem");
    let config = |api: String, observability: String| {
        let section = |name: &str, body: String| {
            if body.is_empty() {
                String::new()
            } else {
                format!("{name}:\n{body}")
            }
        };
        format!(
            "roles: [gc]\npostgres:\n  url: postgres://u:p@db/x\nstore:\n  filesystem:\n    root: /tmp/x\n{}{}",
            section("api", api),
            section("observability", observability)
        )
    };

    let valid = tls_settings(&cert, &key, Some(&client_ca));
    let output = check(&config(String::new(), valid.clone()));
    assert!(output.status.success(), "{output:?}");

    let cases = [
        (
            tls_settings(&cert, &other_key, None),
            "the private key does not match the certificate",
        ),
        (tls_settings(&missing, &key, None), "missing.pem"),
        (tls_settings(&cert, &missing, None), "read "),
        (tls_settings(&cert, &cert, None), "load the private key"),
        (
            tls_settings(&cert, &key, Some(&missing)),
            "load the client CA bundle",
        ),
        (tls_settings(&key, &key, None), "load the certificate chain"),
    ];
    for (observability, expected) in cases {
        let output = check(&config(String::new(), observability));
        assert!(!output.status.success(), "{expected}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(
            stderr.contains("configure TLS of the observability listener"),
            "{stderr}"
        );
        assert!(stderr.contains(expected), "{expected}: {stderr}");
    }

    let output = check(&config(tls_settings(&cert, &missing, None), String::new()));
    assert!(
        output.status.success(),
        "the API TLS settings are loaded only when the api role runs: {output:?}"
    );
}
