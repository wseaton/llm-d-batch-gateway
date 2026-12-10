//! HTTP listeners: an accept loop over hyper-util with a connection cap,
//! header read and keep-alive timeouts, optional TLS, and graceful
//! shutdown.
//!
//! ```text
//!   accept loop                        one task per connection
//!   ───────────                        ───────────────────────
//!   wait for a permit ──(cap reached: clients wait in the backlog)
//!   accept ─────────────► [TLS handshake, bounded] ─► hyper auto (h1 / h2)
//!   shutdown: stop accepting,          graceful shutdown of every connection,
//!   drop the socket                    bounded by the drain timeout
//! ```

use std::{
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use axum::Router;
use hyper_util::{
    rt::{TokioExecutor, TokioIo, TokioTimer},
    server::{conn::auto, graceful::GracefulShutdown},
    service::TowerToHyperService,
};
use openssl::{
    error::ErrorStack,
    pkey::PKey,
    ssl::{AlpnError, Ssl, SslAcceptor, SslMethod, SslVerifyMode, SslVersion, select_next_proto},
    x509::{X509, X509Name},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tokio_openssl::SslStream;

use crate::{
    config::{ConnectionsConfig, TlsConfig, TlsVersion},
    shutdown::Shutdown,
};

/// ALPN protocols offered, in preference order, in wire format.
const ALPN: &[u8] = b"\x02h2\x08http/1.1";

/// Time the accept loop pauses after an accept error other than a
/// connection reset, such as running out of file descriptors.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_secs(1);

/// A TLS setting that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// The OpenSSL server context could not be created.
    #[error("create the TLS context")]
    Context(#[source] ErrorStack),
    /// A certificate or key file could not be read.
    #[error("read {}", path.display())]
    Read {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// The certificate chain file holds no PEM certificate or a malformed
    /// one.
    #[error("load the certificate chain {}", path.display())]
    Certificate {
        /// The file.
        path: PathBuf,
        /// Why it failed; `None` for a file without certificates.
        #[source]
        source: Option<ErrorStack>,
    },
    /// The private key file is not a PEM private key.
    #[error("load the private key {}", path.display())]
    Key {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: ErrorStack,
    },
    /// The private key does not belong to the leaf certificate.
    #[error("the private key does not match the certificate")]
    KeyMismatch,
    /// The client CA file could not be loaded.
    #[error("load the client CA bundle {}", path.display())]
    ClientCa {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: ErrorStack,
    },
}

/// Build the server TLS context of `tls`: the certificate chain and its
/// key, the minimum version, ALPN `h2` then `http/1.1`, and required client
/// certificates when a client CA is configured.
///
/// # Errors
///
/// Returns [`TlsError`] for a file that does not load or a key that does
/// not match the certificate.
pub fn acceptor(tls: &TlsConfig) -> Result<SslAcceptor, TlsError> {
    let mut builder =
        SslAcceptor::mozilla_intermediate_v5(SslMethod::tls_server()).map_err(TlsError::Context)?;
    let certificate_error = |source| TlsError::Certificate {
        path: tls.cert_file.clone(),
        source,
    };
    let key_error = |source| TlsError::Key {
        path: tls.key_file.clone(),
        source,
    };
    let chain = X509::stack_from_pem(&read(&tls.cert_file)?)
        .map_err(|error| certificate_error(Some(error)))?;
    let mut chain = chain.into_iter();
    let leaf = chain.next().ok_or_else(|| certificate_error(None))?;
    let key = PKey::private_key_from_pem(&read(&tls.key_file)?).map_err(key_error)?;
    if !leaf.public_key().is_ok_and(|public| public.public_eq(&key)) {
        return Err(TlsError::KeyMismatch);
    }
    builder
        .set_certificate(&leaf)
        .map_err(|error| certificate_error(Some(error)))?;
    for intermediate in chain {
        builder
            .add_extra_chain_cert(intermediate)
            .map_err(|error| certificate_error(Some(error)))?;
    }
    builder.set_private_key(&key).map_err(key_error)?;
    let min_version = match tls.min_version {
        TlsVersion::Tls12 => SslVersion::TLS1_2,
        TlsVersion::Tls13 => SslVersion::TLS1_3,
    };
    builder
        .set_min_proto_version(Some(min_version))
        .map_err(TlsError::Context)?;
    builder.set_alpn_select_callback(|_ssl, offered| {
        select_next_proto(ALPN, offered).ok_or(AlpnError::NOACK)
    });
    if let Some(client_ca) = &tls.client_ca_file {
        let client_ca_error = |source| TlsError::ClientCa {
            path: client_ca.clone(),
            source,
        };
        builder.set_ca_file(client_ca).map_err(client_ca_error)?;
        builder
            .set_client_ca_list(X509Name::load_client_ca_file(client_ca).map_err(client_ca_error)?);
        builder.set_verify(SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT);
        builder
            .set_session_id_context(b"batch-gateway")
            .map_err(TlsError::Context)?;
    }
    Ok(builder.build())
}

/// The bytes of `path`.
fn read(path: &Path) -> Result<Vec<u8>, TlsError> {
    std::fs::read(path).map_err(|source| TlsError::Read {
        path: path.to_owned(),
        source,
    })
}

/// TLS of a bound listener.
#[derive(Clone)]
pub struct Tls {
    /// The server context.
    pub acceptor: SslAcceptor,
    /// Time a client has to complete the handshake.
    pub handshake_timeout: Duration,
}

/// A bound listener and how it serves connections.
pub struct Listener {
    /// Name used in logs and errors.
    pub name: &'static str,
    /// The bound socket.
    pub socket: TcpListener,
    /// Connection handling.
    pub connections: ConnectionsConfig,
    /// TLS; plaintext when `None`.
    pub tls: Option<Tls>,
}

impl Listener {
    /// Serve `router` until `shutdown`, then stop accepting, ask every
    /// connection to finish its in-flight requests and close, and wait for
    /// them.
    pub async fn serve(self, router: Router, mut shutdown: Shutdown) {
        let Self {
            name,
            socket,
            connections,
            tls,
        } = self;
        let protocols = Arc::new(Protocols::new(&connections));
        let service = TowerToHyperService::new(router);
        let permits = Arc::new(Semaphore::new(
            usize::try_from(connections.max_connections).unwrap_or(usize::MAX),
        ));
        let graceful = GracefulShutdown::new();
        loop {
            let permit = tokio::select! {
                biased;
                () = shutdown.signalled() => break,
                permit = Arc::clone(&permits).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_closed) => break,
                },
            };
            let (stream, peer) = tokio::select! {
                biased;
                () = shutdown.signalled() => break,
                accepted = accept(name, &socket) => match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        accept_failed(name, &error).await;
                        continue;
                    }
                },
            };
            let connection = Connection {
                name,
                peer,
                protocols: Arc::clone(&protocols),
                service: service.clone(),
                watcher: graceful.watcher(),
                _permit: permit,
            };
            tokio::spawn(connection.run(stream, tls.clone()));
        }
        drop(socket);
        tracing::debug!(
            listener = name,
            open = graceful.count(),
            "draining connections"
        );
        graceful.shutdown().await;
    }
}

/// HTTP/1.1 and HTTP/2 connection settings.
struct Protocols {
    /// Serves HTTP/1.1 only.
    http1: auto::Builder<TokioExecutor>,
    /// Serves HTTP/2 only.
    http2: auto::Builder<TokioExecutor>,
    /// Time a plaintext client has to send enough bytes to tell the
    /// protocol apart.
    detect_timeout: Duration,
}

impl Protocols {
    /// The settings of `connections`.
    fn new(connections: &ConnectionsConfig) -> Self {
        let mut builder = auto::Builder::new(TokioExecutor::new());
        builder
            .http1()
            .timer(TokioTimer::new())
            .header_read_timeout(connections.header_read_timeout)
            .keep_alive(true);
        builder
            .http2()
            .timer(TokioTimer::new())
            .keep_alive_interval(
                Some(connections.http2_keep_alive_interval).filter(|interval| !interval.is_zero()),
            )
            .keep_alive_timeout(connections.http2_keep_alive_timeout);
        Self {
            http1: builder.clone().http1_only(),
            http2: builder.http2_only(),
            detect_timeout: connections.header_read_timeout,
        }
    }

    /// The builder of `version`.
    const fn builder(&self, version: HttpVersion) -> &auto::Builder<TokioExecutor> {
        match version {
            HttpVersion::Http1 => &self.http1,
            HttpVersion::Http2 => &self.http2,
        }
    }
}

/// The HTTP version a connection speaks.
#[derive(Clone, Copy, Debug)]
enum HttpVersion {
    /// HTTP/1.x.
    Http1,
    /// HTTP/2.
    Http2,
}

/// The HTTP/2 connection preface.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Time between looks at a plaintext connection that has sent part of the
/// HTTP/2 preface.
const DETECT_POLL: Duration = Duration::from_millis(10);

/// Tell HTTP/2 prior knowledge from HTTP/1.x by peeking at the first bytes
/// of a plaintext connection, without consuming them.
async fn detect(stream: &TcpStream) -> std::io::Result<HttpVersion> {
    let mut start = [0_u8; H2_PREFACE.len()];
    loop {
        stream.readable().await?;
        let read = stream.peek(&mut start).await?;
        let seen = start.get(..read).unwrap_or_default();
        if read == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if !H2_PREFACE.starts_with(seen) {
            return Ok(HttpVersion::Http1);
        }
        if read == H2_PREFACE.len() {
            return Ok(HttpVersion::Http2);
        }
        tokio::time::sleep(DETECT_POLL).await;
    }
}

/// Accept a connection with Nagle's algorithm turned off (`TCP_NODELAY`). A
/// socket that refuses the option is still served.
async fn accept(
    name: &'static str,
    socket: &TcpListener,
) -> std::io::Result<(TcpStream, SocketAddr)> {
    let (stream, peer) = socket.accept().await?;
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(listener = name, peer = %peer, error = %error, "set TCP_NODELAY failed");
    }
    Ok((stream, peer))
}

/// Log an accept error; pause unless it concerns only the one connection.
async fn accept_failed(name: &'static str, error: &std::io::Error) {
    if matches!(
        error.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused
    ) {
        tracing::debug!(listener = name, error = %error, "accept failed");
        return;
    }
    tracing::warn!(listener = name, error = %error, "accept failed, pausing");
    tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
}

/// One accepted connection.
struct Connection {
    /// Listener name.
    name: &'static str,
    /// Client address.
    peer: SocketAddr,
    /// Connection settings.
    protocols: Arc<Protocols>,
    /// The router as a hyper service.
    service: TowerToHyperService<Router>,
    /// Shutdown of this connection.
    watcher: hyper_util::server::graceful::Watcher,
    /// Slot under the connection cap, released when the connection ends.
    _permit: OwnedSemaphorePermit,
}

impl Connection {
    /// Complete the TLS handshake, if any, and serve HTTP until the client
    /// or shutdown closes the connection.
    async fn run(self, stream: TcpStream, tls: Option<Tls>) {
        let Some(tls) = tls else {
            match tokio::time::timeout(self.protocols.detect_timeout, detect(&stream)).await {
                Ok(Ok(version)) => self.serve(stream, version).await,
                Ok(Err(error)) => {
                    tracing::debug!(listener = self.name, peer = %self.peer, error = %error, "connection closed before a request");
                }
                Err(_elapsed) => {
                    tracing::debug!(listener = self.name, peer = %self.peer, "no request within the header read timeout");
                }
            }
            return;
        };
        match handshake(stream, &tls).await {
            Ok(stream) => {
                let version = match stream.ssl().selected_alpn_protocol() {
                    Some(b"h2") => HttpVersion::Http2,
                    _ => HttpVersion::Http1,
                };
                self.serve(stream, version).await;
            }
            Err(error) => {
                tracing::debug!(listener = self.name, peer = %self.peer, error = %error, "TLS handshake failed");
            }
        }
    }

    /// Serve `version` on `stream`.
    async fn serve<I>(self, stream: I, version: HttpVersion)
    where
        I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
    {
        let connection = self
            .protocols
            .builder(version)
            .serve_connection(TokioIo::new(stream), self.service)
            .into_owned();
        if let Err(error) = self.watcher.watch(connection).await {
            tracing::debug!(listener = self.name, peer = %self.peer, error = %error, "connection closed with an error");
        }
    }
}

/// Why a TLS handshake did not complete.
#[derive(Debug, thiserror::Error)]
enum HandshakeError {
    /// The session could not be set up.
    #[error("set up the TLS session")]
    Setup(#[source] ErrorStack),
    /// The client did not finish in time.
    #[error("the client did not complete the handshake in time")]
    TimedOut,
    /// The handshake failed.
    #[error("handshake")]
    Failed(#[source] openssl::ssl::Error),
}

/// Run the server side of the TLS handshake on `stream`.
async fn handshake(stream: TcpStream, tls: &Tls) -> Result<SslStream<TcpStream>, HandshakeError> {
    let ssl = Ssl::new(tls.acceptor.context()).map_err(HandshakeError::Setup)?;
    let mut stream = SslStream::new(ssl, stream).map_err(HandshakeError::Setup)?;
    tokio::time::timeout(tls.handshake_timeout, Pin::new(&mut stream).accept())
        .await
        .map_err(|_elapsed| HandshakeError::TimedOut)?
        .map_err(HandshakeError::Failed)?;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use crate::listener::accept;

    #[tokio::test]
    async fn accepted_connections_have_nagle_turned_off() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let client = TcpStream::connect(address).await.unwrap();
        let (stream, peer) = accept("test", &socket).await.unwrap();
        assert_eq!(peer, client.local_addr().unwrap());
        assert!(stream.nodelay().unwrap());
        assert!(!client.nodelay().unwrap());
    }
}
