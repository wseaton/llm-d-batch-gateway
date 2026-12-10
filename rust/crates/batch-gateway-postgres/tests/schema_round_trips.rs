//! Round trips of a warm start against a real Postgres: with every schema
//! already in place, a gateway running the api and worker roles opens its
//! file, batch and worker catalogs in a fixed number of client requests,
//! counted by a TCP relay in front of the server.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use batch_gateway_core::secret::Secret;
use batch_gateway_postgres::{
    batches::{PostgresBatchCatalog, schema::batches_table, worker::PostgresWorkerCatalog},
    files::{PostgresFileCatalog, schema::files_table},
    pool::{Database, PostgresSettings, SslMode},
    schema::TableName,
};
use common::{Postgres, test_store};
use sqlx::postgres::PgConnectOptions;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf},
    task::JoinSet,
};

/// Client requests of a warm start of the api and worker roles.
const WARM_START_ROUND_TRIPS: u64 = 43;

/// A TCP relay to Postgres that counts client requests: bursts of bytes
/// from the client sent after the server last answered.
struct Relay {
    /// Where clients connect.
    address: SocketAddr,
    /// Client requests across every relayed connection.
    requests: Arc<AtomicU64>,
    /// The accept loop and the relayed connections; dropping it stops them.
    _tasks: JoinSet<()>,
}

impl Relay {
    /// Relay connections to `upstream`.
    async fn start(upstream: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicU64::new(0));
        let mut tasks = JoinSet::new();
        let counter = Arc::clone(&requests);
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let (client, _peer) = listener.accept().await.unwrap();
                let server = TcpStream::connect(&upstream).await.unwrap();
                client.set_nodelay(true).unwrap();
                server.set_nodelay(true).unwrap();
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                let answered = Arc::new(AtomicBool::new(true));
                connections.spawn(forward(
                    client_read,
                    server_write,
                    Arc::clone(&answered),
                    Some(Arc::clone(&counter)),
                ));
                connections.spawn(forward(server_read, client_write, answered, None));
            }
        });
        Self {
            address,
            requests,
            _tasks: tasks,
        }
    }

    /// Client requests since the last call.
    fn take(&self) -> u64 {
        self.requests.swap(0, Ordering::SeqCst)
    }
}

/// Copy `from` to `to`. With `requests`, count a request for each read that
/// follows an answer; without, record that the server answered.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    answered: Arc<AtomicBool>,
    requests: Option<Arc<AtomicU64>>,
) {
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = match from.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        match &requests {
            Some(requests) => {
                if answered.swap(false, Ordering::SeqCst) {
                    requests.fetch_add(1, Ordering::SeqCst);
                }
            }
            None => answered.store(true, Ordering::SeqCst),
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

/// Open the catalogs over `db` as a gateway with the api and worker roles
/// does at startup.
async fn open_catalogs(db: &Database, files: &TableName, batches: &TableName) {
    PostgresFileCatalog::new(db.clone(), files.clone(), u64::MAX >> 1, &test_store())
        .await
        .unwrap();
    PostgresBatchCatalog::new(db.clone(), batches.clone())
        .await
        .unwrap();
    PostgresWorkerCatalog::new(db.clone(), batches.clone())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_warm_start_takes_a_fixed_number_of_round_trips() {
    let postgres = Postgres::start().await;
    let files = files_table(&postgres.table_name("files")).unwrap();
    let batches = batches_table(&postgres.table_name("batches")).unwrap();
    open_catalogs(&postgres.db, &files, &batches).await;

    let options: PgConnectOptions = postgres.url.parse().unwrap();
    let relay = Relay::start(format!("{}:{}", options.get_host(), options.get_port())).await;
    let url = format!("postgres://postgres:postgres@{}/postgres", relay.address);
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        max_connections: 1,
        acquire_timeout: Duration::from_secs(10),
        ..PostgresSettings::new(Secret::new(url))
    }
    .connect()
    .await
    .unwrap();
    relay.take();

    open_catalogs(&db, &files, &batches).await;
    assert_eq!(relay.take(), WARM_START_ROUND_TRIPS);
}
