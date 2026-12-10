//! A TCP relay in front of a test Postgres that counts client requests.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use batch_gateway_core::secret::Secret;
use batch_gateway_postgres::pool::{Database, PostgresSettings, SslMode};
use sqlx::postgres::PgConnectOptions;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream, tcp::OwnedReadHalf, tcp::OwnedWriteHalf},
    task::JoinSet,
};

/// A Sync message alone: what a connection ping sends.
const SYNC: [u8; 5] = [b'S', 0, 0, 0, 4];

/// A TCP relay to Postgres that counts client requests: bursts of bytes
/// from the client sent after the server last answered. A burst of a Sync
/// message alone is a ping and counted apart.
pub struct Relay {
    /// Where clients connect.
    address: SocketAddr,
    /// Client requests across every relayed connection.
    requests: Arc<AtomicU64>,
    /// Pings across every relayed connection.
    pings: Arc<AtomicU64>,
    /// The accept loop and the relayed connections; dropping it stops them.
    _tasks: JoinSet<()>,
}

impl Relay {
    /// Relay connections to the server of the connection URL `url`.
    pub async fn start(url: &str) -> Self {
        let options: PgConnectOptions = url.parse().unwrap();
        let upstream = format!("{}:{}", options.get_host(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicU64::new(0));
        let pings = Arc::new(AtomicU64::new(0));
        let mut tasks = JoinSet::new();
        let counters = Counters {
            requests: Arc::clone(&requests),
            pings: Arc::clone(&pings),
        };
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
                    Some(counters.clone()),
                ));
                connections.spawn(forward(server_read, client_write, answered, None));
            }
        });
        Self {
            address,
            requests,
            pings,
            _tasks: tasks,
        }
    }

    /// A pool of one connection through the relay, with the requests and
    /// pings of opening it already taken.
    pub async fn connect(&self) -> Database {
        let url = format!("postgres://postgres:postgres@{}/postgres", self.address);
        let db = PostgresSettings {
            ssl_mode: SslMode::Disable,
            max_connections: 1,
            acquire_timeout: Duration::from_secs(10),
            ..PostgresSettings::new(Secret::new(url))
        }
        .connect()
        .await
        .unwrap();
        self.take();
        self.take_pings(&db).await;
        db
    }

    /// Client requests since the last call.
    pub fn take(&self) -> u64 {
        self.requests.swap(0, Ordering::SeqCst)
    }

    /// Pings since the last call, once every connection of `db` is back in
    /// its pool.
    pub async fn take_pings(&self, db: &Database) -> u64 {
        let pool = db.pool();
        tokio::time::timeout(Duration::from_secs(5), async {
            while pool.num_idle() < usize::try_from(pool.size()).unwrap() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        self.pings.swap(0, Ordering::SeqCst)
    }
}

/// The counters a relayed connection adds to.
#[derive(Clone)]
struct Counters {
    /// Client requests.
    requests: Arc<AtomicU64>,
    /// Pings.
    pings: Arc<AtomicU64>,
}

/// Copy `from` to `to`. With `requests`, count a request for each read that
/// follows an answer; without, record that the server answered.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    answered: Arc<AtomicBool>,
    counters: Option<Counters>,
) {
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = match from.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        let Some(chunk) = buffer.get(..read) else {
            break;
        };
        match &counters {
            Some(counters) => {
                if answered.swap(false, Ordering::SeqCst) {
                    let counter = if chunk == SYNC {
                        &counters.pings
                    } else {
                        &counters.requests
                    };
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            }
            None => answered.store(true, Ordering::SeqCst),
        }
        if to.write_all(chunk).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}
