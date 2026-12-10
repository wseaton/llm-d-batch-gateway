//! Result notifications of the Postgres transport.
//!
//! An llm-d-async worker with `notify_results` sends one notification per result route in each
//! transaction that writes results, on the channel [`result_channel`] names, with an empty
//! payload. A [`ResultListener`] holds one `LISTEN` session for a route on a connection of its
//! own and turns every notification on it, whatever its payload, into a wake-up of the
//! receivers waiting on [`ResultListener::waker`]. Notifications are hints: receivers keep
//! polling, and the listener reconnects with backoff after losing its session.
//!
//! ```text
//!  connect + LISTEN ──ok──▶ listening ──notification──▶ wake receivers
//!        ▲   │                 │
//!        │   └─fail─┐          └─session lost─┐
//!        └─backoff──┴─────────────────────────┘
//! ```
//!
//! Receivers are also woken each time a session is established, since results may have been
//! written while no session was listening.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Prefix of every result channel.
const CHANNEL_PREFIX: &str = "async_results_";

/// Bytes of the route digest kept in the channel name.
const DIGEST_BYTES: usize = 16;

/// `application_name` of the listener's connection.
pub const LISTENER_APPLICATION_NAME: &str = "llm-d-async-producer-result-listener";

/// First pause before reconnecting a lost session.
const RETRY_MIN: Duration = Duration::from_millis(100);

/// Longest pause between reconnection attempts.
const RETRY_MAX: Duration = Duration::from_secs(10);

/// Longest wait for a connection to the server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Longest wait for a dropped session's connection to close.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// The notification channel of result route `route`: `async_results_` followed by the first 32
/// lowercase hex digits of the SHA-256 of the route's UTF-8 bytes.
#[must_use]
pub fn result_channel(route: &str) -> String {
    let digest = openssl::sha::sha256(route.as_bytes());
    let mut channel = String::with_capacity(CHANNEL_PREFIX.len() + DIGEST_BYTES * 2);
    channel.push_str(CHANNEL_PREFIX);
    if let Some(prefix) = digest.get(..DIGEST_BYTES) {
        crate::wire::push_hex(&mut channel, prefix);
    }
    channel
}

/// A `LISTEN` session on one result route's channel, kept by a background task until
/// [`Self::close`] or until the listener is dropped.
#[derive(Debug)]
pub(crate) struct ResultListener {
    /// Generation counter bumped on every notification and every new session.
    wake: Arc<watch::Sender<u64>>,
    /// Whether a session is listening.
    connected: watch::Receiver<bool>,
    /// Set to stop the task.
    stop: watch::Sender<bool>,
    /// The task, until closed.
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ResultListener {
    /// Listen on the channel of `route` through connections made with `options`. The first
    /// session is set up before this returns; when that fails, the listener keeps retrying in
    /// the background while receivers poll.
    pub(crate) async fn start(options: &PgConnectOptions, route: &str) -> Self {
        let options = options.clone().application_name(LISTENER_APPLICATION_NAME);
        let channel = result_channel(route);
        let wake = Arc::new(watch::Sender::new(0_u64));
        let (connected_tx, connected) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let first = match session(&options, &channel).await {
            Ok(session) => Some(session),
            Err(error) => {
                tracing::warn!(channel = %channel, error = %error, "result listener could not connect, polling until it does");
                None
            }
        };
        let task = tokio::spawn(run(Run {
            options,
            channel,
            wake: Arc::clone(&wake),
            connected: connected_tx,
            stopped,
            first,
        }));
        Self {
            wake,
            connected,
            stop,
            task: Mutex::new(Some(task)),
        }
    }

    /// A receiver that sees a change at the next notification or new session. Take it before
    /// reading results, so a notification that lands during the read is not missed.
    pub(crate) fn waker(&self) -> watch::Receiver<u64> {
        self.wake.subscribe()
    }

    /// Whether a session is listening, updated as sessions come and go.
    pub(crate) fn connected(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }

    /// Stop the task and close its session. Later calls do nothing.
    pub(crate) async fn close(&self) {
        self.stop.send_replace(true);
        let task = match self.task.lock() {
            Ok(mut task) => task.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(task) = task
            && let Err(error) = task.await
        {
            tracing::warn!(error = %error, "result listener task failed");
        }
    }
}

/// One listening session: its dedicated one-connection pool and the listener on it.
struct Session {
    /// The pool holding the session's connection.
    pool: PgPool,
    /// The listener.
    listener: PgListener,
}

impl Session {
    /// Drop the listener and close its connection.
    async fn close(self) {
        let Self { pool, listener } = self;
        drop(listener);
        if tokio::time::timeout(CLOSE_TIMEOUT, pool.close())
            .await
            .is_err()
        {
            tracing::debug!("result listener connection did not close in time");
        }
    }
}

/// Connect and `LISTEN` on `channel`.
async fn session(options: &PgConnectOptions, channel: &str) -> Result<Session, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .max_lifetime(None)
        .idle_timeout(None)
        .acquire_timeout(CONNECT_TIMEOUT)
        .connect_with(options.clone())
        .await?;
    let listened = async {
        let mut listener = PgListener::connect_with(&pool).await?;
        listener.eager_reconnect(false);
        listener.listen(channel).await?;
        Ok::<_, sqlx::Error>(listener)
    }
    .await;
    match listened {
        Ok(listener) => Ok(Session { pool, listener }),
        Err(error) => {
            pool.close().await;
            Err(error)
        }
    }
}

/// What the listener task owns.
struct Run {
    /// Connection settings of every session.
    options: PgConnectOptions,
    /// The channel listened on.
    channel: String,
    /// Bumped on every notification and new session.
    wake: Arc<watch::Sender<u64>>,
    /// Whether a session is listening.
    connected: watch::Sender<bool>,
    /// Turns true, or closes, to stop the task.
    stopped: watch::Receiver<bool>,
    /// The session set up before the task started, if any.
    first: Option<Session>,
}

/// Resolve once a stop is requested or the listener is dropped.
async fn stop_requested(stopped: &mut watch::Receiver<bool>) {
    while !*stopped.borrow_and_update() {
        if stopped.changed().await.is_err() {
            return;
        }
    }
}

/// Wake every waiting receiver.
fn wake_all(wake: &watch::Sender<u64>) {
    wake.send_modify(|generation| *generation = generation.wrapping_add(1));
}

/// Keep a session listening until stopped, reconnecting with exponential backoff.
async fn run(mut run: Run) {
    let mut retry = RETRY_MIN;
    let mut next = run.first.take();
    loop {
        let session = match next.take() {
            Some(session) => session,
            None => {
                tokio::select! {
                    biased;
                    () = stop_requested(&mut run.stopped) => return,
                    () = tokio::time::sleep(retry) => {}
                }
                retry = retry.saturating_mul(2).min(RETRY_MAX);
                let attempt = tokio::select! {
                    biased;
                    () = stop_requested(&mut run.stopped) => return,
                    attempt = session(&run.options, &run.channel) => attempt,
                };
                match attempt {
                    Ok(session) => {
                        tracing::info!(channel = %run.channel, "result listener reconnected");
                        session
                    }
                    Err(error) => {
                        tracing::debug!(channel = %run.channel, error = %error, retry_ms = retry.as_millis(), "result listener reconnect failed");
                        continue;
                    }
                }
            }
        };
        retry = RETRY_MIN;
        run.connected.send_replace(true);
        wake_all(&run.wake);
        let Session { pool, mut listener } = session;
        let lost = loop {
            tokio::select! {
                biased;
                () = stop_requested(&mut run.stopped) => break None,
                received = listener.try_recv() => match received {
                    Ok(Some(_notification)) => wake_all(&run.wake),
                    Ok(None) => break Some("connection lost".to_owned()),
                    Err(error) => break Some(error.to_string()),
                },
            }
        };
        run.connected.send_replace(false);
        Session { pool, listener }.close().await;
        match lost {
            None => return,
            Some(error) => {
                tracing::warn!(channel = %run.channel, error = %error, "result listener lost its session, polling until it reconnects");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::sql::notify::result_channel;

    #[test]
    fn channel_names_follow_the_worker_contract() {
        assert_eq!(
            result_channel("result-sql"),
            "async_results_6b958c756adc62e636a41524017f9535"
        );
        let long = "r".repeat(10_000);
        assert_eq!(result_channel(&long).len(), 14 + 32);
        assert!(
            result_channel("Résultats/ü")
                .trim_start_matches("async_results_")
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
        );
        assert_ne!(result_channel("a"), result_channel("b"));
    }
}
