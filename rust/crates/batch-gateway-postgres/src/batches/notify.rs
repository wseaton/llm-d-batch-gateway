//! Batch notifications over Postgres `LISTEN`/`NOTIFY`.
//!
//! The catalog sends `NOTIFY` in a statement of its own after a batch is
//! created, on [`CREATED_CHANNEL`], and after one moves to `cancelling`, on
//! [`CANCELLED_CHANNEL`]; the payload is the batch ID. The statement
//! changes no rows, so its commit does not wait for a WAL flush while it
//! holds the server's notification queue lock. A [`BatchListener`]
//! holds one `LISTEN` session on a connection of its own and turns each
//! notification into a [`BatchSignals`] hint. Notifications are hints:
//! workers keep polling, and the listener reconnects with backoff after
//! losing its session.
//!
//! ```text
//!  connect + LISTEN ──ok──▶ listening ──notification──▶ hint
//!        ▲   │                 │
//!        │   └─fail─┐          └─session lost─┐
//!        └─backoff──┴─────────────────────────┘
//! ```
//!
//! Every waiter is woken each time a session is established, since batches
//! may have changed while no session was listening.

use std::{sync::Mutex, time::Duration};

use async_trait::async_trait;
use batch_gateway_core::batches::{
    model::BatchId,
    signals::{BatchSignals, SignalSource},
};
use sqlx::{
    PgExecutor, PgPool,
    postgres::{PgConnectOptions, PgListener, PgNotification, PgPoolOptions},
};
use tokio::{sync::watch, task::JoinHandle};

/// Channel notified when a batch is created.
pub const CREATED_CHANNEL: &str = "batch_gateway_batch_created";

/// Channel notified when cancellation of a running batch is requested.
pub const CANCELLED_CHANNEL: &str = "batch_gateway_batch_cancelled";

/// `application_name` of the listener's connection.
pub const LISTENER_APPLICATION_NAME: &str = "batch-gateway-batch-listener";

/// First pause before reconnecting a lost session.
const RETRY_MIN: Duration = Duration::from_millis(100);

/// Longest pause between reconnection attempts.
const RETRY_MAX: Duration = Duration::from_secs(10);

/// Longest wait for a connection to the server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Longest wait for a dropped session's connection to close.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Notify `channel` of `batch` in one statement.
pub(crate) async fn notify<'e>(
    executor: impl PgExecutor<'e>,
    channel: &str,
    batch: &BatchId,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(channel)
        .bind(batch.as_str())
        .execute(executor)
        .await
        .map(|_done| ())
}

/// A `LISTEN` session on both batch channels, kept by a background task
/// until [`Self::close`] or until the listener is dropped.
#[derive(Debug)]
pub struct BatchListener {
    /// Whether a session is listening.
    connected: watch::Receiver<bool>,
    /// Set to stop the task.
    stop: watch::Sender<bool>,
    /// The task, until closed.
    task: Mutex<Option<JoinHandle<()>>>,
}

impl BatchListener {
    /// Listen through connections made with `options`, sending hints to
    /// `signals`. The first session is set up before this returns; when that
    /// fails, the listener keeps retrying in the background while workers
    /// poll.
    pub async fn start(options: &PgConnectOptions, signals: BatchSignals) -> Self {
        let options = options.clone().application_name(LISTENER_APPLICATION_NAME);
        let (connected_tx, connected) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let first = match session(&options).await {
            Ok(session) => Some(session),
            Err(error) => {
                let error = crate::pool::scrub_userinfo(&error.to_string());
                tracing::warn!(error = %error, "batch listener could not connect, polling until it does");
                None
            }
        };
        let task = tokio::spawn(run(Run {
            options,
            signals,
            connected: connected_tx,
            stopped,
            first,
        }));
        Self {
            connected,
            stop,
            task: Mutex::new(Some(task)),
        }
    }
}

#[async_trait]
impl SignalSource for BatchListener {
    fn connected(&self) -> watch::Receiver<bool> {
        self.connected.clone()
    }

    async fn close(&self) {
        self.stop.send_replace(true);
        let task = match self.task.lock() {
            Ok(mut task) => task.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(task) = task
            && let Err(error) = task.await
        {
            tracing::warn!(error = %error, "batch listener task failed");
        }
    }
}

/// One listening session: its dedicated one-connection pool and the
/// listener on it.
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
            tracing::debug!("batch listener connection did not close in time");
        }
    }
}

/// Connect and `LISTEN` on both channels.
async fn session(options: &PgConnectOptions) -> Result<Session, sqlx::Error> {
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
        listener
            .listen_all([CREATED_CHANNEL, CANCELLED_CHANNEL])
            .await?;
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
    /// Where hints go.
    signals: BatchSignals,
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

/// Turn `notification` into a hint.
fn hint(signals: &BatchSignals, notification: &PgNotification) {
    match notification.channel() {
        CREATED_CHANNEL => signals.notify_created(),
        CANCELLED_CHANNEL => signals.notify_cancelled(notification.payload().parse().ok()),
        _ => signals.notify_all(),
    }
}

/// Keep a session listening until stopped, reconnecting with exponential
/// backoff.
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
                    attempt = session(&run.options) => attempt,
                };
                match attempt {
                    Ok(session) => {
                        tracing::info!("batch listener reconnected");
                        session
                    }
                    Err(error) => {
                        let error = crate::pool::scrub_userinfo(&error.to_string());
                        tracing::debug!(error = %error, retry_ms = retry.as_millis(), "batch listener reconnect failed");
                        continue;
                    }
                }
            }
        };
        retry = RETRY_MIN;
        run.connected.send_replace(true);
        run.signals.notify_all();
        let Session { pool, mut listener } = session;
        let lost = loop {
            tokio::select! {
                biased;
                () = stop_requested(&mut run.stopped) => break None,
                received = listener.try_recv() => match received {
                    Ok(Some(notification)) => hint(&run.signals, &notification),
                    Ok(None) => break Some("connection lost".to_owned()),
                    Err(error) => break Some(crate::pool::scrub_userinfo(&error.to_string())),
                },
            }
        };
        run.connected.send_replace(false);
        Session { pool, listener }.close().await;
        match lost {
            None => return,
            Some(error) => {
                tracing::warn!(error = %error, "batch listener lost its session, polling until it reconnects");
            }
        }
    }
}
