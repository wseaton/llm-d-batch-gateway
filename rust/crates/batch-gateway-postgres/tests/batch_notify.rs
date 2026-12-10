//! Batch notifications against a real Postgres: what the catalog sends in
//! its create and cancel transactions, and how the listener turns them into
//! hints, reconnects after losing its session, and closes.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog as _, NewBatch},
        model::{BatchId, BatchStatus},
        ownership::{BatchOwnership as _, WorkerId},
        signals::{BatchSignals, SignalSource as _},
    },
    ids::OpensslRandom,
    owner::StateOwner,
    sealing::SealedBytes,
};
use batch_gateway_postgres::batches::{
    PostgresBatchCatalog,
    notify::{BatchListener, CANCELLED_CHANNEL, CREATED_CHANNEL, LISTENER_APPLICATION_NAME},
    worker::PostgresWorkerCatalog,
};
use common::{Postgres, fid, owner};
use sqlx::postgres::PgListener;
use tokio::sync::watch;

const HINT: Duration = Duration::from_secs(5);

fn bid(n: u32) -> BatchId {
    format!("batch_{n:032x}").parse().unwrap()
}

fn new_batch(n: u32, owner: &StateOwner) -> NewBatch {
    NewBatch {
        id: bid(n),
        owner: owner.clone(),
        endpoint: "/v1/chat/completions".parse().unwrap(),
        input_file_id: fid(n),
        completion_window: "24h".parse().unwrap(),
        metadata: None,
        output_expires_after: None,
        sealed_headers: SealedBytes::from_stored(b"sealed".to_vec()),
        trace_context: None,
    }
}

async fn catalogs(pg: &Postgres) -> (PostgresBatchCatalog, PostgresWorkerCatalog) {
    let table = pg.migrated("notify").await.batches;
    let catalog = PostgresBatchCatalog::new(pg.db.clone(), table.clone());
    let worker = PostgresWorkerCatalog::new(pg.db.clone(), table);
    (catalog, worker)
}

/// Every notification `listener` holds, as `(channel, payload)`, waiting
/// `quiet` for each further one.
async fn drain(listener: &mut PgListener, quiet: Duration) -> Vec<(String, String)> {
    let mut received = Vec::new();
    while let Ok(next) = tokio::time::timeout(quiet, listener.recv()).await {
        let notification = next.unwrap();
        received.push((
            notification.channel().to_owned(),
            notification.payload().to_owned(),
        ));
    }
    received
}

/// Backend PIDs of the listener's sessions.
async fn listener_backends(pg: &Postgres) -> Vec<i32> {
    sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE application_name = $1")
        .bind(LISTENER_APPLICATION_NAME)
        .fetch_all(&pg.pool)
        .await
        .unwrap()
}

async fn until_connected(connected: &mut watch::Receiver<bool>, want: bool) {
    tokio::time::timeout(HINT, connected.wait_for(|now| *now == want))
        .await
        .unwrap_or_else(|_elapsed| panic!("listener never became connected={want}"))
        .unwrap();
}

#[tokio::test]
async fn create_and_cancel_notify_in_their_transactions() {
    let pg = Postgres::start().await;
    let (catalog, worker) = catalogs(&pg).await;
    let mut listener = PgListener::connect_with(&pg.pool).await.unwrap();
    listener
        .listen_all([CREATED_CHANNEL, CANCELLED_CHANNEL])
        .await
        .unwrap();
    let alice = owner("t1", "alice");

    catalog.create(&new_batch(1, &alice)).await.unwrap();
    catalog.create(&new_batch(1, &alice)).await.unwrap();
    catalog.create(&new_batch(2, &alice)).await.unwrap();
    assert_eq!(
        drain(&mut listener, Duration::from_millis(300)).await,
        [
            (CREATED_CHANNEL.to_owned(), bid(1).as_str().to_owned()),
            (CREATED_CHANNEL.to_owned(), bid(2).as_str().to_owned()),
        ],
        "an identical retry inserts nothing and notifies nothing"
    );

    let me = WorkerId::generate(&OpensslRandom).unwrap();
    let claimed = worker.claim(&me, Duration::from_secs(60), 1).await.unwrap();
    assert_eq!(claimed[0].info.id, bid(1));
    catalog.request_cancel(&alice, &bid(1)).await.unwrap();
    catalog.request_cancel(&alice, &bid(1)).await.unwrap();
    catalog.request_cancel(&alice, &bid(2)).await.unwrap();
    assert_eq!(
        drain(&mut listener, Duration::from_millis(300)).await,
        [(CANCELLED_CHANNEL.to_owned(), bid(1).as_str().to_owned())],
        "only the move of a claimed batch to cancelling notifies, once; a never-claimed \
         batch is cancelled at once"
    );
}

#[tokio::test]
async fn a_catalog_without_notifications_creates_and_cancels_silently() {
    let pg = Postgres::start().await;
    let (catalog, worker) = catalogs(&pg).await;
    let catalog = catalog.with_notifications(false);
    let mut listener = PgListener::connect_with(&pg.pool).await.unwrap();
    listener
        .listen_all([CREATED_CHANNEL, CANCELLED_CHANNEL])
        .await
        .unwrap();
    let alice = owner("t1", "alice");
    catalog.create(&new_batch(1, &alice)).await.unwrap();
    let me = WorkerId::generate(&OpensslRandom).unwrap();
    let claimed = worker.claim(&me, Duration::from_secs(60), 1).await.unwrap();
    assert_eq!(claimed[0].info.id, bid(1));
    let cancelling = catalog.request_cancel(&alice, &bid(1)).await.unwrap();
    assert_eq!(
        cancelling.map(|batch| batch.status),
        Some(BatchStatus::Cancelling)
    );
    assert_eq!(drain(&mut listener, Duration::from_millis(300)).await, []);

    let notifying = catalog.with_notifications(true);
    notifying.create(&new_batch(2, &alice)).await.unwrap();
    assert_eq!(
        drain(&mut listener, Duration::from_millis(300)).await,
        [(CREATED_CHANNEL.to_owned(), bid(2).as_str().to_owned())]
    );
}

#[tokio::test]
async fn the_listener_turns_notifications_into_hints() {
    let pg = Postgres::start().await;
    let (catalog, worker) = catalogs(&pg).await;
    let signals = BatchSignals::new();
    let listener = BatchListener::start(&pg.pool.connect_options(), signals.clone()).await;
    let mut connected = listener.connected();
    until_connected(&mut connected, true).await;
    let alice = owner("t1", "alice");

    let mut created = signals.subscribe_created();
    created.mark_seen();
    catalog.create(&new_batch(1, &alice)).await.unwrap();
    tokio::time::timeout(HINT, created.wait())
        .await
        .expect("a creation hint");

    let me = WorkerId::generate(&OpensslRandom).unwrap();
    worker.claim(&me, Duration::from_secs(60), 1).await.unwrap();
    let mut mine = signals.subscribe_cancelled();
    let mut other = signals.subscribe_cancelled();
    catalog.request_cancel(&alice, &bid(1)).await.unwrap();
    tokio::time::timeout(HINT, mine.wait_for(&bid(1)))
        .await
        .expect("a cancellation hint naming the batch");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), other.wait_for(&bid(9)))
            .await
            .is_err(),
        "the hint names one batch"
    );

    sqlx::query("SELECT pg_notify($1, 'not a batch id')")
        .bind(CANCELLED_CHANNEL)
        .execute(&pg.pool)
        .await
        .unwrap();
    tokio::time::timeout(HINT, other.wait_for(&bid(9)))
        .await
        .expect("an unreadable payload wakes every waiter");

    listener.close().await;
    assert!(!*connected.borrow());
    assert!(
        listener_backends(&pg).await.is_empty(),
        "close ends the session"
    );
    listener.close().await;
}

#[tokio::test]
async fn a_terminated_session_reconnects_and_wakes_every_waiter() {
    let pg = Postgres::start().await;
    let (catalog, _worker) = catalogs(&pg).await;
    let signals = BatchSignals::new();
    let listener = BatchListener::start(&pg.pool.connect_options(), signals.clone()).await;
    let mut connected = listener.connected();
    until_connected(&mut connected, true).await;
    let before = listener_backends(&pg).await;
    assert_eq!(before.len(), 1);

    let mut created = signals.subscribe_created();
    let mut cancels = signals.subscribe_cancelled();
    created.mark_seen();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(before[0])
        .fetch_one(&pg.pool)
        .await
        .unwrap();
    assert!(terminated);
    until_connected(&mut connected, false).await;
    until_connected(&mut connected, true).await;
    let after = listener_backends(&pg).await;
    assert_eq!(after.len(), 1);
    assert_ne!(after, before, "a new session");
    tokio::time::timeout(HINT, created.wait())
        .await
        .expect("reconnecting wakes the claim loop");
    tokio::time::timeout(HINT, cancels.wait_for(&bid(1)))
        .await
        .expect("reconnecting wakes every running batch");

    created.mark_seen();
    catalog
        .create(&new_batch(2, &owner("t1", "alice")))
        .await
        .unwrap();
    tokio::time::timeout(HINT, created.wait())
        .await
        .expect("hints resume on the new session");
    listener.close().await;
    assert!(listener_backends(&pg).await.is_empty());
}

#[tokio::test]
async fn an_unreachable_database_leaves_the_listener_retrying() {
    let pg = Postgres::start().await;
    let mut options = pg.pool.connect_options().as_ref().clone();
    options = options.port(1);
    let signals = BatchSignals::new();
    let listener = BatchListener::start(&options, signals.clone()).await;
    let connected = listener.connected();
    assert!(!*connected.borrow());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!*connected.borrow());
    tokio::time::timeout(Duration::from_secs(2), listener.close())
        .await
        .expect("close stops a retrying listener");
}
