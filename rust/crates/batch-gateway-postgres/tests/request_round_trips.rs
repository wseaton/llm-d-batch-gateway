//! Client requests of the upload and batch create operations against a real
//! Postgres, counted by a [`Relay`] in front of the server: each operation
//! takes a fixed number, the reservations of one tenant that arrive while
//! its group is in flight share one transaction, and a pooled connection is
//! pinged before use only after it idled.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        catalog::{BatchCatalog as _, NewBatch},
        model::BatchId,
    },
    files::{catalog::FileCatalog as _, contracts::FilePurpose},
    owner::StateOwner,
    sealing::SealedBytes,
};
use batch_gateway_postgres::{
    batches::PostgresBatchCatalog,
    files::{PostgresFileCatalog, QUOTA_LOCK_SQL},
    pool::PING_IDLE_AFTER,
};
use common::{Postgres, completion, fid, new_file, owner, relay::Relay, system_file, test_store};
use tokio::task::JoinSet;

/// Per-tenant quota of these tests.
const LIMIT: u64 = 1_000;

/// Client requests of one reservation group: begin, quota lock, the group
/// statement, commit.
const GROUP_ROUND_TRIPS: u64 = 4;

/// A file catalog on fresh tables over a pool of one connection through
/// `relay`.
async fn file_catalog(pg: &Postgres, relay: &Relay) -> PostgresFileCatalog {
    let tables = pg.migrated("trips").await;
    let db = relay.connect().await;
    let catalog = PostgresFileCatalog::new(db.clone(), tables.files, LIMIT, &test_store())
        .await
        .unwrap();
    relay.take_pings(&db).await;
    catalog
}

fn new_batch(n: u32, owner: &StateOwner) -> NewBatch {
    NewBatch {
        id: format!("batch_{n:032x}").parse::<BatchId>().unwrap(),
        owner: owner.clone(),
        endpoint: "/v1/chat/completions".parse().unwrap(),
        input_file_id: fid(n),
        completion_window: "24h".parse().unwrap(),
        metadata: None,
        output_expires_after: None,
        sealed_headers: SealedBytes::from_stored(vec![1, 2, 3]),
        trace_context: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_connection_is_pinged_before_use_only_after_idling() {
    let pg = Postgres::start().await;
    let relay = Relay::start(&pg.url).await;
    let db = relay.connect().await;
    sqlx::query("SELECT 1").execute(db.pool()).await.unwrap();
    relay.take();
    relay.take_pings(&db).await;
    for _ in 0..3 {
        sqlx::query("SELECT 1").execute(db.pool()).await.unwrap();
    }
    assert_eq!(relay.take(), 3);
    assert_eq!(
        relay.take_pings(&db).await,
        3,
        "one ping as each use returns its connection"
    );
    tokio::time::sleep(PING_IDLE_AFTER + Duration::from_millis(100)).await;
    sqlx::query("SELECT 1").execute(db.pool()).await.unwrap();
    assert_eq!(relay.take(), 1);
    assert_eq!(
        relay.take_pings(&db).await,
        2,
        "one before using the idle connection, one as it returns"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_operations_take_a_fixed_number_of_round_trips() {
    let pg = Postgres::start().await;
    let relay = Relay::start(&pg.url).await;
    let c = file_catalog(&pg, &relay).await;
    let o = owner("t1", "s");
    for n in 1..=2 {
        relay.take();
        assert_eq!(
            c.create_pending(&new_file(&fid(n), &o, 100)).await.unwrap(),
            100
        );
        let reserve = relay.take();
        c.complete_upload(&o, &fid(n), &completion(60, FilePurpose::Batch))
            .await
            .unwrap();
        let complete = relay.take();
        c.get_ready(&o, &fid(n)).await.unwrap().unwrap();
        let retrieve = relay.take();
        c.create_pending(&system_file(&fid(n + 10), &o))
            .await
            .unwrap();
        let unreserved = relay.take();
        if n == 2 {
            assert_eq!(
                (reserve, complete, retrieve, unreserved),
                (GROUP_ROUND_TRIPS, 1, 1, 1),
                "(reserve, complete, retrieve, unreserved create) once statements are prepared"
            );
        }
    }
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_create_is_one_insert_and_one_notification() {
    let pg = Postgres::start().await;
    let relay = Relay::start(&pg.url).await;
    let tables = pg.migrated("trips").await;
    let notifying = PostgresBatchCatalog::new(relay.connect().await, tables.batches);
    let quiet = notifying.clone().with_notifications(false);
    let o = owner("t1", "s");
    notifying.create(&new_batch(1, &o)).await.unwrap();
    quiet.create(&new_batch(2, &o)).await.unwrap();
    notifying.create(&new_batch(1, &o)).await.unwrap();
    relay.take();
    notifying.create(&new_batch(3, &o)).await.unwrap();
    assert_eq!(relay.take(), 2, "insert, then notify");
    quiet.create(&new_batch(4, &o)).await.unwrap();
    assert_eq!(relay.take(), 1, "insert only");
    notifying.create(&new_batch(3, &o)).await.unwrap();
    assert_eq!(
        relay.take(),
        2,
        "an identical retry inserts nothing, reads the row and sends no notification"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reservations_queued_behind_a_group_share_one_transaction() {
    let pg = Postgres::start().await;
    let relay = Relay::start(&pg.url).await;
    let c = Arc::new(file_catalog(&pg, &relay).await);
    c.create_pending(&new_file(&fid(0), &owner("t1", "warm"), 0))
        .await
        .unwrap();
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    relay.take();
    let first = {
        let c = Arc::clone(&c);
        tokio::spawn(async move {
            c.create_pending(&new_file(&fid(1), &owner("t1", "s"), 100))
                .await
        })
    };
    pg.wait_for_advisory_waiter().await;
    let mut queued = JoinSet::new();
    for n in 2..=20 {
        let c = Arc::clone(&c);
        queued.spawn(async move {
            c.create_pending(&new_file(&fid(n), &owner("t1", &format!("s{n}")), 100))
                .await
        });
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    held.rollback().await.unwrap();
    assert_eq!(first.await.unwrap().unwrap(), 100);
    let (mut full, mut empty) = (0, 0);
    while let Some(granted) = queued.join_next().await {
        match granted.unwrap().unwrap() {
            100 => full += 1,
            0 => empty += 1,
            other => panic!("unexpected grant {other}"),
        }
    }
    assert_eq!(
        (full, empty),
        (9, 10),
        "the quota is granted in arrival order"
    );
    assert_eq!(
        relay.take(),
        2 * GROUP_ROUND_TRIPS,
        "the first reservation's group and one group of the 19 queued behind it"
    );
    assert_eq!(pg.usage(&c, "t1").await, 1_000);
    pg.assert_within_quota(&c, LIMIT).await;
}
