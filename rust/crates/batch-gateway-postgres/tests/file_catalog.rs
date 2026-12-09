//! The Postgres file catalog against a real Postgres: lifecycle transitions,
//! quota, listing, tenant isolation, expiry, cleanup leases and fencing,
//! concurrency, failure classification and index use.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::HashSet, sync::Arc, time::Duration};

use batch_gateway_core::{files::catalog::NewFile, secret::Secret};
use batch_gateway_core::{
    files::{
        catalog::{
            BackendFailure, CatalogError, CleanupClaim, CleanupState, FileCatalog as _,
            FileCompletion,
        },
        contracts::FilePurpose,
        model::{FileId, FileListQuery, FilePage},
    },
    pagination::SortOrder,
};
use batch_gateway_postgres::{
    files::{FileCatalogInitError, PostgresFileCatalog, QUOTA_LOCK_SQL, schema::files_table},
    pool::{PostgresSettings, SslMode},
};
use common::{Postgres, completion, fid, new_file, owner, ready, system_file, test_store};
use sqlx::AssertSqlSafe;
use tokio::task::JoinSet;

/// Per-tenant quota used by most tests.
const LIMIT: u64 = 1_000;

/// Long lease so a claimed row stays unclaimable during a test.
const LONG: Duration = Duration::from_secs(3_600);

fn query(order: SortOrder, limit: u32) -> FileListQuery {
    FileListQuery {
        purpose: None,
        limit,
        order,
        after: None,
    }
}

fn ids(page: &FilePage) -> Vec<FileId> {
    page.data.iter().map(|record| record.id.clone()).collect()
}

fn failure(error: &CatalogError) -> BackendFailure {
    match error {
        CatalogError::Backend(backend) => backend.failure,
        other => panic!("expected a backend error, got {other:?}"),
    }
}

#[tokio::test]
async fn tenant_isolation_and_same_tenant_visibility() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let (a, b, other) = (
        owner("t1", "alice"),
        owner("t1", "bob"),
        owner("t2", "alice"),
    );
    let record = ready(&c, &a, &fid(1), 10, FilePurpose::Assistants).await;
    assert_eq!(record.filename, format!("{}.txt", fid(1)));
    assert_eq!(record.purpose, FilePurpose::Assistants);
    assert_eq!(record.expires_at, None);

    let stored = c.get_ready(&b, &fid(1)).await.unwrap().unwrap();
    assert_eq!(stored.info, record);
    assert_eq!(stored.storage_key, format!("key-{}", fid(1)));
    assert_eq!(
        ids(&c.list_ready(&b, &query(SortOrder::Asc, 10)).await.unwrap()),
        [fid(1)]
    );

    assert!(c.get_ready(&other, &fid(1)).await.unwrap().is_none());
    assert!(
        c.list_ready(&other, &query(SortOrder::Asc, 10))
            .await
            .unwrap()
            .data
            .is_empty()
    );
    assert!(!c.mark_for_deletion(&other, &fid(1)).await.unwrap());
    assert!(matches!(
        c.complete_upload(&other, &fid(1), &completion(10, FilePurpose::Assistants))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert!(matches!(c.fail_upload(&other, &fid(1)).await, Ok(())));
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap().0,
        "ready",
        "a foreign fail is a no-op"
    );
    assert!(c.mark_for_deletion(&b, &fid(1)).await.unwrap());
    assert!(c.get_ready(&a, &fid(1)).await.unwrap().is_none());
}

#[tokio::test]
async fn pending_failed_deleted_and_expired_rows_are_hidden() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 1)).await.unwrap();
    c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap();
    c.fail_upload(&a, &fid(2)).await.unwrap();
    ready(&c, &a, &fid(3), 1, FilePurpose::Batch).await;
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", fid(3)),
    )
    .await;
    ready(&c, &a, &fid(4), 1, FilePurpose::Batch).await;
    c.mark_for_deletion(&a, &fid(4)).await.unwrap();
    ready(&c, &a, &fid(5), 1, FilePurpose::Batch).await;

    for id in [fid(1), fid(2), fid(3), fid(4), fid(9)] {
        assert!(
            c.get_ready(&a, &id).await.unwrap().is_none(),
            "{id} must be hidden"
        );
    }
    assert_eq!(
        ids(&c.list_ready(&a, &query(SortOrder::Asc, 10)).await.unwrap()),
        [fid(5)]
    );
}

#[tokio::test]
async fn expiry_is_relative_to_creation_and_hides_on_time() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 5)).await.unwrap();
    let record = c
        .complete_upload(
            &a,
            &fid(1),
            &FileCompletion {
                bytes: 5,
                purpose: FilePurpose::Batch,
                expires_after: Some(Duration::from_millis(60_500)),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        record.expires_at,
        Some(record.created_at + 61),
        "rounded up"
    );
    assert!(c.get_ready(&a, &fid(1)).await.unwrap().is_some());

    c.create_pending(&new_file(&fid(2), &a, 5)).await.unwrap();
    c.complete_upload(
        &a,
        &fid(2),
        &FileCompletion {
            bytes: 5,
            purpose: FilePurpose::Batch,
            expires_after: Some(Duration::ZERO),
        },
    )
    .await
    .unwrap();
    assert!(
        c.get_ready(&a, &fid(2)).await.unwrap().is_none(),
        "expires_at == now is already expired"
    );
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 1);
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "deletion_pending");
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 0);
}

#[tokio::test]
async fn paging_both_directions_purpose_filter_and_cursors() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let purposes = [
        FilePurpose::Assistants,
        FilePurpose::Batch,
        FilePurpose::Assistants,
        FilePurpose::Batch,
        FilePurpose::Assistants,
    ];
    for (i, purpose) in (0_u32..).zip(purposes) {
        ready(&c, &a, &fid(i), 1, purpose).await;
        let at = if i == 3 { 2 } else { i };
        pg.exec(
            &c,
            &format!("UPDATE {{f}} SET created_at = {at} WHERE id = '{}'", fid(i)),
        )
        .await;
    }

    let page = c.list_ready(&a, &query(SortOrder::Asc, 1)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(0)], true));
    let page = c.list_ready(&a, &query(SortOrder::Asc, 2)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(0), fid(1)], true));
    let mut q = query(SortOrder::Asc, 2);
    q.after = Some(fid(1));
    let page = c.list_ready(&a, &q).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(2), fid(3)], true));
    q.after = Some(fid(3));
    let page = c.list_ready(&a, &q).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(4)], false));
    let page = c.list_ready(&a, &query(SortOrder::Asc, 5)).await.unwrap();
    assert_eq!(page.data.len(), 5);
    assert!(
        !page.has_more,
        "a page that drains the list has no successor"
    );

    let page = c.list_ready(&a, &query(SortOrder::Desc, 2)).await.unwrap();
    assert_eq!((ids(&page), page.has_more), (vec![fid(4), fid(3)], true));
    let mut q = query(SortOrder::Desc, 10);
    q.after = Some(fid(3));
    assert_eq!(
        ids(&c.list_ready(&a, &q).await.unwrap()),
        [fid(2), fid(1), fid(0)]
    );

    let mut q = query(SortOrder::Asc, 10);
    q.purpose = Some("batch".to_owned());
    assert_eq!(ids(&c.list_ready(&a, &q).await.unwrap()), [fid(1), fid(3)]);
    q.purpose = Some("no-such-purpose".to_owned());
    assert!(c.list_ready(&a, &q).await.unwrap().data.is_empty());

    c.mark_for_deletion(&a, &fid(1)).await.unwrap();
    let mut q = query(SortOrder::Asc, 10);
    q.after = Some(fid(1));
    assert_eq!(
        ids(&c.list_ready(&a, &q).await.unwrap()),
        [fid(2), fid(3), fid(4)],
        "a cursor on a file hidden between pages still resolves"
    );

    q.after = Some(fid(99));
    assert!(matches!(
        c.list_ready(&a, &q).await,
        Err(CatalogError::InvalidCursor)
    ));
    q.after = Some(fid(0));
    assert!(matches!(
        c.list_ready(&owner("t2", "alice"), &q).await,
        Err(CatalogError::InvalidCursor)
    ));
    assert!(
        c.list_ready(&owner("empty", "x"), &query(SortOrder::Asc, 10))
            .await
            .unwrap()
            == FilePage {
                data: vec![],
                has_more: false
            }
    );
}

#[tokio::test]
async fn create_pending_is_idempotent_and_conflicts() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let file = new_file(&fid(1), &a, 100);
    assert_eq!(c.create_pending(&file).await.unwrap(), 100);
    assert_eq!(c.create_pending(&file).await.unwrap(), 100);
    assert_eq!(
        pg.usage(&c, "t1").await,
        100,
        "an identical retry must not reserve again"
    );

    let mut different = file.clone();
    different.filename = "other.txt".to_owned();
    assert!(matches!(
        c.create_pending(&different).await,
        Err(CatalogError::Conflict)
    ));
    let mut dup_key = new_file(&fid(2), &a, 1);
    dup_key.storage_key.clone_from(&file.storage_key);
    assert!(matches!(
        c.create_pending(&dup_key).await,
        Err(CatalogError::Conflict)
    ));
    let foreign = new_file(&fid(1), &owner("t2", "alice"), 100);
    assert!(matches!(
        c.create_pending(&foreign).await,
        Err(CatalogError::Conflict)
    ));
    let other_subject = new_file(&fid(1), &owner("t1", "bob"), 100);
    assert!(matches!(
        c.create_pending(&other_subject).await,
        Err(CatalogError::Conflict)
    ));
    let smaller = new_file(&fid(1), &a, 10);
    assert!(matches!(
        c.create_pending(&smaller).await,
        Err(CatalogError::Conflict)
    ));
    assert!(
        matches!(
            c.create_pending(&system_file(&fid(1), &a)).await,
            Err(CatalogError::Conflict)
        ),
        "a retry must use the same charge"
    );
    let huge = new_file(&fid(3), &a, u64::MAX);
    assert_eq!(c.create_pending(&huge).await.unwrap(), LIMIT - 100);
}

#[tokio::test]
async fn create_pending_retry_requires_a_pending_row() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let file = new_file(&fid(1), &a, 100);
    c.create_pending(&file).await.unwrap();
    c.complete_upload(&a, &fid(1), &completion(40, FilePurpose::Assistants))
        .await
        .unwrap();
    assert!(matches!(
        c.create_pending(&file).await,
        Err(CatalogError::Conflict)
    ));

    c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap();
    c.fail_upload(&a, &fid(2)).await.unwrap();
    assert!(matches!(
        c.create_pending(&new_file(&fid(2), &a, 100)).await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test]
async fn reservation_is_capped_by_the_remaining_quota() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    assert_eq!(
        c.create_pending(&new_file(&fid(1), &a, 30)).await.unwrap(),
        30
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 500)).await.unwrap(),
        70
    );
    assert_eq!(pg.usage(&c, "t1").await, 100);
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 500)).await.unwrap(),
        0,
        "a tenant at its limit gets an empty reservation"
    );
    assert_eq!(
        pg.row(&c, &fid(3)).await.unwrap(),
        ("pending".to_owned(), 0)
    );
    let info = c
        .complete_upload(&a, &fid(3), &completion(0, FilePurpose::Batch))
        .await
        .unwrap();
    assert_eq!(info.bytes, 0, "a zero-byte file fits a tenant at its limit");
    assert!(matches!(
        c.complete_upload(&a, &fid(3), &completion(1, FilePurpose::Batch))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        c.create_pending(&new_file(&fid(4), &owner("t2", "bob"), 0))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(5), &owner("t2", "bob"), 100))
            .await
            .unwrap(),
        100,
        "another tenant has its own quota"
    );
    pg.exec(&c, &format!("DELETE FROM {{f}} WHERE id = '{}'", fid(1)))
        .await;
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 500)).await.unwrap(),
        70,
        "a retry returns the stored grant, not a new decision"
    );
    assert_eq!(pg.usage(&c, "t1").await, 70);
}

#[tokio::test]
async fn complete_upload_transitions_settles_and_retries() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 100)).await.unwrap();
    assert!(matches!(
        c.complete_upload(&a, &fid(1), &completion(101, FilePurpose::Assistants))
            .await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("pending".to_owned(), 100)
    );

    let done = FileCompletion {
        bytes: 60,
        purpose: FilePurpose::Assistants,
        expires_after: Some(Duration::from_secs(90)),
    };
    let record = c.complete_upload(&a, &fid(1), &done).await.unwrap();
    assert_eq!(record.bytes, 60);
    assert_eq!(record.expires_at, Some(record.created_at + 90));
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap(), ("ready".to_owned(), 60));
    assert_eq!(pg.usage(&c, "t1").await, 60);
    assert_eq!(c.complete_upload(&a, &fid(1), &done).await.unwrap(), record);

    for changed in [
        FileCompletion {
            purpose: FilePurpose::Batch,
            ..done.clone()
        },
        FileCompletion {
            bytes: 59,
            ..done.clone()
        },
        FileCompletion {
            expires_after: None,
            ..done.clone()
        },
    ] {
        assert!(matches!(
            c.complete_upload(&a, &fid(1), &changed).await,
            Err(CatalogError::Conflict)
        ));
    }
    assert!(matches!(
        c.complete_upload(&a, &fid(9), &completion(1, FilePurpose::Batch))
            .await,
        Err(CatalogError::Conflict)
    ));

    c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap();
    c.create_pending(&new_file(&fid(3), &a, 100)).await.unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 260);
    c.complete_upload(&a, &fid(2), &completion(100, FilePurpose::UserData))
        .await
        .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 260);
    c.complete_upload(&a, &fid(3), &completion(0, FilePurpose::UserData))
        .await
        .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 160);

    c.create_pending(&new_file(&fid(4), &a, 10)).await.unwrap();
    c.fail_upload(&a, &fid(4)).await.unwrap();
    assert!(matches!(
        c.complete_upload(&a, &fid(4), &completion(1, FilePurpose::UserData))
            .await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test]
async fn fail_upload_is_idempotent_and_never_demotes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 10)).await.unwrap();
    c.fail_upload(&a, &fid(1)).await.unwrap();
    c.fail_upload(&a, &fid(1)).await.unwrap();
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("failed".to_owned(), 10)
    );
    c.fail_upload(&a, &fid(9)).await.unwrap();

    ready(&c, &a, &fid(2), 10, FilePurpose::UserData).await;
    assert!(matches!(
        c.fail_upload(&a, &fid(2)).await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "ready");
    c.mark_for_deletion(&a, &fid(2)).await.unwrap();
    assert!(matches!(
        c.fail_upload(&a, &fid(2)).await,
        Err(CatalogError::Conflict)
    ));
}

#[tokio::test]
async fn mark_for_deletion_outcomes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    ready(&c, &a, &fid(1), 10, FilePurpose::UserData).await;
    assert!(c.mark_for_deletion(&a, &fid(1)).await.unwrap());
    assert!(
        !c.mark_for_deletion(&a, &fid(1)).await.unwrap(),
        "a repeat is not a new mark"
    );
    assert!(!c.mark_for_deletion(&a, &fid(9)).await.unwrap());
    c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap();
    assert!(!c.mark_for_deletion(&a, &fid(2)).await.unwrap());
    ready(&c, &a, &fid(3), 10, FilePurpose::UserData).await;
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET expires_at = 1 WHERE id = '{}'", fid(3)),
    )
    .await;
    assert!(!c.mark_for_deletion(&a, &fid(3)).await.unwrap());
    assert_eq!(c.mark_expired_for_deletion(10).await.unwrap(), 1);
    assert!(!c.mark_for_deletion(&a, &fid(3)).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 21, "marking never changes usage");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reservations_never_exceed_quota() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut tasks = JoinSet::new();
    for i in 0..30 {
        let c = Arc::clone(&c);
        tasks.spawn(async move {
            let o = owner("t1", &format!("subject-{}", i % 5));
            c.create_pending(&new_file(&fid(i), &o, 100)).await
        });
    }
    let (mut full, mut empty) = (0, 0);
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(100) => full += 1,
            Ok(0) => empty += 1,
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!((full, empty), (10, 20));
    assert_eq!(pg.usage(&c, "t1").await, 1_000);
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_lock_does_not_block_same_tenant_on_other_table() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let other = pg.catalog(LIMIT).await;
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        other.create_pending(&new_file(&fid(1), &owner("t1", "s"), 10)),
    )
    .await
    .expect("same tenant on another table must not wait on this table's lock")
    .unwrap();
    held.rollback().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_lock_serializes_a_tenant_but_not_others() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let blocked = {
        let c = Arc::clone(&c);
        tokio::spawn(async move {
            c.create_pending(&new_file(&fid(1), &owner("t1", "s"), 10))
                .await
        })
    };
    tokio::time::timeout(
        Duration::from_secs(3),
        c.create_pending(&new_file(&fid(2), &owner("t2", "s"), 10)),
    )
    .await
    .expect("another tenant must not wait on t1's lock")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND wait_event = 'advisory')",
            )
            .fetch_one(&pg.pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("t1 must wait on its own quota lock");
    assert!(!blocked.is_finished());
    held.rollback().await.unwrap();
    blocked.await.unwrap().unwrap();
    pg.assert_within_quota(&c, LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_quota_lock_times_out_as_retryable() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let mut held = pg.pool.begin().await.unwrap();
    sqlx::query(QUOTA_LOCK_SQL)
        .bind(c.table().as_str())
        .bind("t1")
        .execute(&mut *held)
        .await
        .unwrap();
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "s"), 10))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Retryable, "{error:?}");
    held.rollback().await.unwrap();
    assert!(pg.row(&c, &fid(1)).await.is_none());
}

#[tokio::test]
async fn quota_frees_only_at_purge() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    c.create_pending(&new_file(&fid(1), &a, 100)).await.unwrap();
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 1)).await.unwrap(),
        0
    );
    assert_eq!(
        c.fail_abandoned_uploads(10).await.unwrap(),
        0,
        "a fresh upload is not abandoned"
    );
    pg.exec(
        &c,
        &format!("UPDATE {{f}} SET abandon_at = 1 WHERE id = '{}'", fid(1)),
    )
    .await;
    assert_eq!(c.fail_abandoned_uploads(10).await.unwrap(), 1);
    assert_eq!(pg.usage(&c, "t1").await, 100);
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 1)).await.unwrap(),
        0
    );
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let [claim] = claims.as_slice() else {
        panic!("expected one claim, got {claims:?}");
    };
    assert_eq!(claim.state, CleanupState::Failed);
    assert!(c.complete_cleanup(claim).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 0);
    assert!(pg.row(&c, &fid(1)).await.is_none());
    assert_eq!(
        c.create_pending(&new_file(&fid(4), &a, 100)).await.unwrap(),
        100
    );
}

#[tokio::test]
async fn sweeps_respect_their_limits() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    for i in 0..5 {
        ready(&c, &a, &fid(i), 1, FilePurpose::UserData).await;
    }
    for i in 10..15 {
        c.create_pending(&new_file(&fid(i), &a, 1)).await.unwrap();
    }
    pg.exec(&c, "UPDATE {f} SET expires_at = 1 WHERE state = 'ready'")
        .await;
    pg.exec(&c, "UPDATE {f} SET abandon_at = 1 WHERE state = 'pending'")
        .await;
    assert_eq!(c.mark_expired_for_deletion(3).await.unwrap(), 3);
    assert_eq!(c.mark_expired_for_deletion(3).await.unwrap(), 2);
    assert_eq!(c.fail_abandoned_uploads(4).await.unwrap(), 4);
    assert_eq!(c.fail_abandoned_uploads(4).await.unwrap(), 1);
    assert_eq!(c.claim_cleanup(LONG, 7).await.unwrap().len(), 7);
    assert_eq!(c.claim_cleanup(LONG, 7).await.unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_racing_expiry_marks_once() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let a = owner("t1", "alice");
    for i in 0..10 {
        ready(&c, &a, &fid(i), 10, FilePurpose::UserData).await;
    }
    pg.exec(&c, "UPDATE {f} SET expires_at = 1").await;
    let sweeper = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.mark_expired_for_deletion(100).await.unwrap() })
    };
    let mut deletes = JoinSet::new();
    for i in 0..10 {
        let (c, a) = (Arc::clone(&c), a.clone());
        deletes.spawn(async move { c.mark_for_deletion(&a, &fid(i)).await.unwrap() });
    }
    while let Some(outcome) = deletes.join_next().await {
        assert!(!outcome.unwrap(), "an expired file is not deletable");
    }
    assert_eq!(sweeper.await.unwrap(), 10);
    for i in 0..10 {
        assert_eq!(pg.row(&c, &fid(i)).await.unwrap().0, "deletion_pending");
    }
    assert_eq!(pg.usage(&c, "t1").await, 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn complete_upload_racing_abandon_has_one_winner() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(LIMIT).await);
    let a = owner("t1", "alice");
    for i in 0..20 {
        c.create_pending(&new_file(&fid(i), &a, 10)).await.unwrap();
    }
    pg.exec(&c, "UPDATE {f} SET abandon_at = 1").await;
    let sweeper = {
        let c = Arc::clone(&c);
        tokio::spawn(async move { c.fail_abandoned_uploads(100).await.unwrap() })
    };
    let mut completions = JoinSet::new();
    for i in 0..20 {
        let (c, a) = (Arc::clone(&c), a.clone());
        completions.spawn(async move {
            let completed = match c
                .complete_upload(&a, &fid(i), &completion(10, FilePurpose::UserData))
                .await
            {
                Ok(_) => true,
                Err(CatalogError::Conflict) => false,
                Err(e) => panic!("losing completion must be a conflict, got {e:?}"),
            };
            (fid(i), completed)
        });
    }
    let mut won = 0;
    while let Some(result) = completions.join_next().await {
        let (id, completed) = result.unwrap();
        let state = pg.row(&c, &id).await.unwrap().0;
        assert_eq!(state, if completed { "ready" } else { "failed" }, "{id}");
        won += u32::from(completed);
    }
    assert_eq!(
        sweeper.await.unwrap() + won,
        20,
        "each file has exactly one winner"
    );
    pg.assert_within_quota(&c, LIMIT).await;
}

async fn deletion_pending(c: &PostgresFileCatalog, n: u32) {
    let a = owner("t1", "alice");
    for i in 0..n {
        ready(c, &a, &fid(i), 10, FilePurpose::UserData).await;
        c.mark_for_deletion(&a, &fid(i)).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_claimers_get_disjoint_rows() {
    let pg = Postgres::start().await;
    let c = Arc::new(pg.catalog(10_000).await);
    deletion_pending(&c, 30).await;
    let mut tasks = JoinSet::new();
    for _ in 0..4 {
        let c = Arc::clone(&c);
        tasks.spawn(async move { c.claim_cleanup(LONG, 10).await.unwrap() });
    }
    let mut seen = HashSet::new();
    while let Some(claims) = tasks.join_next().await {
        for claim in claims.unwrap() {
            assert!(seen.insert(claim.id), "row claimed twice");
        }
    }
    assert_eq!(seen.len(), 30);
}

#[tokio::test]
async fn lease_expiry_allows_takeover_and_fences_the_first_claim() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 1).await;
    let first = c.claim_cleanup(LONG, 10).await.unwrap();
    let [first] = first.as_slice() else {
        panic!("expected one claim");
    };
    assert_eq!(first.state, CleanupState::DeletionPending);
    assert_eq!(first.owner, owner("t1", "alice"));
    assert_eq!(first.storage_key, format!("key-{}", fid(0)));
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "a leased row is not claimable"
    );
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let second = c.claim_cleanup(LONG, 10).await.unwrap();
    let [second] = second.as_slice() else {
        panic!("expected one reclaim");
    };
    assert_eq!(second.id, first.id);
    assert_ne!(second.claim_token, first.claim_token);
    assert!(
        !c.complete_cleanup(first).await.unwrap(),
        "the reclaim fences the first worker"
    );
    assert_eq!(pg.usage(&c, "t1").await, 10);
    assert!(c.complete_cleanup(second).await.unwrap());
    assert!(!c.complete_cleanup(second).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 0);
}

#[tokio::test]
async fn stale_complete_cleanup_releases_nothing() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 2).await;
    assert_eq!(pg.usage(&c, "t1").await, 20);
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let stale = claims
        .iter()
        .find(|claim| claim.id == fid(0))
        .unwrap()
        .clone();
    assert!(c.complete_cleanup(&stale).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 10);
    assert!(!c.complete_cleanup(&stale).await.unwrap());
    assert_eq!(pg.usage(&c, "t1").await, 10);
    let other = claims.iter().find(|claim| claim.id == fid(1)).unwrap();
    for wrong in [
        CleanupClaim {
            state: CleanupState::Failed,
            ..other.clone()
        },
        CleanupClaim {
            storage_key: "other".to_owned(),
            ..other.clone()
        },
        CleanupClaim {
            claim_token: "forged".to_owned(),
            ..other.clone()
        },
    ] {
        assert!(!c.complete_cleanup(&wrong).await.unwrap());
    }
    assert_eq!(pg.usage(&c, "t1").await, 10);
}

#[tokio::test]
async fn stale_claim_cannot_purge_a_reused_id() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let alice = owner("t1", "alice");
    deletion_pending(&c, 1).await;
    let stale = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let current = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    assert!(c.complete_cleanup(&current).await.unwrap());
    c.create_pending(&new_file(&stale.id, &alice, 10))
        .await
        .unwrap();
    c.fail_upload(&alice, &stale.id).await.unwrap();
    pg.exec(&c, "UPDATE {f} SET state = 'deletion_pending'")
        .await;
    let before = pg.usage(&c, "t1").await;
    assert!(
        !c.complete_cleanup(&stale).await.unwrap(),
        "a claim matching ID, key and state but not the token is fenced"
    );
    assert_eq!(pg.usage(&c, "t1").await, before);
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let fresh = c.claim_cleanup(LONG, 10).await.unwrap().remove(0);
    assert!(c.complete_cleanup(&fresh).await.unwrap());
}

#[tokio::test]
async fn failed_rows_are_claimed_and_tokens_are_unique_per_row() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    for i in 0..3 {
        c.create_pending(&new_file(&fid(i), &a, 1)).await.unwrap();
        c.fail_upload(&a, &fid(i)).await.unwrap();
    }
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    assert_eq!(claims.len(), 3);
    assert!(
        claims
            .iter()
            .all(|claim| claim.state == CleanupState::Failed)
    );
    let tokens: HashSet<&str> = claims
        .iter()
        .map(|claim| claim.claim_token.as_str())
        .collect();
    assert_eq!(tokens.len(), 3);
    pg.exec(
        &c,
        "UPDATE {f} SET lease_until = extract(epoch FROM now())::bigint + 5",
    )
    .await;
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "only due rows are claimed"
    );
}

#[tokio::test]
async fn closed_pool_fails_fast_as_unavailable() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    pg.pool.close().await;
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "a"), 1))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
    let error = c.get_ready(&owner("t1", "a"), &fid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::Unavailable);
}

#[tokio::test]
async fn a_non_retryable_error_is_a_backend_error() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    pg.exec(&c, "DROP TABLE {f}").await;
    let error = c
        .create_pending(&new_file(&fid(1), &owner("t1", "a"), 1))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
}

#[tokio::test]
async fn corrupt_rows_are_reported_not_returned() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    ready(&c, &a, &fid(1), 1, FilePurpose::UserData).await;
    pg.exec(
        &c,
        &format!(
            "UPDATE {{f}} SET purpose = 'mystery' WHERE id = '{}'",
            fid(1)
        ),
    )
    .await;
    let error = c.get_ready(&a, &fid(1)).await.unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
    let error = c
        .list_ready(&a, &query(SortOrder::Asc, 10))
        .await
        .unwrap_err();
    assert_eq!(failure(&error), BackendFailure::NonRetryable);
}

#[tokio::test]
async fn constructor_rejects_a_limit_above_bigint() {
    let pg = Postgres::start().await;
    let table = files_table("files").unwrap();
    let too_big = u64::try_from(i64::MAX).unwrap() + 1;
    assert!(matches!(
        PostgresFileCatalog::new(pg.db.clone(), table, too_big, &test_store()).await,
        Err(FileCatalogInitError::TenantLimitTooLarge(limit)) if limit == too_big
    ));
}

#[tokio::test]
async fn system_writes_reserve_nothing_and_charge_on_completion() {
    let pg = Postgres::start().await;
    let c = pg.catalog(100).await;
    let a = owner("t1", "alice");
    assert_eq!(
        c.create_pending(&system_file(&fid(1), &a)).await.unwrap(),
        0
    );
    assert_eq!(
        c.create_pending(&system_file(&fid(1), &a)).await.unwrap(),
        0,
        "an identical retry is accepted"
    );
    assert!(matches!(
        c.create_pending(&new_file(&fid(1), &a, 0)).await,
        Err(CatalogError::Conflict)
    ));
    assert_eq!(
        c.create_pending(&new_file(&fid(2), &a, 100)).await.unwrap(),
        100,
        "a pending system write leaves the whole quota to uploads"
    );
    let info = c
        .complete_upload(&a, &fid(1), &completion(250, FilePurpose::BatchOutput))
        .await
        .unwrap();
    assert_eq!(info.bytes, 250);
    assert_eq!(
        pg.row(&c, &fid(1)).await.unwrap(),
        ("ready".to_owned(), 250)
    );
    assert_eq!(
        pg.usage(&c, "t1").await,
        350,
        "the charge may pass the limit"
    );
    assert_eq!(
        c.complete_upload(&a, &fid(1), &completion(250, FilePurpose::BatchOutput))
            .await
            .unwrap(),
        info
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(3), &a, 1)).await.unwrap(),
        0,
        "a tenant over its limit gets an empty reservation"
    );
}

#[tokio::test]
async fn the_abandon_sweep_honors_each_rows_deadline() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    let a = owner("t1", "alice");
    let short = NewFile {
        abandon_after: Duration::from_secs(1),
        ..new_file(&fid(1), &a, 10)
    };
    let long = NewFile {
        abandon_after: Duration::from_secs(3_600),
        ..system_file(&fid(2), &a)
    };
    c.create_pending(&short).await.unwrap();
    c.create_pending(&long).await.unwrap();
    let deadlines: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT abandon_at - created_at FROM {} ORDER BY id",
        c.table()
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert!((1..=2).contains(&deadlines[0]), "{deadlines:?}");
    assert!((3_600..=3_601).contains(&deadlines[1]), "{deadlines:?}");
    pg.exec(
        &c,
        "UPDATE {f} SET abandon_at = abandon_at - 5, created_at = created_at - 5",
    )
    .await;
    assert_eq!(c.fail_abandoned_uploads(10).await.unwrap(), 1);
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap().0, "failed");
    assert_eq!(pg.row(&c, &fid(2)).await.unwrap().0, "pending");
}

#[tokio::test]
async fn an_undecodable_cleanup_row_is_skipped() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    deletion_pending(&c, 3).await;
    pg.exec(
        &c,
        &format!(
            "UPDATE {{f}} SET owner_issuer = '', owner_subject = E'bad\\nsubject' WHERE id = '{}'",
            fid(1)
        ),
    )
    .await;
    let claims = c.claim_cleanup(LONG, 10).await.unwrap();
    let claimed: HashSet<FileId> = claims.iter().map(|claim| claim.id.clone()).collect();
    assert_eq!(claimed, HashSet::from([fid(0), fid(2)]));
    for claim in &claims {
        assert!(c.complete_cleanup(claim).await.unwrap());
    }
    assert_eq!(pg.row(&c, &fid(1)).await.unwrap().0, "deletion_pending");
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    assert!(
        c.claim_cleanup(LONG, 10).await.unwrap().is_empty(),
        "the corrupt row is skipped again"
    );
}

#[tokio::test]
async fn runtime_errors_never_carry_the_database_password() {
    const PASSWORD: &str = "zq-hunter2-pw";
    let pg = Postgres::start().await;
    sqlx::query(AssertSqlSafe(format!(
        "CREATE ROLE app LOGIN SUPERUSER PASSWORD '{PASSWORD}'"
    )))
    .execute(&pg.pool)
    .await
    .unwrap();
    let url = pg
        .url
        .replace("postgres:postgres@", &format!("app:{PASSWORD}@"));
    let db = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(url.clone()))
    }
    .connect()
    .await
    .unwrap();
    let table = files_table(&pg.table_name("files_redact")).unwrap();
    let c = PostgresFileCatalog::new(db.clone(), table, LIMIT, &test_store())
        .await
        .unwrap();
    pg.exec(
        &c,
        &format!(
            "CREATE FUNCTION {{f}}_leak() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'cannot reach {url} with password {PASSWORD}'; END $$; \
             CREATE TRIGGER leak BEFORE INSERT ON {{f}} FOR EACH ROW EXECUTE FUNCTION {{f}}_leak()"
        ),
    )
    .await;
    let a = owner("t1", "alice");
    let leaked = c
        .create_pending(&new_file(&fid(1), &a, 1))
        .await
        .unwrap_err();
    let rendered = format!("{leaked} {leaked:?}");
    let CatalogError::Backend(backend) = &leaked else {
        panic!("expected a backend error, got {leaked:?}");
    };
    let detail = backend.to_string();
    assert!(detail.contains("cannot reach"), "{detail}");
    for text in [rendered, detail] {
        assert!(!text.contains(PASSWORD), "{text}");
        assert!(!text.contains(&url), "{text}");
    }
    pg.exec(&c, "DROP TABLE {f}").await;
    let dropped = c.get_ready(&a, &fid(1)).await.unwrap_err();
    db.close().await;
    let closed = c.get_ready(&a, &fid(1)).await.unwrap_err();
    for error in [dropped, closed] {
        let CatalogError::Backend(backend) = &error else {
            panic!("expected a backend error, got {error:?}");
        };
        let text = format!("{error} {error:?} {backend}");
        assert!(!text.contains(PASSWORD), "{text}");
    }
}

/// Seed a mixed-state table large enough for the planner to prefer indexes.
async fn seed_indexed_table(pg: &Postgres, c: &PostgresFileCatalog) {
    pg.exec(
        c,
        "INSERT INTO {f} (id, tenant_id, owner_issuer, owner_subject, storage_key, filename, \
                          purpose, state, bytes, created_at, expires_at, abandon_at) \
         SELECT 'file-' || lpad(to_hex(n), 32, '0'), 'tenant' || (n % 100), 'i', 's', 'k' || n, 'f', \
                CASE WHEN n % 3 = 0 THEN 'batch' ELSE 'user_data' END, \
                CASE WHEN n % 50 = 0 THEN 'pending' WHEN n % 40 = 1 THEN 'failed' \
                     WHEN n % 40 = 2 THEN 'deletion_pending' ELSE 'ready' END, \
                1, n, CASE WHEN n % 10 = 0 THEN n END, n + 900 \
         FROM generate_series(1, 5000) n",
    )
    .await;
    pg.exec(c, "ANALYZE {f}").await;
}

/// The plan for `sql` with sequential scans, bitmap scans and sorts
/// discouraged, so a missing index shows up as a plan without it.
async fn explain(pg: &Postgres, c: &PostgresFileCatalog, sql: &str) -> String {
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(
        "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN {}",
        sql.replace("{f}", c.table().as_str())
    )))
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    plan.join("\n")
}

/// Assert the plan scans the index with `suffix` and, if `sorted`, needs no sort.
fn assert_uses(plan: &str, c: &PostgresFileCatalog, suffix: &str, sorted: bool) {
    assert!(plan.contains(&c.table().derived(suffix)), "plan:\n{plan}");
    assert!(!plan.contains("Seq Scan"), "plan:\n{plan}");
    assert!(!sorted || !plan.contains("Sort"), "plan:\n{plan}");
}

/// The plan of the production paging statement, prepared with the parameter
/// types `list_ready` binds. `generic` forces the generic plan.
async fn explain_page(
    pg: &Postgres,
    c: &PostgresFileCatalog,
    query: &FileListQuery,
    cursor_at: Option<i64>,
    generic: bool,
) -> String {
    let sql = c.list_statement(query);
    let mut types = vec!["text"];
    let mut args = vec!["'tenant7'".to_owned()];
    if let Some(purpose) = &query.purpose {
        types.push("text");
        args.push(format!("'{purpose}'"));
    }
    if let (Some(after), Some(at)) = (&query.after, cursor_at) {
        types.extend(["bigint", "text"]);
        args.extend([at.to_string(), format!("'{after}'")]);
    }
    types.push("bigint");
    args.push((query.limit + 1).to_string());
    let mode = if generic {
        "force_generic_plan"
    } else {
        "force_custom_plan"
    };
    let mut tx = pg.pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_sort = off; \
         SET LOCAL plan_cache_mode = {mode}; PREPARE page({}) AS {sql}",
        types.join(", ")
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN EXECUTE page({})",
        args.join(", ")
    )))
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    sqlx::raw_sql("DEALLOCATE page")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    plan.join("\n")
}

#[tokio::test]
async fn statements_use_their_indexes() {
    let pg = Postgres::start().await;
    let c = pg.catalog(LIMIT).await;
    seed_indexed_table(&pg, &c).await;

    let plan = explain(
        &pg,
        &c,
        "SELECT coalesce(sum(bytes), 0) FROM {f} WHERE tenant_id = 'tenant7'",
    )
    .await;
    assert_uses(&plan, &c, "_list_idx", false);

    for order in [SortOrder::Asc, SortOrder::Desc] {
        for purpose in [None, Some("batch")] {
            for (after, generic) in [
                (None, false),
                (Some(fid(4007)), false),
                (Some(fid(4007)), true),
            ] {
                let q = FileListQuery {
                    purpose: purpose.map(str::to_owned),
                    limit: 10,
                    order,
                    after: after.clone(),
                };
                let plan = explain_page(&pg, &c, &q, after.as_ref().map(|_| 4000), generic).await;
                assert_uses(&plan, &c, "_list_idx", true);
                if after.is_some() {
                    let cmp = if order == SortOrder::Asc { ">" } else { "<" };
                    let index_cond = plan
                        .lines()
                        .find(|line| line.contains("Index Cond"))
                        .unwrap_or_default();
                    assert!(
                        index_cond.contains(&format!("ROW(created_at, id) {cmp} ROW(")),
                        "the cursor must bound the index scan:\n{plan}"
                    );
                }
            }
        }
    }

    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state = 'ready' AND expires_at <= 100 LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_expiry_idx", false);
    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state = 'pending' AND abandon_at <= 1000 LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_pending_idx", false);
    let plan = explain(
        &pg,
        &c,
        "SELECT id FROM {f} WHERE state IN ('failed', 'deletion_pending') \
         AND lease_until <= extract(epoch FROM now())::bigint + 1 \
         ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED",
    )
    .await;
    assert_uses(&plan, &c, "_lease_idx", true);
}
