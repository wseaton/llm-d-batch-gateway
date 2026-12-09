//! Files schema initialization against a real Postgres: idempotence,
//! concurrent initialization, version stamping, contract validation, the
//! store binding and the minimum server version.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::{
    files::store::{FileStore as _, StoreIdentity, object_store_adapter::ObjectStoreFileStore},
    secret::Secret,
};
use batch_gateway_postgres::{
    files::{
        FileCatalogInitError, PostgresFileCatalog,
        schema::{
            FILES_SCHEMA_VERSION, FilesSchemaError, files_table, initialize_files_schema,
            store_binding_table, version_table,
        },
    },
    pool::{PostgresSettings, SslMode},
    schema::{MAX_TABLE_NAME_LEN, POSTGRES_MAX_IDENTIFIER_LEN, SchemaError, TableName},
};
use common::{Postgres, TempDir, test_store};
use sqlx::{AssertSqlSafe, PgPool};
use testcontainers::{
    GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::task::JoinSet;

async fn init(pool: &PgPool, files: &TableName) -> Result<(), FilesSchemaError> {
    initialize_files_schema(pool, files, &test_store()).await
}

fn schema_error(result: Result<(), FilesSchemaError>) -> SchemaError {
    match result {
        Err(FilesSchemaError::Schema(error)) => error,
        other => panic!("expected a schema error, got {other:?}"),
    }
}

async fn index_names(pool: &PgPool, table: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes WHERE tablename = $1 ORDER BY indexname",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn exec(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(pool)
        .await
        .unwrap();
}

fn table(pg: &Postgres, prefix: &str) -> TableName {
    files_table(&pg.table_name(prefix)).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn initialization_is_idempotent_and_concurrent_safe() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_init");
    let mut tasks = JoinSet::new();
    for _ in 0..6 {
        let (pool, files) = (pg.pool.clone(), files.clone());
        tasks.spawn(async move { init(&pool, &files).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    init(&pg.pool, &files).await.unwrap();
    let versions: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM {}",
        version_table(&files)
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap();
    assert_eq!(versions, [FILES_SCHEMA_VERSION]);
    let indexes = index_names(&pg.pool, files.as_str()).await;
    let expected: Vec<String> = [
        "_expiry_idx",
        "_lease_idx",
        "_list_idx",
        "_pending_idx",
        "_pkey",
        "_storage_uq",
    ]
    .iter()
    .map(|suffix| files.derived(suffix))
    .collect();
    assert_eq!(indexes, expected);
    let binding = store_binding_table(&files);
    assert_eq!(
        index_names(&pg.pool, &binding).await,
        [files.derived("_store_pkey")]
    );
    let bound: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("SELECT store_id FROM {binding}")))
            .fetch_all(&pg.pool)
            .await
            .unwrap();
    assert_eq!(bound, [test_store().as_str()]);
}

#[tokio::test]
async fn tables_with_different_names_coexist() {
    let pg = Postgres::start().await;
    let (a, b) = (table(&pg, "files_a"), table(&pg, "files_b"));
    init(&pg.pool, &a).await.unwrap();
    init(&pg.pool, &b).await.unwrap();
    init(&pg.pool, &a).await.unwrap();
}

#[tokio::test]
async fn version_mismatch_is_rejected() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_ver");
    init(&pg.pool, &files).await.unwrap();
    exec(
        &pg.pool,
        &format!("UPDATE {} SET version = 99", version_table(&files)),
    )
    .await;
    let error = schema_error(init(&pg.pool, &files).await);
    assert!(
        matches!(
            &error,
            SchemaError::VersionMismatch { stored: 99, expected, .. } if *expected == FILES_SCHEMA_VERSION
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn missing_columns_are_rejected() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_cols");
    exec(
        &pg.pool,
        &format!("CREATE TABLE {files} (id TEXT PRIMARY KEY, storage_key TEXT UNIQUE)"),
    )
    .await;
    let error = schema_error(init(&pg.pool, &files).await);
    let SchemaError::Incompatible(message) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    assert!(message.contains("missing columns: tenant_id"), "{message}");
    assert!(message.contains("claim_token"), "{message}");
}

#[tokio::test]
async fn a_wrong_primary_key_is_rejected() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_pk");
    init(&pg.pool, &files).await.unwrap();
    exec(
        &pg.pool,
        &format!(
            "ALTER TABLE {files} DROP CONSTRAINT {pkey}; \
             ALTER TABLE {files} ADD CONSTRAINT {pkey} PRIMARY KEY (tenant_id, id)",
            pkey = files.derived("_pkey")
        ),
    )
    .await;
    let error = schema_error(init(&pg.pool, &files).await);
    assert!(
        error
            .to_string()
            .contains("primary key (tenant_id, id), expected (id)"),
        "{error}"
    );
}

#[tokio::test]
async fn an_extra_unique_index_is_rejected() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_uq");
    init(&pg.pool, &files).await.unwrap();
    exec(
        &pg.pool,
        &format!("CREATE UNIQUE INDEX {files}_name_uq ON {files} (tenant_id, filename)"),
    )
    .await;
    let error = schema_error(init(&pg.pool, &files).await);
    assert!(
        error.to_string().contains(&format!(
            "unexpected unique index '{files}_name_uq' on (tenant_id, filename)"
        )),
        "{error}"
    );
}

#[tokio::test]
async fn a_failed_validation_leaves_no_version_stamp() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_rollback");
    exec(
        &pg.pool,
        &format!("CREATE TABLE {files} (id TEXT PRIMARY KEY)"),
    )
    .await;
    init(&pg.pool, &files).await.unwrap_err();
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(version_table(&files))
        .fetch_one(&pg.pool)
        .await
        .unwrap();
    assert!(!exists, "initialization is one transaction");
}

#[tokio::test]
async fn a_closed_pool_is_a_database_error() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_closed");
    pg.pool.close().await;
    assert!(matches!(
        schema_error(init(&pg.pool, &files).await),
        SchemaError::Database(_)
    ));
}

async fn open(
    pg: &Postgres,
    name: &str,
    store: &StoreIdentity,
) -> Result<(), FileCatalogInitError> {
    let files = files_table(name).unwrap();
    PostgresFileCatalog::new(pg.db.clone(), files, 1 << 20, store)
        .await
        .map(|_| ())
}

fn assert_store_mismatch(
    result: Result<(), FileCatalogInitError>,
    bound: &StoreIdentity,
    configured: &StoreIdentity,
) {
    let Err(error) = result else {
        panic!("a different store must be refused");
    };
    let FileCatalogInitError::Schema(FilesSchemaError::StoreMismatch {
        bound: got_bound,
        configured: got_configured,
    }) = &error
    else {
        panic!("expected StoreMismatch, got {error:?}");
    };
    assert_eq!((got_bound, got_configured), (bound, configured));
    let message = std::error::Error::source(&error).unwrap().to_string();
    assert!(message.contains(bound.as_str()), "{message}");
    assert!(message.contains(configured.as_str()), "{message}");
}

#[tokio::test]
async fn the_catalog_is_bound_to_its_first_store() {
    let pg = Postgres::start().await;
    let first = StoreIdentity::s3("files-a");
    let name = pg.table_name("files_bound");
    open(&pg, &name, &first).await.unwrap();
    open(&pg, &name, &first).await.unwrap();
    let other_bucket = StoreIdentity::s3("files-b");
    assert_store_mismatch(open(&pg, &name, &other_bucket).await, &first, &other_bucket);
    let gcs = StoreIdentity::gcs("files-a");
    assert_store_mismatch(open(&pg, &name, &gcs).await, &first, &gcs);
    open(&pg, &name, &first).await.unwrap();
    open(&pg, &pg.table_name("files_other"), &other_bucket)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_local_catalog_is_bound_to_its_canonical_root() {
    let pg = Postgres::start().await;
    let (a, b) = (TempDir::new(), TempDir::new());
    let hour = Duration::from_secs(3_600);
    let root_a = ObjectStoreFileStore::local(a.path(), hour).unwrap();
    std::fs::create_dir_all(a.path().join("sub")).unwrap();
    let root_a_again = ObjectStoreFileStore::local(&a.path().join("sub").join(".."), hour).unwrap();
    let root_b = ObjectStoreFileStore::local(b.path(), hour).unwrap();
    let name = pg.table_name("files_local");
    open(&pg, &name, root_a.identity()).await.unwrap();
    open(&pg, &name, root_a_again.identity()).await.unwrap();
    assert_store_mismatch(
        open(&pg, &name, root_b.identity()).await,
        root_a.identity(),
        root_b.identity(),
    );
}

#[tokio::test]
async fn a_failed_binding_check_leaves_the_schema_untouched() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_bind_tx");
    init(&pg.pool, &files).await.unwrap();
    let other = StoreIdentity::s3("elsewhere");
    assert!(matches!(
        initialize_files_schema(&pg.pool, &files, &other).await,
        Err(FilesSchemaError::StoreMismatch { .. })
    ));
    let bound: String = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT store_id FROM {}",
        store_binding_table(&files)
    )))
    .fetch_one(&pg.pool)
    .await
    .unwrap();
    assert_eq!(bound, test_store().as_str());
}

#[tokio::test]
async fn the_longest_names_sharing_a_prefix_get_distinct_objects() {
    let pg = Postgres::start().await;
    let prefix = "f".repeat(MAX_TABLE_NAME_LEN - 1);
    let (a, b) = (
        files_table(&format!("{prefix}a")).unwrap(),
        files_table(&format!("{prefix}b")).unwrap(),
    );
    assert!(files_table(&format!("{prefix}ab")).is_err());
    init(&pg.pool, &a).await.unwrap();
    init(&pg.pool, &b).await.unwrap();
    init(&pg.pool, &a).await.unwrap();
    let (a_indexes, b_indexes) = (
        index_names(&pg.pool, a.as_str()).await,
        index_names(&pg.pool, b.as_str()).await,
    );
    assert_eq!(a_indexes.len(), 6);
    assert_eq!(b_indexes.len(), 6);
    for name in a_indexes.iter().chain(&b_indexes) {
        assert!(name.len() <= POSTGRES_MAX_IDENTIFIER_LEN, "{name}");
    }
    assert!(
        a_indexes.iter().all(|name| !b_indexes.contains(name)),
        "{a_indexes:?} {b_indexes:?}"
    );
    for table in [&a, &b] {
        for derived in [version_table(table), store_binding_table(table)] {
            let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(&derived)
                .fetch_one(&pg.pool)
                .await
                .unwrap();
            assert!(exists, "{derived}");
        }
    }
}

#[tokio::test]
async fn servers_older_than_13_are_refused() {
    let container = GenericImage::new("postgres", "12-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let settings = PostgresSettings {
        ssl_mode: SslMode::Disable,
        ..PostgresSettings::new(Secret::new(format!(
            "postgres://postgres:postgres@{host}:{port}/postgres"
        )))
    };
    let mut connected = settings.connect().await;
    for _ in 0..60 {
        if connected.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        connected = settings.connect().await;
    }
    let db = connected.unwrap();
    let files = files_table("files_old").unwrap();
    let error = schema_error(init(db.pool(), &files).await);
    let SchemaError::UnsupportedServer { version_num } = error else {
        panic!("expected UnsupportedServer, got {error:?}");
    };
    assert!((120_000..130_000).contains(&version_num), "{version_num}");
    let created: bool = sqlx::query_scalar("SELECT to_regclass('files_old') IS NOT NULL")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(!created, "nothing is created on an unsupported server");
}
