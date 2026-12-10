//! Files schema initialization against a real Postgres: idempotence,
//! concurrent initialization, version stamping, the upgrade from the schema
//! without a usage ledger, contract validation, the store binding and the
//! minimum server version.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::Duration;

use batch_gateway_core::{
    files::{
        catalog::FileCatalog as _,
        contracts::FilePurpose,
        store::{FileStore as _, StoreIdentity, object_store_adapter::ObjectStoreFileStore},
    },
    secret::Secret,
};
use batch_gateway_postgres::{
    files::{
        FileCatalogInitError, PostgresFileCatalog,
        schema::{
            FILES_SCHEMA_VERSION, FILES_SCHEMA_VERSION_WITHOUT_LEDGER, FilesSchemaError,
            files_table, initialize_files_schema, store_binding_table, usage_table, version_table,
        },
    },
    pool::{PostgresSettings, SslMode},
    schema::{MAX_TABLE_NAME_LEN, POSTGRES_MAX_IDENTIFIER_LEN, SchemaError, TableName},
};
use common::{Postgres, TempDir, completion, fid, new_file, owner, test_store};
use sqlx::{AssertSqlSafe, PgPool};
use testcontainers::{
    GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};
use tokio::task::JoinSet;

/// The DDL of a files catalog at schema version 1, before the usage
/// ledger; `{f}` is the files table.
const LEDGER_V1_DDL: &str = "\
CREATE TABLE IF NOT EXISTS {f} (
  id            TEXT   CONSTRAINT {f}_pkey PRIMARY KEY,
  tenant_id     TEXT   NOT NULL,
  owner_issuer  TEXT   NOT NULL,
  owner_subject TEXT   NOT NULL,
  storage_key   TEXT   NOT NULL CONSTRAINT {f}_storage_uq UNIQUE,
  filename      TEXT   NOT NULL,
  purpose       TEXT,
  state         TEXT   NOT NULL
                CHECK (state IN ('pending','ready','failed','deletion_pending')),
  bytes         BIGINT NOT NULL CHECK (bytes >= 0),
  created_at    BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,
  expires_at    BIGINT,
  lease_until   BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,
  claim_token   TEXT,
  charge_on_completion BOOLEAN NOT NULL DEFAULT false,
  abandon_at    BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS {f}_list_idx ON {f} (tenant_id, state, created_at, id);
CREATE INDEX IF NOT EXISTS {f}_expiry_idx ON {f} (expires_at) \
  WHERE state = 'ready' AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS {f}_pending_idx ON {f} (abandon_at) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS {f}_lease_idx ON {f} (lease_until) \
  WHERE state IN ('failed', 'deletion_pending');
CREATE TABLE IF NOT EXISTS {f}_schema_version (version BIGINT CONSTRAINT {f}_ver_pkey PRIMARY KEY);
CREATE TABLE IF NOT EXISTS {f}_store_binding (\
  singleton BOOLEAN CONSTRAINT {f}_store_pkey PRIMARY KEY DEFAULT true CHECK (singleton), \
  store_id TEXT NOT NULL);
";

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

/// Create `files` as the schema without a usage ledger left it, bound to
/// [`test_store`], with rows in every state across tenants. Returns the
/// expected ledger: each tenant's nonzero `sum(bytes)`.
async fn seed_v1(pg: &Postgres, files: &TableName) -> Vec<(String, i64)> {
    exec(&pg.pool, &LEDGER_V1_DDL.replace("{f}", files.as_str())).await;
    exec(
        &pg.pool,
        &format!(
            "INSERT INTO {} (version) VALUES ({FILES_SCHEMA_VERSION_WITHOUT_LEDGER}); \
             INSERT INTO {} (store_id) VALUES ('{}')",
            version_table(files),
            store_binding_table(files),
            test_store().as_str()
        ),
    )
    .await;
    let rows: [(&str, &str, &str, i64, bool); 10] = [
        ("t1", "pending", "", 100, false),
        ("t1", "ready", "batch", 40, false),
        ("t1", "failed", "", 30, false),
        ("t1", "deletion_pending", "user_data", 20, false),
        ("t1", "pending", "", 0, true),
        ("t1", "ready", "batch_output", 250, true),
        ("t2", "ready", "batch", 0, false),
        ("t2", "failed", "", 0, false),
        ("t3", "ready", "batch", 500, false),
        ("t3", "deletion_pending", "batch_output", 400, true),
    ];
    for (n, (tenant, state, purpose, bytes, on_completion)) in (1_u32..).zip(rows) {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {files} (id, tenant_id, owner_issuer, owner_subject, storage_key, \
             filename, purpose, state, bytes, charge_on_completion, abandon_at) \
             VALUES ($1, $2, 'issuer', 'alice', $3, 'f.jsonl', NULLIF($4, ''), $5, $6, $7, \
                     extract(epoch FROM now())::bigint + 900)"
        )))
        .bind(fid(n).as_str())
        .bind(tenant)
        .bind(format!("key-{}", fid(n)))
        .bind(purpose)
        .bind(state)
        .bind(bytes)
        .bind(on_completion)
        .execute(&pg.pool)
        .await
        .unwrap();
    }
    vec![("t1".to_owned(), 440), ("t3".to_owned(), 900)]
}

async fn version(pg: &Postgres, files: &TableName) -> Vec<i64> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM {}",
        version_table(files)
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap()
}

async fn ledger(pg: &Postgres, files: &TableName) -> Vec<(String, i64)> {
    sqlx::query_as(AssertSqlSafe(format!(
        "SELECT tenant_id, bytes FROM {} ORDER BY tenant_id, bytes",
        usage_table(files)
    )))
    .fetch_all(&pg.pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_catalog_without_a_usage_ledger_is_upgraded() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_v1");
    let expected = seed_v1(&pg, &files).await;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NULL")
            .bind(usage_table(&files))
            .fetch_one(&pg.pool)
            .await
            .unwrap(),
        "the old schema has no ledger"
    );
    let c = PostgresFileCatalog::new(pg.db.clone(), files.clone(), 1_000, &test_store())
        .await
        .unwrap();
    assert_eq!(version(&pg, &files).await, [FILES_SCHEMA_VERSION]);
    assert_eq!(ledger(&pg, &files).await, expected);
    pg.assert_ledger_matches_rows(&c).await;
    assert_eq!(
        index_names(&pg.pool, &usage_table(&files)).await,
        [files.derived("_usage_idx")]
    );

    init(&pg.pool, &files).await.unwrap();
    assert_eq!(
        ledger(&pg, &files).await,
        expected,
        "a later start does not fill the ledger again"
    );

    let (t1, t2, t3) = (owner("t1", "bob"), owner("t2", "bob"), owner("t3", "bob"));
    assert_eq!(
        c.create_pending(&new_file(&fid(20), &t1, 1_000))
            .await
            .unwrap(),
        560,
        "the rows from before the upgrade count against the quota"
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(21), &t1, 1)).await.unwrap(),
        0,
        "a tenant at its limit is refused"
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(22), &t3, 1_000))
            .await
            .unwrap(),
        100
    );
    assert_eq!(
        c.create_pending(&new_file(&fid(23), &t2, 1_000))
            .await
            .unwrap(),
        1_000,
        "a tenant whose rows hold no bytes has its whole quota"
    );
    c.complete_upload(
        &owner("t1", "alice"),
        &fid(1),
        &completion(60, FilePurpose::Batch),
    )
    .await
    .unwrap();
    assert_eq!(pg.usage(&c, "t1").await, 960);
    pg.exec(&c, "UPDATE {f} SET lease_until = 1").await;
    let claims = c
        .claim_cleanup(Duration::from_secs(3_600), 100)
        .await
        .unwrap();
    assert_eq!(claims.len(), 4, "{claims:?}");
    for claim in &claims {
        assert!(c.complete_cleanup(claim).await.unwrap());
    }
    assert_eq!(pg.usage(&c, "t1").await, 910);
    assert_eq!(pg.usage(&c, "t3").await, 600);
    pg.assert_ledger_matches_rows(&c).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_initialization_upgrades_once() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_v1_race");
    let expected = seed_v1(&pg, &files).await;
    let mut tasks = JoinSet::new();
    for _ in 0..8 {
        let (pool, files) = (pg.pool.clone(), files.clone());
        tasks.spawn(async move { init(&pool, &files).await });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(version(&pg, &files).await, [FILES_SCHEMA_VERSION]);
    assert_eq!(ledger(&pg, &files).await, expected);
}

#[tokio::test]
async fn unknown_versions_are_not_upgraded() {
    let pg = Postgres::start().await;
    for stored in [0, FILES_SCHEMA_VERSION + 1] {
        let files = table(&pg, "files_v_unknown");
        seed_v1(&pg, &files).await;
        exec(
            &pg.pool,
            &format!("UPDATE {} SET version = {stored}", version_table(&files)),
        )
        .await;
        let error = schema_error(init(&pg.pool, &files).await);
        assert!(
            matches!(
                &error,
                SchemaError::VersionMismatch { stored: got, expected, .. }
                    if *got == stored && *expected == FILES_SCHEMA_VERSION
            ),
            "{error:?}"
        );
        assert_eq!(version(&pg, &files).await, [stored]);
        let ledger_exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(usage_table(&files))
            .fetch_one(&pg.pool)
            .await
            .unwrap();
        assert!(!ledger_exists, "a refused initialization changes nothing");
    }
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
async fn the_binding_and_usage_tables_are_both_checked() {
    let pg = Postgres::start().await;
    let files = table(&pg, "files_derived");
    init(&pg.pool, &files).await.unwrap();
    let (binding, usage) = (store_binding_table(&files), usage_table(&files));
    exec(
        &pg.pool,
        &format!(
            "CREATE UNIQUE INDEX {binding}_uq ON {binding} (store_id); \
             ALTER TABLE {usage} ADD PRIMARY KEY (tenant_id)"
        ),
    )
    .await;
    let error = schema_error(init(&pg.pool, &files).await);
    let SchemaError::Incompatible(message) = &error else {
        panic!("expected Incompatible, got {error:?}");
    };
    assert!(
        message.contains(&format!(
            "table '{binding}' has unexpected unique index '{binding}_uq' on (store_id)"
        )),
        "{message}"
    );
    assert!(
        message.contains(&format!(
            "table '{usage}' has primary key (tenant_id), expected ()"
        )),
        "{message}"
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
