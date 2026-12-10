// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! DDL and initialization of the file catalog schema. One configured table
//! holds every file row; the version table, the store binding table and index
//! names derive from it.

use batch_gateway_core::files::store::StoreIdentity;
use sqlx::PgPool;

use crate::schema::{
    ExpectedTable, SchemaError, TableName, begin_initialization, run_ddl, stamp_schema_version,
    stored_schema_version, validate_tables,
};

/// Default name of the files table.
pub const DEFAULT_FILES_TABLE: &str = "batch_gateway_files";

/// Current files schema version. Bump it when the DDL changes.
pub const FILES_SCHEMA_VERSION: i64 = 2;

/// The files schema version before the usage ledger, which initialization
/// upgrades in place.
pub const FILES_SCHEMA_VERSION_WITHOUT_LEDGER: i64 = 1;

/// Suffix of the schema version table, the longest derived name.
const VERSION_SUFFIX: &str = "_schema_version";

/// Suffix of the table recording which byte store the catalog belongs to.
const STORE_BINDING_SUFFIX: &str = "_store_binding";

/// Suffix of the store binding table primary-key constraint.
const STORE_BINDING_KEY_SUFFIX: &str = "_store_pkey";

/// Suffix of the tenant usage ledger table.
const USAGE_SUFFIX: &str = "_usage";

/// Suffix of the usage ledger's tenant index.
const USAGE_INDEX_SUFFIX: &str = "_usage_idx";

/// Suffix of the listing index.
const LIST_INDEX_SUFFIX: &str = "_list_idx";

/// Suffix of the partial index behind the expiry sweep.
const EXPIRY_INDEX_SUFFIX: &str = "_expiry_idx";

/// Suffix of the partial index behind the abandoned-upload sweep.
const PENDING_INDEX_SUFFIX: &str = "_pending_idx";

/// Suffix of the partial index behind the cleanup lease claim.
const LEASE_INDEX_SUFFIX: &str = "_lease_idx";

/// Suffix of the files table primary-key constraint.
const PRIMARY_KEY_SUFFIX: &str = "_pkey";

/// Suffix of the unique constraint on `storage_key`.
const STORAGE_KEY_UNIQUE_SUFFIX: &str = "_storage_uq";

/// Suffix of the schema version table primary-key constraint.
const VERSION_KEY_SUFFIX: &str = "_ver_pkey";

/// Columns the files table must contain.
const FILES_COLUMNS: &[&str] = &[
    "id",
    "tenant_id",
    "owner_issuer",
    "owner_subject",
    "storage_key",
    "filename",
    "purpose",
    "state",
    "bytes",
    "created_at",
    "expires_at",
    "lease_until",
    "claim_token",
    "charge_on_completion",
    "abandon_at",
];

/// The files table contract: primary key `id` and a unique `storage_key`.
const FILES_TABLE: ExpectedTable = ExpectedTable {
    columns: FILES_COLUMNS,
    primary_key: &["id"],
    unique_indexes: &[&["storage_key"]],
};

/// The store binding table contract: one row keyed by a constant.
const STORE_BINDING_TABLE: ExpectedTable = ExpectedTable {
    columns: &["singleton", "store_id"],
    primary_key: &["singleton"],
    unique_indexes: &[],
};

/// The usage ledger contract: tenant and signed byte change, no keys.
const USAGE_TABLE: ExpectedTable = ExpectedTable {
    columns: &["tenant_id", "bytes"],
    primary_key: &[],
    unique_indexes: &[],
};

/// Validate a files table name, leaving room for every derived name.
///
/// # Errors
///
/// Returns [`SchemaError::InvalidTableName`] for a name that is not a
/// lowercase identifier of at most 48 bytes.
pub fn files_table(name: &str) -> Result<TableName, SchemaError> {
    TableName::new(name, VERSION_SUFFIX.len())
}

/// The schema version table of a files table.
#[must_use]
pub fn version_table(files: &TableName) -> String {
    files.derived(VERSION_SUFFIX)
}

/// The usage ledger of a files table: signed byte changes per tenant whose
/// sum is the tenant's `sum(bytes)` over its file rows.
#[must_use]
pub fn usage_table(files: &TableName) -> String {
    files.derived(USAGE_SUFFIX)
}

/// The store binding table of a files table.
#[must_use]
pub fn store_binding_table(files: &TableName) -> String {
    files.derived(STORE_BINDING_SUFFIX)
}

/// The idempotent DDL creating the files table. Its indexes and the version
/// table come from [`dependent_ddl`], run only once the table passes
/// validation.
pub(crate) fn table_ddl(files: &TableName) -> String {
    let pkey = files.derived(PRIMARY_KEY_SUFFIX);
    let unique = files.derived(STORAGE_KEY_UNIQUE_SUFFIX);
    format!(
        "CREATE TABLE IF NOT EXISTS {files} (\n\
         \x20 id            TEXT   CONSTRAINT {pkey} PRIMARY KEY,\n\
         \x20 tenant_id     TEXT   NOT NULL,\n\
         \x20 owner_issuer  TEXT   NOT NULL,\n\
         \x20 owner_subject TEXT   NOT NULL,\n\
         \x20 storage_key   TEXT   NOT NULL CONSTRAINT {unique} UNIQUE,\n\
         \x20 filename      TEXT   NOT NULL,\n\
         \x20 purpose       TEXT,\n\
         \x20 state         TEXT   NOT NULL\n\
         \x20               CHECK (state IN ('pending','ready','failed','deletion_pending')),\n\
         \x20 bytes         BIGINT NOT NULL CHECK (bytes >= 0),\n\
         \x20 created_at    BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,\n\
         \x20 expires_at    BIGINT,\n\
         \x20 lease_until   BIGINT NOT NULL DEFAULT extract(epoch FROM now())::bigint,\n\
         \x20 claim_token   TEXT,\n\
         \x20 charge_on_completion BOOLEAN NOT NULL DEFAULT false,\n\
         \x20 abandon_at    BIGINT NOT NULL\n\
         )"
    )
}

/// The idempotent DDL for the indexes of a validated files table and its
/// version table.
pub(crate) fn dependent_ddl(files: &TableName) -> Vec<String> {
    let list = files.derived(LIST_INDEX_SUFFIX);
    let expiry = files.derived(EXPIRY_INDEX_SUFFIX);
    let pending = files.derived(PENDING_INDEX_SUFFIX);
    let lease = files.derived(LEASE_INDEX_SUFFIX);
    let versions = version_table(files);
    let version_key = files.derived(VERSION_KEY_SUFFIX);
    let binding = store_binding_table(files);
    let binding_key = files.derived(STORE_BINDING_KEY_SUFFIX);
    let usage = usage_table(files);
    let usage_index = files.derived(USAGE_INDEX_SUFFIX);
    vec![
        format!("CREATE INDEX IF NOT EXISTS {list} ON {files} (tenant_id, state, created_at, id)"),
        format!(
            "CREATE INDEX IF NOT EXISTS {expiry} ON {files} (expires_at) \
             WHERE state = 'ready' AND expires_at IS NOT NULL"
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {pending} ON {files} (abandon_at) WHERE state = 'pending'"
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS {lease} ON {files} (lease_until) \
             WHERE state IN ('failed', 'deletion_pending')"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {versions} (version BIGINT CONSTRAINT {version_key} PRIMARY KEY)"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {binding} (\
             singleton BOOLEAN CONSTRAINT {binding_key} PRIMARY KEY DEFAULT true CHECK (singleton), \
             store_id TEXT NOT NULL)"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {usage} (tenant_id TEXT NOT NULL, bytes BIGINT NOT NULL)"
        ),
        format!("CREATE INDEX IF NOT EXISTS {usage_index} ON {usage} (tenant_id)"),
    ]
}

/// The statements that bring a validated catalog at
/// [`FILES_SCHEMA_VERSION_WITHOUT_LEDGER`] to [`FILES_SCHEMA_VERSION`]: fill
/// the usage ledger from the rows, then set the version.
pub(crate) fn ledger_upgrade(files: &TableName) -> Vec<String> {
    let usage = usage_table(files);
    let versions = version_table(files);
    vec![
        format!("DELETE FROM {usage}"),
        format!(
            "INSERT INTO {usage} (tenant_id, bytes) \
             SELECT tenant_id, sum(bytes)::bigint FROM {files} \
             GROUP BY tenant_id HAVING sum(bytes) <> 0"
        ),
        format!("UPDATE {versions} SET version = {FILES_SCHEMA_VERSION}"),
    ]
}

/// Create the files table if needed and check it against its contract,
/// create its indexes and usage ledger, stamp, upgrade or check the schema
/// version, and bind the catalog to `store` or check the existing binding,
/// in one transaction under the schema lock.
///
/// A catalog at [`FILES_SCHEMA_VERSION_WITHOUT_LEDGER`] is upgraded: its
/// usage ledger is filled with one entry per tenant holding the tenant's
/// nonzero `sum(bytes)` over its rows in every state, then the version is
/// set to [`FILES_SCHEMA_VERSION`].
///
/// The first initialization records `store`; every later one must name the
/// same store, so a catalog never points at rows whose bytes live elsewhere.
///
/// # Errors
///
/// Returns [`FilesSchemaError::Schema`] for a failed statement, an older
/// server, an incompatible existing table, or a stored version other than
/// these two, and [`FilesSchemaError::StoreMismatch`] when the catalog is
/// bound to another store.
pub async fn initialize_files_schema(
    pool: &PgPool,
    files: &TableName,
    store: &StoreIdentity,
) -> Result<(), FilesSchemaError> {
    let mut tx = begin_initialization(pool).await?;
    run_ddl(&mut tx, &[table_ddl(files)]).await?;
    validate_tables(&mut tx, &[(files.as_str(), FILES_TABLE)]).await?;
    run_ddl(&mut tx, &dependent_ddl(files)).await?;
    let binding = store_binding_table(files);
    validate_tables(
        &mut tx,
        &[
            (&binding, STORE_BINDING_TABLE),
            (&usage_table(files), USAGE_TABLE),
        ],
    )
    .await?;
    let versions = version_table(files);
    match stored_schema_version(&mut tx, &versions).await? {
        None => stamp_schema_version(&mut tx, &versions, FILES_SCHEMA_VERSION).await?,
        Some(FILES_SCHEMA_VERSION) => {}
        Some(FILES_SCHEMA_VERSION_WITHOUT_LEDGER) => {
            run_ddl(&mut tx, &ledger_upgrade(files)).await?
        }
        Some(stored) => {
            return Err(SchemaError::VersionMismatch {
                table: versions,
                stored,
                expected: FILES_SCHEMA_VERSION,
            }
            .into());
        }
    }
    let bound: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "WITH bound AS (INSERT INTO {binding} (store_id) VALUES ($1) \
         ON CONFLICT (singleton) DO NOTHING RETURNING store_id) \
         SELECT store_id FROM bound UNION ALL SELECT store_id FROM {binding} LIMIT 1"
    )))
    .bind(store.as_str())
    .fetch_one(&mut *tx)
    .await
    .map_err(SchemaError::Database)?;
    if bound != store.as_str() {
        return Err(FilesSchemaError::StoreMismatch {
            bound: StoreIdentity::new(bound),
            configured: store.clone(),
        });
    }
    tx.commit().await.map_err(SchemaError::Database)?;
    Ok(())
}

/// The files schema could not be initialized.
#[derive(Debug, thiserror::Error)]
pub enum FilesSchemaError {
    /// Creating or validating the schema failed.
    #[error(transparent)]
    Schema(#[from] SchemaError),
    /// The catalog is bound to a different byte store than the one
    /// configured. Point the gateway back at the bound store, or use another
    /// files table for the new store.
    #[error("file catalog is bound to byte store `{bound}` but `{configured}` is configured")]
    StoreMismatch {
        /// The store recorded at first initialization.
        bound: StoreIdentity,
        /// The store this process was configured with.
        configured: StoreIdentity,
    },
}

#[cfg(test)]
mod tests {
    use crate::{
        files::schema::{
            DEFAULT_FILES_TABLE, EXPIRY_INDEX_SUFFIX, LEASE_INDEX_SUFFIX, LIST_INDEX_SUFFIX,
            PENDING_INDEX_SUFFIX, PRIMARY_KEY_SUFFIX, STORAGE_KEY_UNIQUE_SUFFIX,
            STORE_BINDING_KEY_SUFFIX, STORE_BINDING_SUFFIX, USAGE_INDEX_SUFFIX, USAGE_SUFFIX,
            VERSION_KEY_SUFFIX, VERSION_SUFFIX, dependent_ddl, files_table, table_ddl,
        },
        schema::{MAX_SUFFIX_LEN, POSTGRES_MAX_IDENTIFIER_LEN},
    };

    #[test]
    fn table_name_leaves_room_for_derived_names() {
        files_table(DEFAULT_FILES_TABLE).unwrap();
        let longest = files_table(&"a".repeat(48)).unwrap();
        for suffix in [
            VERSION_SUFFIX,
            STORE_BINDING_SUFFIX,
            STORE_BINDING_KEY_SUFFIX,
            LIST_INDEX_SUFFIX,
            EXPIRY_INDEX_SUFFIX,
            PENDING_INDEX_SUFFIX,
            LEASE_INDEX_SUFFIX,
            PRIMARY_KEY_SUFFIX,
            STORAGE_KEY_UNIQUE_SUFFIX,
            VERSION_KEY_SUFFIX,
            USAGE_SUFFIX,
            USAGE_INDEX_SUFFIX,
        ] {
            assert!(suffix.len() <= MAX_SUFFIX_LEN, "{suffix}");
            assert!(longest.derived(suffix).len() <= POSTGRES_MAX_IDENTIFIER_LEN);
        }
        assert!(files_table(&"a".repeat(49)).is_err());
        for bad in ["Files", "bad-name", "", "1files"] {
            assert!(files_table(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn ddl_names_every_object_after_the_table() {
        let files = files_table("f1").unwrap();
        let table = table_ddl(&files);
        let ddl = dependent_ddl(&files);
        let [
            list,
            expiry,
            pending,
            lease,
            versions,
            binding,
            usage,
            usage_index,
        ] = ddl.as_slice()
        else {
            panic!("unexpected statement count {}", ddl.len());
        };
        assert!(table.starts_with("CREATE TABLE IF NOT EXISTS f1 ("));
        assert!(table.contains("CONSTRAINT f1_pkey PRIMARY KEY"));
        assert!(table.contains("storage_key   TEXT   NOT NULL CONSTRAINT f1_storage_uq UNIQUE"));
        assert_eq!(
            list,
            "CREATE INDEX IF NOT EXISTS f1_list_idx ON f1 (tenant_id, state, created_at, id)"
        );
        assert!(expiry.contains(
            "f1_expiry_idx ON f1 (expires_at) WHERE state = 'ready' AND expires_at IS NOT NULL"
        ));
        assert!(pending.contains("f1_pending_idx ON f1 (abandon_at) WHERE state = 'pending'"));
        assert!(binding.starts_with(
            "CREATE TABLE IF NOT EXISTS f1_store_binding (singleton BOOLEAN CONSTRAINT f1_store_pkey PRIMARY KEY"
        ));
        assert!(lease.contains(
            "f1_lease_idx ON f1 (lease_until) WHERE state IN ('failed', 'deletion_pending')"
        ));
        assert_eq!(
            versions,
            "CREATE TABLE IF NOT EXISTS f1_schema_version (version BIGINT CONSTRAINT f1_ver_pkey PRIMARY KEY)"
        );
        assert_eq!(
            usage,
            "CREATE TABLE IF NOT EXISTS f1_usage (tenant_id TEXT NOT NULL, bytes BIGINT NOT NULL)"
        );
        assert_eq!(
            usage_index,
            "CREATE INDEX IF NOT EXISTS f1_usage_idx ON f1_usage (tenant_id)"
        );
        for statement in ddl.iter().chain([&table]) {
            assert_eq!(
                statement.matches("PRIMARY KEY").count() + statement.matches(" UNIQUE").count(),
                statement.matches("CONSTRAINT ").count(),
                "every key constraint is named: {statement}"
            );
        }
    }
}
