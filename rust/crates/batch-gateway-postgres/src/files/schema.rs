// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! DDL and table contracts of the file catalog. One configured table holds
//! every file row; the store binding table, the usage ledger and index names
//! derive from it.

use crate::schema::{ExpectedTable, SchemaError, TableName};

/// Default name of the files table.
pub const DEFAULT_FILES_TABLE: &str = "batch_gateway_files";

/// The version stamped by builds before migrations in the files version
/// table when the catalog had no usage ledger.
pub(crate) const LEGACY_VERSION_WITHOUT_LEDGER: i64 = 1;

/// The last version stamped by builds before migrations in the files version
/// table.
pub(crate) const LEGACY_VERSION: i64 = 2;

/// Suffix of the version table of builds before migrations, the longest
/// derived name.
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

/// The version table builds before migrations kept for a files table.
pub(crate) fn legacy_version_table(files: &TableName) -> String {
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

/// The DDL creating the files table, its indexes and its store binding
/// table.
pub(crate) fn table_ddl(files: &TableName) -> Vec<String> {
    let pkey = files.derived(PRIMARY_KEY_SUFFIX);
    let unique = files.derived(STORAGE_KEY_UNIQUE_SUFFIX);
    let list = files.derived(LIST_INDEX_SUFFIX);
    let expiry = files.derived(EXPIRY_INDEX_SUFFIX);
    let pending = files.derived(PENDING_INDEX_SUFFIX);
    let lease = files.derived(LEASE_INDEX_SUFFIX);
    let binding = store_binding_table(files);
    let binding_key = files.derived(STORE_BINDING_KEY_SUFFIX);
    vec![
        format!(
            "CREATE TABLE {files} (\n\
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
        ),
        format!("CREATE INDEX {list} ON {files} (tenant_id, state, created_at, id)"),
        format!(
            "CREATE INDEX {expiry} ON {files} (expires_at) \
             WHERE state = 'ready' AND expires_at IS NOT NULL"
        ),
        format!("CREATE INDEX {pending} ON {files} (abandon_at) WHERE state = 'pending'"),
        format!(
            "CREATE INDEX {lease} ON {files} (lease_until) \
             WHERE state IN ('failed', 'deletion_pending')"
        ),
        format!(
            "CREATE TABLE {binding} (\
             singleton BOOLEAN CONSTRAINT {binding_key} PRIMARY KEY DEFAULT true CHECK (singleton), \
             store_id TEXT NOT NULL)"
        ),
    ]
}

/// The DDL creating the usage ledger of a files table and its index.
pub(crate) fn usage_ddl(files: &TableName) -> Vec<String> {
    let usage = usage_table(files);
    let usage_index = files.derived(USAGE_INDEX_SUFFIX);
    vec![
        format!("CREATE TABLE {usage} (tenant_id TEXT NOT NULL, bytes BIGINT NOT NULL)"),
        format!("CREATE INDEX {usage_index} ON {usage} (tenant_id)"),
    ]
}

/// The statement that fills an empty usage ledger from the rows: one entry
/// per tenant holding its nonzero `sum(bytes)` over its rows in every state.
pub(crate) fn fill_usage(files: &TableName) -> String {
    format!(
        "INSERT INTO {usage} (tenant_id, bytes) \
         SELECT tenant_id, sum(bytes)::bigint FROM {files} \
         GROUP BY tenant_id HAVING sum(bytes) <> 0",
        usage = usage_table(files)
    )
}

/// The contracts of the files table and its store binding table, which
/// every build had.
pub(crate) fn base_contracts(files: &TableName) -> Vec<(String, ExpectedTable)> {
    vec![
        (files.as_str().to_owned(), FILES_TABLE),
        (store_binding_table(files), STORE_BINDING_TABLE),
    ]
}

/// The contracts of every table of the file catalog.
pub(crate) fn contracts(files: &TableName) -> Vec<(String, ExpectedTable)> {
    let mut contracts = base_contracts(files);
    contracts.push((usage_table(files), USAGE_TABLE));
    contracts
}

#[cfg(test)]
mod tests {
    use crate::{
        files::schema::{
            DEFAULT_FILES_TABLE, EXPIRY_INDEX_SUFFIX, LEASE_INDEX_SUFFIX, LIST_INDEX_SUFFIX,
            PENDING_INDEX_SUFFIX, PRIMARY_KEY_SUFFIX, STORAGE_KEY_UNIQUE_SUFFIX,
            STORE_BINDING_KEY_SUFFIX, STORE_BINDING_SUFFIX, USAGE_INDEX_SUFFIX, USAGE_SUFFIX,
            VERSION_SUFFIX, files_table, fill_usage, legacy_version_table, table_ddl, usage_ddl,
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
        let ddl = table_ddl(&files);
        let [table, list, expiry, pending, lease, binding] = ddl.as_slice() else {
            panic!("unexpected statement count {}", ddl.len());
        };
        assert!(table.starts_with("CREATE TABLE f1 ("));
        assert!(table.contains("CONSTRAINT f1_pkey PRIMARY KEY"));
        assert!(table.contains("storage_key   TEXT   NOT NULL CONSTRAINT f1_storage_uq UNIQUE"));
        assert_eq!(
            list,
            "CREATE INDEX f1_list_idx ON f1 (tenant_id, state, created_at, id)"
        );
        assert!(expiry.contains(
            "f1_expiry_idx ON f1 (expires_at) WHERE state = 'ready' AND expires_at IS NOT NULL"
        ));
        assert!(pending.contains("f1_pending_idx ON f1 (abandon_at) WHERE state = 'pending'"));
        assert!(lease.contains(
            "f1_lease_idx ON f1 (lease_until) WHERE state IN ('failed', 'deletion_pending')"
        ));
        assert!(binding.starts_with(
            "CREATE TABLE f1_store_binding (singleton BOOLEAN CONSTRAINT f1_store_pkey PRIMARY KEY"
        ));
        assert_eq!(
            usage_ddl(&files),
            [
                "CREATE TABLE f1_usage (tenant_id TEXT NOT NULL, bytes BIGINT NOT NULL)",
                "CREATE INDEX f1_usage_idx ON f1_usage (tenant_id)",
            ]
        );
        assert_eq!(
            fill_usage(&files),
            "INSERT INTO f1_usage (tenant_id, bytes) SELECT tenant_id, sum(bytes)::bigint \
             FROM f1 GROUP BY tenant_id HAVING sum(bytes) <> 0"
        );
        assert_eq!(legacy_version_table(&files), "f1_schema_version");
        for statement in ddl.iter().chain(&usage_ddl(&files)) {
            assert_eq!(
                statement.matches("PRIMARY KEY").count() + statement.matches(" UNIQUE").count(),
                statement.matches("CONSTRAINT ").count(),
                "every key constraint is named: {statement}"
            );
        }
    }
}
