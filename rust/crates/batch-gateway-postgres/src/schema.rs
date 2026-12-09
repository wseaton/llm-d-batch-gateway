// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Schema initialization shared by every catalog: validated table names, the
//! initialization lock, idempotent DDL, table contract checks and the schema
//! version stamp.

use std::fmt;

use sqlx::{AssertSqlSafe, PgConnection, PgPool, Postgres, Row as _, Transaction};

/// Postgres truncates identifiers longer than this many bytes.
pub const POSTGRES_MAX_IDENTIFIER_LEN: usize = 63;

/// Longest suffix a derived index or table name may append to a
/// [`TableName`].
pub const MAX_SUFFIX_LEN: usize = 15;

/// Longest [`TableName`]: every name derived from it with a suffix of at
/// most [`MAX_SUFFIX_LEN`] bytes stays within the identifier limit, so two
/// tables never derive colliding truncated names.
pub const MAX_TABLE_NAME_LEN: usize = POSTGRES_MAX_IDENTIFIER_LEN - MAX_SUFFIX_LEN;

/// Oldest supported server version, as `server_version_num`.
/// `gen_random_uuid()` is built in from Postgres 13.
pub const MIN_SERVER_VERSION_NUM: i32 = 130_000;

/// A table name interpolated unquoted into SQL: a lowercase ASCII identifier
/// of at most [`MAX_TABLE_NAME_LEN`] bytes, leaving room for any suffix of at
/// most [`MAX_SUFFIX_LEN`] bytes.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TableName(String);

impl TableName {
    /// Validate `name` for a table whose longest derived suffix is
    /// `longest_suffix` bytes.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError::InvalidTableName`] for a `longest_suffix` of
    /// zero or above [`MAX_SUFFIX_LEN`], an empty name, one that does not
    /// start with a lowercase letter or underscore, one with characters other
    /// than lowercase letters, digits and underscores, or one longer than
    /// [`MAX_TABLE_NAME_LEN`].
    pub fn new(name: impl Into<String>, longest_suffix: usize) -> Result<Self, SchemaError> {
        let name = name.into();
        let reason = if longest_suffix == 0 || longest_suffix > MAX_SUFFIX_LEN {
            Some("derived suffixes must be between 1 and 15 bytes")
        } else if name.is_empty() {
            Some("must not be empty")
        } else if !name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') {
            Some("must start with a lowercase letter or underscore")
        } else if !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            Some("may contain only lowercase letters, digits and underscores")
        } else if name.len() > MAX_TABLE_NAME_LEN {
            Some("must be at most 48 bytes")
        } else {
            None
        };
        match reason {
            Some(reason) => Err(SchemaError::InvalidTableName { name, reason }),
            None => Ok(Self(name)),
        }
    }

    /// The name as written in SQL.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// This name followed by `suffix`, for derived tables and indexes.
    /// `suffix` is at most [`MAX_SUFFIX_LEN`] bytes, so the result fits the
    /// identifier limit.
    #[must_use]
    pub fn derived(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.0)
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Schema initialization failed.
#[derive(Debug, thiserror::Error)]
pub enum SchemaError {
    /// A configured table name is not a safe identifier.
    #[error("invalid table name `{name}`: {reason}")]
    InvalidTableName {
        /// The rejected name.
        name: String,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A statement failed.
    #[error("schema statement failed")]
    Database(#[source] sqlx::Error),
    /// An existing table does not match the contract; explicit repair needed.
    #[error("schema validation failed: {0}; database recreation required")]
    Incompatible(String),
    /// The server is older than [`MIN_SERVER_VERSION_NUM`].
    #[error(
        "postgres server version {version_num} is not supported; version 13 or newer is required"
    )]
    UnsupportedServer {
        /// The server's `server_version_num`.
        version_num: i32,
    },
    /// The stored schema version differs from the one this code writes.
    #[error("schema version mismatch in `{table}`: stored {stored}, expected {expected}")]
    VersionMismatch {
        /// The version table.
        table: String,
        /// The stored version.
        stored: i64,
        /// The version this code writes.
        expected: i64,
    },
}

/// The shape a generated table must have.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExpectedTable {
    /// Columns that must be present; extra columns are tolerated.
    pub(crate) columns: &'static [&'static str],
    /// The exact ordered primary key columns.
    pub(crate) primary_key: &'static [&'static str],
    /// Column sets of the unique indexes allowed beyond the primary key.
    pub(crate) unique_indexes: &'static [&'static [&'static str]],
}

/// Open the initialization transaction, check the server version and take
/// the schema lock, so that concurrent processes initialize one at a time.
pub(crate) async fn begin_initialization(
    pool: &PgPool,
) -> Result<Transaction<'_, Postgres>, SchemaError> {
    let mut tx = pool.begin().await.map_err(SchemaError::Database)?;
    let version_num: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(&mut *tx)
        .await
        .map_err(SchemaError::Database)?;
    check_server_version(&version_num)?;
    sqlx::query("SET LOCAL lock_timeout = '30s'")
        .execute(&mut *tx)
        .await
        .map_err(SchemaError::Database)?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtext('batch-gateway-schema-init'), hashtext(current_schema()))",
    )
    .execute(&mut *tx)
    .await
    .map_err(SchemaError::Database)?;
    Ok(tx)
}

/// Reject a `server_version_num` older than [`MIN_SERVER_VERSION_NUM`] or
/// one that does not parse.
fn check_server_version(version_num: &str) -> Result<(), SchemaError> {
    let parsed = version_num.trim().parse::<i32>().unwrap_or(0);
    if parsed < MIN_SERVER_VERSION_NUM {
        return Err(SchemaError::UnsupportedServer {
            version_num: parsed,
        });
    }
    Ok(())
}

/// Run DDL statements in order.
pub(crate) async fn run_ddl(
    connection: &mut PgConnection,
    ddl: &[String],
) -> Result<(), SchemaError> {
    for statement in ddl {
        sqlx::query(AssertSqlSafe(statement.as_str()))
            .execute(&mut *connection)
            .await
            .map_err(SchemaError::Database)?;
    }
    Ok(())
}

/// Compare an existing table against its contract.
pub(crate) async fn validate_table(
    connection: &mut PgConnection,
    table: &str,
    expected: ExpectedTable,
) -> Result<(), SchemaError> {
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name::text FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = $1",
    )
    .bind(table)
    .fetch_all(&mut *connection)
    .await
    .map_err(SchemaError::Database)?;
    let primary_key: Vec<String> = sqlx::query_scalar(
        "SELECT a.attname::text FROM pg_index i \
         JOIN pg_class t ON t.oid = i.indrelid \
         JOIN pg_namespace n ON n.oid = t.relnamespace \
         CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum \
         WHERE i.indisprimary AND k.ord <= i.indnkeyatts \
           AND t.relname = $1 AND n.nspname = current_schema() \
         ORDER BY k.ord",
    )
    .bind(table)
    .fetch_all(&mut *connection)
    .await
    .map_err(SchemaError::Database)?;
    let unique_rows = sqlx::query(
        "SELECT ix.relname::text AS index_name, array_agg(a.attname::text ORDER BY k.ord) AS columns \
         FROM pg_index i \
         JOIN pg_class t ON t.oid = i.indrelid \
         JOIN pg_class ix ON ix.oid = i.indexrelid \
         JOIN pg_namespace n ON n.oid = t.relnamespace \
         JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum \
         WHERE i.indisunique AND NOT i.indisprimary \
           AND t.relname = $1 AND n.nspname = current_schema() \
         GROUP BY ix.relname ORDER BY ix.relname",
    )
    .bind(table)
    .fetch_all(&mut *connection)
    .await
    .map_err(SchemaError::Database)?;
    let mut unique_indexes = Vec::with_capacity(unique_rows.len());
    for row in &unique_rows {
        let name: String = row.try_get("index_name").map_err(SchemaError::Database)?;
        let columns: Vec<String> = row.try_get("columns").map_err(SchemaError::Database)?;
        unique_indexes.push((name, columns));
    }
    let errors = table_deviations(table, expected, &columns, &primary_key, &unique_indexes);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(SchemaError::Incompatible(errors.join("; ")))
    }
}

/// Every way a discovered table deviates from its contract.
fn table_deviations(
    table: &str,
    expected: ExpectedTable,
    columns: &[String],
    primary_key: &[String],
    unique_indexes: &[(String, Vec<String>)],
) -> Vec<String> {
    let mut errors = Vec::new();
    let missing: Vec<&str> = expected
        .columns
        .iter()
        .filter(|column| !columns.iter().any(|actual| actual == *column))
        .copied()
        .collect();
    if !missing.is_empty() {
        errors.push(format!(
            "table '{table}' is missing columns: {}",
            missing.join(", ")
        ));
    }
    if primary_key
        .iter()
        .map(String::as_str)
        .ne(expected.primary_key.iter().copied())
    {
        errors.push(format!(
            "table '{table}' has primary key ({}), expected ({})",
            primary_key.join(", "),
            expected.primary_key.join(", ")
        ));
    }
    for (name, index_columns) in unique_indexes {
        let allowed = expected.unique_indexes.iter().any(|allowed| {
            allowed.len() == index_columns.len()
                && allowed
                    .iter()
                    .all(|column| index_columns.iter().any(|actual| actual == column))
        });
        if !allowed {
            errors.push(format!(
                "table '{table}' has unexpected unique index '{name}' on ({})",
                index_columns.join(", ")
            ));
        }
    }
    errors
}

/// The version stamped in `version_table`, if any.
pub(crate) async fn stored_schema_version(
    connection: &mut PgConnection,
    version_table: &str,
) -> Result<Option<i64>, SchemaError> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM {version_table}"
    )))
    .fetch_optional(&mut *connection)
    .await
    .map_err(SchemaError::Database)
}

/// Stamp `version` in an empty `version_table`.
pub(crate) async fn stamp_schema_version(
    connection: &mut PgConnection,
    version_table: &str,
    version: i64,
) -> Result<(), SchemaError> {
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {version_table} (version) VALUES ($1) ON CONFLICT (version) DO NOTHING"
    )))
    .bind(version)
    .execute(connection)
    .await
    .map_err(SchemaError::Database)?;
    Ok(())
}

/// Stamp the schema version on first use, or check it matches.
pub(crate) async fn check_schema_version(
    connection: &mut PgConnection,
    version_table: &str,
    expected: i64,
) -> Result<(), SchemaError> {
    match stored_schema_version(connection, version_table).await? {
        None => stamp_schema_version(connection, version_table, expected).await,
        Some(version) if version == expected => Ok(()),
        Some(stored) => Err(SchemaError::VersionMismatch {
            table: version_table.to_owned(),
            stored,
            expected,
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::schema::{
        ExpectedTable, MAX_SUFFIX_LEN, MAX_TABLE_NAME_LEN, POSTGRES_MAX_IDENTIFIER_LEN,
        SchemaError, TableName, check_server_version, table_deviations,
    };

    const CONTRACT: ExpectedTable = ExpectedTable {
        columns: &["id", "key", "state"],
        primary_key: &["id"],
        unique_indexes: &[&["key"]],
    };

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn table_names_are_validated() {
        for good in ["files", "_files", "f1", "batch_gateway_files"] {
            assert_eq!(TableName::new(good, 15).unwrap().as_str(), good);
        }
        for bad in [
            "",
            "Files",
            "1files",
            "bad-name",
            "files;drop",
            "fïles",
            "a b",
        ] {
            assert!(
                matches!(
                    TableName::new(bad, 5),
                    Err(SchemaError::InvalidTableName { .. })
                ),
                "{bad:?}"
            );
        }
        let longest = TableName::new("a".repeat(MAX_TABLE_NAME_LEN), 1).unwrap();
        assert_eq!(
            longest.derived(&"_".repeat(MAX_SUFFIX_LEN)).len(),
            POSTGRES_MAX_IDENTIFIER_LEN
        );
        assert!(TableName::new("a".repeat(49), 1).is_err());
        assert!(TableName::new("a".repeat(49), 15).is_err());
        for allowance in [0, MAX_SUFFIX_LEN + 1, usize::MAX] {
            assert!(
                matches!(
                    TableName::new("files", allowance),
                    Err(SchemaError::InvalidTableName { .. })
                ),
                "allowance {allowance}"
            );
        }
        let name = TableName::new("files", 5).unwrap();
        assert_eq!(name.derived("_pkey"), "files_pkey");
        assert_eq!(name.to_string(), "files");
    }

    #[test]
    fn old_servers_are_rejected() {
        check_server_version("130000").unwrap();
        check_server_version("170004\n").unwrap();
        for old in ["120017", "90624", "", "garbage"] {
            assert!(
                matches!(
                    check_server_version(old),
                    Err(SchemaError::UnsupportedServer { .. })
                ),
                "{old:?}"
            );
        }
    }

    #[test]
    fn matching_tables_have_no_deviations() {
        let columns = strings(&["id", "key", "state", "extra"]);
        let unique = vec![("t_key".to_owned(), strings(&["key"]))];
        assert!(table_deviations("t", CONTRACT, &columns, &strings(&["id"]), &unique).is_empty());
    }

    #[test]
    fn deviations_are_all_reported() {
        let unique = vec![
            ("t_key".to_owned(), strings(&["key"])),
            ("t_state".to_owned(), strings(&["state"])),
        ];
        let errors = table_deviations(
            "t",
            CONTRACT,
            &strings(&["id", "key"]),
            &strings(&["id", "key"]),
            &unique,
        );
        assert_eq!(errors.len(), 3, "{errors:?}");
        assert!(errors[0].contains("missing columns: state"));
        assert!(errors[1].contains("primary key (id, key)"));
        assert!(errors[2].contains("t_state"));
        let no_key = table_deviations("t", CONTRACT, &strings(&["id", "key", "state"]), &[], &[]);
        assert_eq!(no_key.len(), 1);
        assert!(no_key[0].contains("primary key ()"));
    }
}
