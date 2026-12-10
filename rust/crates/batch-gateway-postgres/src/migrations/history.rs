//! The migration history table: its DDL, reads and writes.

use sqlx::{AssertSqlSafe, PgConnection, Row as _};

use crate::migrations::{
    AppliedMigration, Checksum, HISTORY_TABLE, Migration, MigrationError, MigrationNumber,
    SchemaTables, is_undefined_table,
};

/// Create [`HISTORY_TABLE`] if it does not exist.
pub(crate) async fn create(connection: &mut PgConnection) -> Result<(), MigrationError> {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (\n\
         \x20 files_table    TEXT        NOT NULL,\n\
         \x20 batches_table  TEXT        NOT NULL,\n\
         \x20 number         INTEGER     NOT NULL CHECK (number > 0),\n\
         \x20 name           TEXT        NOT NULL,\n\
         \x20 checksum       TEXT        NOT NULL,\n\
         \x20 min_compatible INTEGER     NOT NULL CHECK (min_compatible BETWEEN 1 AND number),\n\
         \x20 adopted_from   TEXT,\n\
         \x20 applied_at     TIMESTAMPTZ NOT NULL DEFAULT now(),\n\
         \x20 CONSTRAINT {HISTORY_TABLE}_pkey PRIMARY KEY (files_table, batches_table, number)\n\
         )"
    )))
    .execute(connection)
    .await?;
    Ok(())
}

/// The applied migrations of `tables` in order; none when the history
/// table does not exist.
pub(crate) async fn read(
    connection: &mut PgConnection,
    tables: &SchemaTables,
) -> Result<Vec<AppliedMigration>, MigrationError> {
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT number, name, checksum, min_compatible, adopted_from, \
         to_char(applied_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
         FROM {HISTORY_TABLE} WHERE files_table = $1 AND batches_table = $2 ORDER BY number"
    )))
    .bind(tables.files.as_str())
    .bind(tables.batches.as_str())
    .fetch_all(connection)
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) if is_undefined_table(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    rows.iter()
        .map(|row| {
            Ok(AppliedMigration {
                number: MigrationNumber(row.try_get(0)?),
                name: row.try_get(1)?,
                checksum: row.try_get(2)?,
                min_compatible: MigrationNumber(row.try_get(3)?),
                adopted_from: row.try_get(4)?,
                applied_at: row.try_get(5)?,
            })
        })
        .collect::<Result<_, sqlx::Error>>()
        .map_err(MigrationError::Database)
}

/// Record `migration` as applied to `tables`.
pub(crate) async fn record(
    connection: &mut PgConnection,
    tables: &SchemaTables,
    migration: &Migration,
    checksum: &Checksum,
    min_compatible: MigrationNumber,
    adopted_from: Option<String>,
) -> Result<(), MigrationError> {
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {HISTORY_TABLE} \
         (files_table, batches_table, number, name, checksum, min_compatible, adopted_from) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)"
    )))
    .bind(tables.files.as_str())
    .bind(tables.batches.as_str())
    .bind(migration.number.get())
    .bind(migration.name)
    .bind(checksum.as_str())
    .bind(min_compatible.get())
    .bind(adopted_from)
    .execute(connection)
    .await?;
    Ok(())
}
