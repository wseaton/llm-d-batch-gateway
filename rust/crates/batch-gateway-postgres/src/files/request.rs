// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Request-path operations of the file catalog.
//!
//! Every `*_once` function is one attempt in its own transaction, so the
//! retry wrapper can repeat it. Lookups filter by `tenant_id` and `id`; the
//! full creating owner is only stored. Each transition is one conditional
//! statement; when it matches no row, a follow-up `SELECT` decides between an
//! idempotent retry, a conflict and not-found.

use batch_gateway_core::{
    files::{
        catalog::{CatalogBackendError, FileCharge, FileCompletion, NewFile, StoredFile},
        model::{FileId, FileInfo, FileListQuery, FilePage},
    },
    owner::StateOwner,
    pagination::{Page, SortOrder},
};
use sqlx::{AssertSqlSafe, Postgres, Row as _, Transaction, postgres::PgRow};

use crate::{
    files::{Attempt, Domain, NOW, PostgresFileCatalog, QUOTA_LOCK_SQL, secs_ceil, to_i64, to_u64},
    retry::invalid,
};

/// A transaction on the catalog pool.
type Tx<'a> = Transaction<'a, Postgres>;

/// `(tenant_id, owner_issuer, owner_subject, storage_key, filename, state,
/// bytes, charge_on_completion)`.
type ExistingRow = (String, String, String, String, String, String, i64, bool);

/// Columns selected for a client-visible record.
const RECORD_COLUMNS: &str = "id, bytes, created_at, expires_at, filename, purpose";

/// Visibility predicate: a ready, unexpired file.
fn visible() -> String {
    format!("state = 'ready' AND (expires_at IS NULL OR expires_at > {NOW})")
}

/// Whether `e` is a unique-constraint violation (`23505`).
fn is_unique_violation(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code == "23505")
}

/// Decode a record row. A malformed ID or purpose is corrupt.
pub(crate) fn record_from_row(row: &PgRow) -> Result<FileInfo, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let id: String = row.try_get("id").map_err(decode)?;
    let purpose: Option<String> = row.try_get("purpose").map_err(decode)?;
    Ok(FileInfo {
        id: id
            .parse()
            .map_err(|_malformed| invalid("stored file id is malformed"))?,
        bytes: to_u64(row.try_get("bytes").map_err(decode)?, "bytes")?,
        created_at: row.try_get("created_at").map_err(decode)?,
        expires_at: row.try_get("expires_at").map_err(decode)?,
        filename: row.try_get("filename").map_err(decode)?,
        purpose: purpose
            .ok_or_else(|| invalid("ready file has no purpose"))?
            .parse()
            .map_err(|_unknown| invalid("stored file purpose is unknown"))?,
    })
}

/// One attempt of `create_pending`. A reserving upload takes the tenant
/// quota lock, accepts an identical retry, then reserves
/// `min(max_bytes, remaining quota)`, which is zero for a tenant at its
/// limit. An upload charged on completion reserves nothing and skips the
/// lock.
pub(crate) async fn create_pending_once(c: &PostgresFileCatalog, file: &NewFile) -> Attempt<u64> {
    let tenant = file.owner.tenant_id();
    let abandon_after = secs_ceil(file.abandon_after)?;
    let mut tx = c.begin().await?;
    if let FileCharge::Reserve { .. } = file.charge {
        sqlx::query(QUOTA_LOCK_SQL)
            .bind(c.files.as_str())
            .bind(tenant)
            .execute(&mut *tx)
            .await
            .map_err(|e| c.backend_error(&e))?;
    }
    if let Some(outcome) = identical_pending(c, &mut tx, file).await? {
        return Ok(outcome);
    }
    let reserve = match file.charge {
        FileCharge::Reserve { max_bytes } => {
            let used = tenant_usage(c, &mut tx, tenant).await?;
            let remaining = c.tenant_limit_bytes.saturating_sub(used).max(0);
            remaining.min(i64::try_from(max_bytes).unwrap_or(i64::MAX))
        }
        FileCharge::OnCompletion => 0,
    };
    match insert_pending(c, &mut tx, file, reserve, abandon_after).await {
        Ok(()) => {}
        Err(e) if is_unique_violation(&e) => return Ok(Err(Domain::Conflict)),
        Err(e) => return Err(c.backend_error(&e)),
    }
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(Ok(to_u64(reserve, "reserve")?))
}

/// If a row with the same `id` exists: its reservation when it is a pending
/// retry of `file` with the same charge and a reservation not above
/// `max_bytes`, else a conflict.
async fn identical_pending(
    c: &PostgresFileCatalog,
    tx: &mut Tx<'_>,
    file: &NewFile,
) -> Result<Option<Result<u64, Domain>>, CatalogBackendError> {
    let existing: Option<ExistingRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT tenant_id, owner_issuer, owner_subject, storage_key, filename, state, bytes, \
         charge_on_completion FROM {} WHERE id = $1",
        c.files
    )))
    .bind(file.id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    let Some((tenant, issuer, subject, key, filename, state, bytes, on_completion)) = existing
    else {
        return Ok(None);
    };
    let same_charge = match file.charge {
        FileCharge::Reserve { max_bytes } => {
            !on_completion && i128::from(bytes) <= i128::from(max_bytes)
        }
        FileCharge::OnCompletion => on_completion && bytes == 0,
    };
    let identical = tenant == file.owner.tenant_id()
        && issuer == file.owner.issuer()
        && subject == file.owner.subject()
        && key == file.storage_key
        && filename == file.filename
        && state == "pending"
        && same_charge;
    if !identical {
        return Ok(Some(Err(Domain::Conflict)));
    }
    Ok(Some(Ok(to_u64(bytes, "bytes")?)))
}

/// The tenant's usage: `sum(bytes)` over all its rows.
async fn tenant_usage(
    c: &PostgresFileCatalog,
    tx: &mut Tx<'_>,
    tenant: &str,
) -> Result<i64, CatalogBackendError> {
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT coalesce(sum(bytes), 0)::bigint FROM {} WHERE tenant_id = $1",
        c.files
    )))
    .bind(tenant)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| c.backend_error(&e))
}

/// Insert the pending row, abandoned `abandon_after` seconds from now.
async fn insert_pending(
    c: &PostgresFileCatalog,
    tx: &mut Tx<'_>,
    file: &NewFile,
    reserve: i64,
    abandon_after: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {} (id, tenant_id, owner_issuer, owner_subject, storage_key, filename, state, \
         bytes, charge_on_completion, abandon_at) \
         VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8, {NOW} + $9)",
        c.files
    )))
    .bind(file.id.as_str())
    .bind(file.owner.tenant_id())
    .bind(file.owner.issuer())
    .bind(file.owner.subject())
    .bind(&file.storage_key)
    .bind(&file.filename)
    .bind(reserve)
    .bind(matches!(file.charge, FileCharge::OnCompletion))
    .bind(abandon_after)
    .execute(&mut **tx)
    .await
    .map(|_| ())
}

/// One attempt of `complete_upload`.
pub(crate) async fn complete_upload_once(
    c: &PostgresFileCatalog,
    owner: &StateOwner,
    id: &FileId,
    completion: &FileCompletion,
) -> Attempt<FileInfo> {
    let actual = to_i64(completion.bytes, "bytes")?;
    let expires_after = completion.expires_after.map(secs_ceil).transpose()?;
    let mut tx = c.begin().await?;
    let updated = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET state = 'ready', bytes = $3, purpose = $4, \
         expires_at = CASE WHEN $5::bigint IS NULL THEN NULL ELSE created_at + $5::bigint END \
         WHERE tenant_id = $1 AND id = $2 AND state = 'pending' AND (charge_on_completion OR bytes >= $3) \
         RETURNING {RECORD_COLUMNS}",
        c.files
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .bind(actual)
    .bind(completion.purpose.as_str())
    .bind(expires_after)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    if let Some(row) = updated {
        let record = record_from_row(&row)?;
        tx.commit().await.map_err(|e| c.backend_error(&e))?;
        return Ok(Ok(record));
    }
    let existing = sqlx::query(AssertSqlSafe(format!(
        "SELECT {RECORD_COLUMNS}, state FROM {} WHERE tenant_id = $1 AND id = $2",
        c.files
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    let Some(row) = existing else {
        return Ok(Err(Domain::Conflict));
    };
    let state: String = row.try_get("state").map_err(|e| invalid(e.to_string()))?;
    if state != "ready" {
        return Ok(Err(Domain::Conflict));
    }
    let record = record_from_row(&row)?;
    let expected_expiry = expires_after.map(|secs| record.created_at.saturating_add(secs));
    let same = record.bytes == completion.bytes
        && record.purpose == completion.purpose
        && record.expires_at == expected_expiry;
    Ok(if same {
        Ok(record)
    } else {
        Err(Domain::Conflict)
    })
}

/// One attempt of `fail_upload`.
pub(crate) async fn fail_upload_once(
    c: &PostgresFileCatalog,
    owner: &StateOwner,
    id: &FileId,
) -> Attempt<()> {
    let mut tx = c.begin().await?;
    let updated = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET state = 'failed', lease_until = {NOW} \
         WHERE tenant_id = $1 AND id = $2 AND state = 'pending'",
        c.files
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    if updated == 1 {
        tx.commit().await.map_err(|e| c.backend_error(&e))?;
        return Ok(Ok(()));
    }
    let state: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT state FROM {} WHERE tenant_id = $1 AND id = $2",
        c.files
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    Ok(match state.as_deref() {
        None | Some("failed") => Ok(()),
        Some(_) => Err(Domain::Conflict),
    })
}

/// An unexpired ready file of the tenant.
pub(crate) async fn get_ready(
    c: &PostgresFileCatalog,
    owner: &StateOwner,
    id: &FileId,
) -> Result<Option<StoredFile>, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {RECORD_COLUMNS}, storage_key FROM {} WHERE tenant_id = $1 AND id = $2 AND {}",
        c.files,
        visible()
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    row.map(|row| {
        Ok(StoredFile {
            info: record_from_row(&row)?,
            storage_key: row
                .try_get("storage_key")
                .map_err(|e| invalid(e.to_string()))?,
        })
    })
    .transpose()
}

/// Keyset paging over the tenant's visible files.
pub(crate) async fn list_ready(
    c: &PostgresFileCatalog,
    owner: &StateOwner,
    query: &FileListQuery,
) -> Attempt<FilePage> {
    let tenant = owner.tenant_id();
    let mut tx = c.begin().await?;
    let cursor = match &query.after {
        None => None,
        Some(after) => {
            let created_at: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT created_at FROM {} WHERE tenant_id = $1 AND id = $2",
                c.files
            )))
            .bind(tenant)
            .bind(after.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| c.backend_error(&e))?;
            match created_at {
                Some(created_at) => Some((created_at, after.as_str())),
                None => return Ok(Err(Domain::Cursor)),
            }
        }
    };
    let mut statement = sqlx::query(AssertSqlSafe(page_sql(c.files.as_str(), query))).bind(tenant);
    if let Some(purpose) = query.purpose.as_deref() {
        statement = statement.bind(purpose);
    }
    if let Some((created_at, id)) = cursor {
        statement = statement.bind(created_at).bind(id);
    }
    let rows = statement
        .bind(Page::<FileInfo>::fetch_size(query.limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    let records = rows
        .iter()
        .map(record_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Ok(Page::from_overfetched(records, query.limit)))
}

/// The paging statement for `query`. Parameters are numbered in order: `$1`
/// tenant, then purpose if filtered, then cursor `created_at` and `id` if
/// paged, then the row limit. Each predicate is present only when used, so
/// the cursor becomes an index bound.
pub(crate) fn page_sql(files: &str, query: &FileListQuery) -> String {
    let (cmp, dir) = match query.order {
        SortOrder::Asc => (">", "ASC"),
        SortOrder::Desc => ("<", "DESC"),
    };
    let mut n = 1;
    let purpose = if query.purpose.is_some() {
        n += 1;
        format!(" AND purpose = ${n}")
    } else {
        String::new()
    };
    let after = if query.after.is_some() {
        n += 2;
        format!(" AND (created_at, id) {cmp} (${}, ${n})", n - 1)
    } else {
        String::new()
    };
    format!(
        "SELECT {RECORD_COLUMNS} FROM {files} WHERE tenant_id = $1 AND {}{purpose}{after} \
         ORDER BY created_at {dir}, id {dir} LIMIT ${}",
        visible(),
        n + 1
    )
}

/// One attempt of `mark_for_deletion`: `true` only if this call marked the row.
pub(crate) async fn mark_for_deletion_once(
    c: &PostgresFileCatalog,
    owner: &StateOwner,
    id: &FileId,
) -> Result<bool, CatalogBackendError> {
    let mut tx = c.begin().await?;
    let updated = sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET state = 'deletion_pending', lease_until = {NOW} \
         WHERE tenant_id = $1 AND id = $2 AND {}",
        c.files,
        visible()
    )))
    .bind(owner.tenant_id())
    .bind(id.as_str())
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(updated == 1)
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::{files::model::FileListQuery, pagination::SortOrder};

    use crate::files::request::page_sql;

    #[test]
    fn page_sql_numbers_parameters_for_each_filter_combination() {
        let after = Some("file-00000000000000000000000000000001".parse().unwrap());
        let cases = [
            (None, None, SortOrder::Asc, "", "LIMIT $2", "ASC"),
            (
                Some("batch"),
                None,
                SortOrder::Desc,
                " AND purpose = $2",
                "LIMIT $3",
                "DESC",
            ),
            (
                None,
                after.clone(),
                SortOrder::Asc,
                " AND (created_at, id) > ($2, $3)",
                "LIMIT $4",
                "ASC",
            ),
            (
                Some("batch"),
                after,
                SortOrder::Desc,
                " AND purpose = $2 AND (created_at, id) < ($3, $4)",
                "LIMIT $5",
                "DESC",
            ),
        ];
        for (purpose, after, order, predicate, limit, dir) in cases {
            let sql = page_sql(
                "f",
                &FileListQuery {
                    purpose: purpose.map(str::to_owned),
                    limit: 10,
                    order,
                    after,
                },
            );
            assert!(
                sql.contains(&format!(
                    "> extract(epoch FROM now())::bigint){predicate} ORDER"
                )),
                "{sql}"
            );
            assert!(
                sql.ends_with(&format!("ORDER BY created_at {dir}, id {dir} {limit}")),
                "{sql}"
            );
            assert!(sql.starts_with("SELECT id, bytes, created_at, expires_at, filename, purpose FROM f WHERE tenant_id = $1 AND state = 'ready'"), "{sql}");
        }
    }
}
