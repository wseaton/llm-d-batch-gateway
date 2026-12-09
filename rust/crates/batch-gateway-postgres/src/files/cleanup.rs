// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Cross-tenant lifecycle and cleanup operations of the file catalog.
//!
//! Each batch is its own transaction. Claims are leases (`lease_until`) that
//! reduce, but do not eliminate, duplicate byte-store deletes, so byte-store
//! deletion must be idempotent. Each claim gets a fresh token and the purge
//! must match it, so only the latest claim can purge and a row's charge is
//! released exactly once.

use std::time::Duration;

use batch_gateway_core::{
    files::catalog::{CatalogBackendError, CleanupClaim, CleanupState},
    owner::StateOwner,
};
use sqlx::{AssertSqlSafe, Row as _, postgres::PgRow};

use crate::{
    files::{NOW, PostgresFileCatalog, secs_ceil, to_u32},
    retry::invalid,
};

/// Stored value of a cleanup state.
const fn state_name(state: CleanupState) -> &'static str {
    match state {
        CleanupState::Failed => "failed",
        CleanupState::DeletionPending => "deletion_pending",
    }
}

/// Parse a stored cleanup state; anything else is corrupt.
fn parse_state(state: &str) -> Result<CleanupState, CatalogBackendError> {
    match state {
        "failed" => Ok(CleanupState::Failed),
        "deletion_pending" => Ok(CleanupState::DeletionPending),
        other => Err(invalid(format!("unexpected cleanup state `{other}`"))),
    }
}

/// Decode a claimed row.
fn claim_from_row(row: &PgRow) -> Result<CleanupClaim, CatalogBackendError> {
    let decode = |e: sqlx::Error| invalid(e.to_string());
    let owner = StateOwner::from_trusted_parts(
        row.try_get::<String, _>("tenant_id").map_err(decode)?,
        row.try_get::<String, _>("owner_issuer").map_err(decode)?,
        row.try_get::<String, _>("owner_subject").map_err(decode)?,
    )
    .map_err(|e| invalid(format!("stored owner is invalid: {e}")))?;
    let id: String = row.try_get("id").map_err(decode)?;
    Ok(CleanupClaim {
        id: id
            .parse()
            .map_err(|_malformed| invalid("stored file id is malformed"))?,
        owner,
        storage_key: row.try_get("storage_key").map_err(decode)?,
        state: parse_state(&row.try_get::<String, _>("state").map_err(decode)?)?,
        claim_token: row.try_get("claim_token").map_err(decode)?,
    })
}

/// Mark up to `limit` expired ready files as deletion-pending.
pub(crate) async fn mark_expired(
    c: &PostgresFileCatalog,
    limit: u32,
) -> Result<u32, CatalogBackendError> {
    let files = &c.files;
    let mut tx = c.begin().await?;
    let affected = sqlx::query(AssertSqlSafe(format!(
        "WITH batch AS ( \
           SELECT id FROM {files} WHERE state = 'ready' AND expires_at <= {NOW} \
           LIMIT $1 FOR UPDATE SKIP LOCKED) \
         UPDATE {files} f SET state = 'deletion_pending', lease_until = {NOW} \
         FROM batch WHERE f.id = batch.id AND f.state = 'ready'"
    )))
    .bind(i64::from(limit))
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    to_u32(affected)
}

/// Mark up to `limit` pending uploads past their own `abandon_at` as failed.
pub(crate) async fn fail_abandoned(
    c: &PostgresFileCatalog,
    limit: u32,
) -> Result<u32, CatalogBackendError> {
    let files = &c.files;
    let mut tx = c.begin().await?;
    let affected = sqlx::query(AssertSqlSafe(format!(
        "WITH batch AS ( \
           SELECT id FROM {files} WHERE state = 'pending' AND abandon_at <= {NOW} \
           LIMIT $1 FOR UPDATE SKIP LOCKED) \
         UPDATE {files} f SET state = 'failed', lease_until = {NOW} \
         FROM batch WHERE f.id = batch.id AND f.state = 'pending'"
    )))
    .bind(i64::from(limit))
    .execute(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?
    .rows_affected();
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    to_u32(affected)
}

/// Lease up to `limit` due cleanup rows, oldest `lease_until` first, each
/// with a fresh random token. A row that does not decode stays leased, is
/// logged at error level with its ID, and is left out, so one corrupt row
/// does not block cleanup of the rest.
pub(crate) async fn claim(
    c: &PostgresFileCatalog,
    lease: Duration,
    limit: u32,
) -> Result<Vec<CleanupClaim>, CatalogBackendError> {
    let files = &c.files;
    let lease_secs = secs_ceil(lease)?;
    let mut tx = c.begin().await?;
    let rows = sqlx::query(AssertSqlSafe(format!(
        "WITH batch AS ( \
           SELECT id FROM {files} \
           WHERE state IN ('failed', 'deletion_pending') AND lease_until <= {NOW} \
           ORDER BY lease_until LIMIT $2 FOR UPDATE SKIP LOCKED) \
         UPDATE {files} f SET lease_until = {NOW} + $1, claim_token = gen_random_uuid()::text \
         FROM batch WHERE f.id = batch.id AND f.state IN ('failed', 'deletion_pending') \
         RETURNING f.id, f.tenant_id, f.owner_issuer, f.owner_subject, f.storage_key, f.state, f.claim_token"
    )))
    .bind(lease_secs)
    .bind(i64::from(limit))
    .fetch_all(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(rows
        .iter()
        .filter_map(|row| match claim_from_row(row) {
            Ok(claim) => Some(claim),
            Err(error) => {
                let id = row.try_get::<String, _>("id").unwrap_or_default();
                tracing::error!(file_id = %id, %error, "skipping undecodable cleanup row");
                None
            }
        })
        .collect())
}

/// Purge the claimed row, releasing its charged bytes. `false` means the row
/// was already purged or the claim was superseded.
pub(crate) async fn complete_once(
    c: &PostgresFileCatalog,
    claim: &CleanupClaim,
) -> Result<bool, CatalogBackendError> {
    let (files, usage) = (&c.files, &c.usage);
    let mut tx = c.begin().await?;
    let deleted: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH purged AS ( \
           DELETE FROM {files} \
           WHERE id = $1 AND state = $2 AND storage_key = $3 AND claim_token = $4 \
           RETURNING tenant_id, bytes), \
         released AS (INSERT INTO {usage} (tenant_id, bytes) \
                      SELECT tenant_id, -bytes FROM purged WHERE bytes <> 0) \
         SELECT count(*) FROM purged"
    )))
    .bind(claim.id.as_str())
    .bind(state_name(claim.state))
    .bind(&claim.storage_key)
    .bind(&claim.claim_token)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| c.backend_error(&e))?;
    tx.commit().await.map_err(|e| c.backend_error(&e))?;
    Ok(deleted == 1)
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::files::catalog::CleanupState;

    use crate::files::cleanup::{parse_state, state_name};

    #[test]
    fn cleanup_states_round_trip() {
        for state in [CleanupState::Failed, CleanupState::DeletionPending] {
            assert_eq!(parse_state(state_name(state)).unwrap(), state);
        }
        assert!(parse_state("ready").is_err());
    }
}
