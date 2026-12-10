//! DDL and initialization of the batch catalog schema. One configured table
//! holds every batch row; the version table and index names derive from it.
//!
//! Worker ownership columns:
//!
//! * `worker_id`: the worker that owns the batch, or null while unowned.
//! * `epoch`: ownership generation, bumped on every ownership change. A
//!   worker's status writes match both the epoch it claimed with and the
//!   status it expects, since API transitions such as cancellation change
//!   the status without touching the epoch. Zero means never claimed.
//! * `lease_expires_at`: Unix seconds after which the ownership lapses and
//!   another worker may claim the batch; null exactly when `worker_id` is.
//! * `takeovers`: claims made after the previous owner's lease lapsed, added
//!   by version 3. A released batch is not counted.
//!
//! Trace context columns, unsealed and kept after the batch ends:
//!
//! * `traceparent`: the W3C `traceparent` of the creating request, or null.
//! * `tracestate`: its `tracestate`, null when absent; never set without
//!   `traceparent`.

use sqlx::PgPool;

use crate::schema::{
    ExpectedTable, SchemaError, TableName, begin_initialization, run_ddl, stamp_schema_version,
    stored_schema_version, validate_tables,
};

/// Default name of the batches table.
pub const DEFAULT_BATCHES_TABLE: &str = "batch_gateway_batches";

/// Current batches schema version. Bump it when the DDL changes.
pub const BATCHES_SCHEMA_VERSION: i64 = 3;

/// The batches schema version before the trace context columns, which
/// initialization upgrades in place.
pub const BATCHES_SCHEMA_VERSION_WITHOUT_TRACE: i64 = 1;

/// The batches schema version before the takeover counter, which
/// initialization upgrades in place.
pub const BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS: i64 = 2;

/// Suffix of the schema version table, the longest derived name.
const VERSION_SUFFIX: &str = "_schema_version";

/// Suffix of the per-tenant listing index.
const LIST_INDEX_SUFFIX: &str = "_list_idx";

/// Suffix of the partial index over non-terminal batches by lease expiry and
/// deadline, behind the worker claim.
const CLAIM_INDEX_SUFFIX: &str = "_claim_idx";

/// Suffix of the batches table primary-key constraint.
const PRIMARY_KEY_SUFFIX: &str = "_pkey";

/// Suffix of the schema version table primary-key constraint.
const VERSION_KEY_SUFFIX: &str = "_ver_pkey";

/// Columns the batches table must contain.
const BATCHES_COLUMNS: &[&str] = &[
    "id",
    "tenant_id",
    "owner_issuer",
    "owner_subject",
    "endpoint",
    "input_file_id",
    "completion_window",
    "metadata",
    "output_expires_after",
    "pass_through_headers",
    "status",
    "output_file_id",
    "error_file_id",
    "errors",
    "total_requests",
    "completed_requests",
    "failed_requests",
    "created_at",
    "expires_at",
    "in_progress_at",
    "finalizing_at",
    "completed_at",
    "failed_at",
    "expired_at",
    "cancelling_at",
    "cancelled_at",
    "worker_id",
    "epoch",
    "lease_expires_at",
];

/// The batches table contract: primary key `id`, no other unique index.
const BATCHES_TABLE: ExpectedTable = ExpectedTable {
    columns: BATCHES_COLUMNS,
    primary_key: &["id"],
    unique_indexes: &[],
};

/// The trace context columns [`BATCHES_SCHEMA_VERSION`] adds to
/// [`BATCHES_TABLE`].
const TRACE_COLUMNS: ExpectedTable = ExpectedTable {
    columns: &["traceparent", "tracestate"],
    primary_key: &["id"],
    unique_indexes: &[],
};

/// Suffix of the constraint tying `tracestate` to `traceparent`.
const TRACE_CHECK_SUFFIX: &str = "_trace_chk";

/// The takeover counter [`BATCHES_SCHEMA_VERSION`] adds to [`BATCHES_TABLE`].
const TAKEOVER_COLUMNS: ExpectedTable = ExpectedTable {
    columns: &["takeovers"],
    primary_key: &["id"],
    unique_indexes: &[],
};

/// SQL list of the non-terminal statuses.
pub(crate) const ACTIVE_STATUSES: &str = "'validating', 'in_progress', 'finalizing', 'cancelling'";

/// SQL list of the terminal statuses.
pub(crate) const TERMINAL_STATUSES: &str = "'completed', 'failed', 'expired', 'cancelled'";

/// SQL for the batch clock in whole Unix seconds, truncated: the start of
/// the current statement. Status transitions never stamp a time earlier than
/// the row's previous stamps; see [`stamp`].
pub(crate) const CLOCK: &str = "floor(extract(epoch FROM statement_timestamp()))::bigint";

/// SQL for a transition timestamp: the batch clock, but never earlier than
/// any lifecycle timestamp the row already has, so concurrent transitions
/// whose statements started in a different order than they took the row
/// lock cannot record an inverted history.
pub(crate) fn stamp() -> String {
    format!("GREATEST({CLOCK}, created_at, in_progress_at, finalizing_at, cancelling_at)")
}

/// SQL predicate of a claimable batch: non-terminal, and unowned or with a
/// lapsed lease. It matches the predicate and leading key of the claim
/// index.
pub(crate) fn claimable_predicate() -> String {
    format!("status IN ({ACTIVE_STATUSES}) AND COALESCE(lease_expires_at, 0) < {CLOCK}")
}

/// The claim statement: lease up to `$3` claimable batches, earliest
/// deadline first, to worker `$1` for `$2` seconds, bumping their epoch,
/// and counting a takeover for each whose previous owner's lease lapsed.
/// Batches locked by another transaction are skipped. Returns
/// [`OWNED_COLUMNS`] of every claimed batch.
#[must_use]
pub fn claim_statement(batches: &TableName) -> String {
    let claimable = claimable_predicate();
    format!(
        "WITH picked AS MATERIALIZED ( \
           SELECT id FROM {batches} WHERE {claimable} \
           ORDER BY expires_at, id LIMIT $3 FOR UPDATE SKIP LOCKED) \
         UPDATE {batches} SET takeovers = takeovers + (worker_id IS NOT NULL)::int, \
           worker_id = $1, epoch = epoch + 1, lease_expires_at = {CLOCK} + $2 \
         WHERE id IN (SELECT id FROM picked) AND {claimable} \
         RETURNING {OWNED_COLUMNS}"
    )
}

/// Columns a worker reads for a batch it owns: the client-visible record,
/// the owner, the pass-through headers, the trace context, the epoch, the
/// takeover count and the clock.
pub(crate) const OWNED_COLUMNS: &str = "id, endpoint, input_file_id, completion_window, metadata, \
     output_expires_after, status, output_file_id, error_file_id, errors, total_requests, \
     completed_requests, failed_requests, created_at, expires_at, in_progress_at, finalizing_at, \
     completed_at, failed_at, expired_at, cancelling_at, cancelled_at, tenant_id, owner_issuer, \
     owner_subject, pass_through_headers, traceparent, tracestate, epoch, takeovers, \
     floor(extract(epoch FROM statement_timestamp()))::bigint AS clock";

/// Validate a batches table name, leaving room for every derived name.
///
/// # Errors
///
/// Returns [`SchemaError::InvalidTableName`] for a name that is not a
/// lowercase identifier of at most 48 bytes.
pub fn batches_table(name: &str) -> Result<TableName, SchemaError> {
    TableName::new(name, VERSION_SUFFIX.len())
}

/// The schema version table of a batches table.
#[must_use]
pub fn version_table(batches: &TableName) -> String {
    batches.derived(VERSION_SUFFIX)
}

/// The idempotent DDL creating the batches table. Its indexes and the
/// version table come from [`dependent_ddl`], run only once the table passes
/// validation.
pub(crate) fn table_ddl(batches: &TableName) -> String {
    let pkey = batches.derived(PRIMARY_KEY_SUFFIX);
    let trace_check = batches.derived(TRACE_CHECK_SUFFIX);
    format!(
        "CREATE TABLE IF NOT EXISTS {batches} (\n\
         \x20 id                   TEXT   CONSTRAINT {pkey} PRIMARY KEY,\n\
         \x20 tenant_id            TEXT   NOT NULL,\n\
         \x20 owner_issuer         TEXT   NOT NULL,\n\
         \x20 owner_subject        TEXT   NOT NULL,\n\
         \x20 endpoint             TEXT   NOT NULL,\n\
         \x20 input_file_id        TEXT   NOT NULL,\n\
         \x20 completion_window    TEXT   NOT NULL,\n\
         \x20 metadata             JSONB,\n\
         \x20 output_expires_after BIGINT,\n\
         \x20 pass_through_headers BYTEA,\n\
         \x20 status               TEXT   NOT NULL\n\
         \x20                      CHECK (status IN ('validating','failed','in_progress','finalizing',\n\
         \x20                                        'completed','expired','cancelling','cancelled')),\n\
         \x20 output_file_id       TEXT,\n\
         \x20 error_file_id        TEXT,\n\
         \x20 errors               JSONB  NOT NULL DEFAULT '[]',\n\
         \x20 total_requests       BIGINT NOT NULL DEFAULT 0 CHECK (total_requests >= 0),\n\
         \x20 completed_requests   BIGINT NOT NULL DEFAULT 0 CHECK (completed_requests >= 0),\n\
         \x20 failed_requests      BIGINT NOT NULL DEFAULT 0 CHECK (failed_requests >= 0),\n\
         \x20 created_at           BIGINT NOT NULL,\n\
         \x20 expires_at           BIGINT NOT NULL,\n\
         \x20 in_progress_at       BIGINT,\n\
         \x20 finalizing_at        BIGINT,\n\
         \x20 completed_at         BIGINT,\n\
         \x20 failed_at            BIGINT,\n\
         \x20 expired_at           BIGINT,\n\
         \x20 cancelling_at        BIGINT,\n\
         \x20 cancelled_at         BIGINT,\n\
         \x20 worker_id            TEXT,\n\
         \x20 epoch                BIGINT NOT NULL DEFAULT 0 CHECK (epoch >= 0),\n\
         \x20 lease_expires_at     BIGINT,\n\
         \x20 traceparent          TEXT,\n\
         \x20 tracestate           TEXT,\n\
         \x20 takeovers            BIGINT NOT NULL DEFAULT 0 CHECK (takeovers >= 0),\n\
         \x20 CONSTRAINT {trace_check} CHECK (tracestate IS NULL OR traceparent IS NOT NULL),\n\
         \x20 CHECK ((worker_id IS NULL) = (lease_expires_at IS NULL)),\n\
         \x20 CHECK (expires_at >= created_at),\n\
         \x20 CHECK (completed_requests + failed_requests <= total_requests),\n\
         \x20 CHECK (status <> 'in_progress' OR in_progress_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'finalizing' OR finalizing_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'cancelling' OR cancelling_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'cancelled' OR (cancelling_at IS NOT NULL AND cancelled_at IS NOT NULL)),\n\
         \x20 CHECK (status <> 'completed' OR completed_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'failed' OR failed_at IS NOT NULL),\n\
         \x20 CHECK (status <> 'expired' OR expired_at IS NOT NULL)\n\
         )"
    )
}

/// The idempotent DDL for the indexes of a validated batches table and its
/// version table.
pub(crate) fn dependent_ddl(batches: &TableName) -> Vec<String> {
    let list = batches.derived(LIST_INDEX_SUFFIX);
    let claim = batches.derived(CLAIM_INDEX_SUFFIX);
    let versions = version_table(batches);
    let version_key = batches.derived(VERSION_KEY_SUFFIX);
    vec![
        format!("CREATE INDEX IF NOT EXISTS {list} ON {batches} (tenant_id, created_at, id)"),
        format!(
            "CREATE INDEX IF NOT EXISTS {claim} ON {batches} \
             ((COALESCE(lease_expires_at, 0)), expires_at) WHERE status IN ({ACTIVE_STATUSES})"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {versions} (version BIGINT CONSTRAINT {version_key} PRIMARY KEY)"
        ),
    ]
}

/// The statements that bring a validated table at
/// [`BATCHES_SCHEMA_VERSION_WITHOUT_TRACE`] to
/// [`BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS`]: add the trace context
/// columns and their constraint. Existing rows have no trace context.
pub(crate) fn trace_upgrade(batches: &TableName) -> Vec<String> {
    let trace_check = batches.derived(TRACE_CHECK_SUFFIX);
    vec![
        format!(
            "ALTER TABLE {batches} ADD COLUMN IF NOT EXISTS traceparent TEXT, \
             ADD COLUMN IF NOT EXISTS tracestate TEXT"
        ),
        format!(
            "ALTER TABLE {batches} ADD CONSTRAINT {trace_check} \
             CHECK (tracestate IS NULL OR traceparent IS NOT NULL)"
        ),
    ]
}

/// The statements that bring a validated table at
/// [`BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS`] to
/// [`BATCHES_SCHEMA_VERSION`]: add the takeover counter, zero for existing
/// rows.
pub(crate) fn takeover_upgrade(batches: &TableName) -> Vec<String> {
    vec![format!(
        "ALTER TABLE {batches} ADD COLUMN IF NOT EXISTS takeovers BIGINT NOT NULL DEFAULT 0 \
         CHECK (takeovers >= 0)"
    )]
}

/// The statement that records [`BATCHES_SCHEMA_VERSION`] after an upgrade.
fn set_current_version(batches: &TableName) -> String {
    format!(
        "UPDATE {} SET version = {BATCHES_SCHEMA_VERSION}",
        version_table(batches)
    )
}

/// Create the batches table if needed and check it against its contract,
/// create its indexes, stamp, upgrade or check the schema version, then
/// check the columns the upgrades add, in one transaction under the schema
/// lock.
///
/// A table at [`BATCHES_SCHEMA_VERSION_WITHOUT_TRACE`] gets the trace
/// context columns, empty for existing batches; a table at it or at
/// [`BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS`] gets the takeover counter,
/// zero for existing batches; then the version is set to
/// [`BATCHES_SCHEMA_VERSION`].
///
/// # Errors
///
/// Returns [`SchemaError`] for a failed statement, an incompatible existing
/// table, or a stored version other than these three.
pub async fn initialize_batches_schema(
    pool: &PgPool,
    batches: &TableName,
) -> Result<(), SchemaError> {
    let mut tx = begin_initialization(pool).await?;
    run_ddl(&mut tx, &[table_ddl(batches)]).await?;
    validate_tables(&mut tx, &[(batches.as_str(), BATCHES_TABLE)]).await?;
    run_ddl(&mut tx, &dependent_ddl(batches)).await?;
    let versions = version_table(batches);
    match stored_schema_version(&mut tx, &versions).await? {
        None => stamp_schema_version(&mut tx, &versions, BATCHES_SCHEMA_VERSION).await?,
        Some(BATCHES_SCHEMA_VERSION) => {}
        Some(BATCHES_SCHEMA_VERSION_WITHOUT_TRACE) => {
            run_ddl(&mut tx, &trace_upgrade(batches)).await?;
            run_ddl(&mut tx, &takeover_upgrade(batches)).await?;
            run_ddl(&mut tx, &[set_current_version(batches)]).await?;
        }
        Some(BATCHES_SCHEMA_VERSION_WITHOUT_TAKEOVERS) => {
            run_ddl(&mut tx, &takeover_upgrade(batches)).await?;
            run_ddl(&mut tx, &[set_current_version(batches)]).await?;
        }
        Some(stored) => {
            return Err(SchemaError::VersionMismatch {
                table: versions,
                stored,
                expected: BATCHES_SCHEMA_VERSION,
            });
        }
    }
    validate_tables(
        &mut tx,
        &[
            (batches.as_str(), TRACE_COLUMNS),
            (batches.as_str(), TAKEOVER_COLUMNS),
        ],
    )
    .await?;
    tx.commit().await.map_err(SchemaError::Database)
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::batches::model::BatchStatus;

    use crate::{
        batches::schema::{
            ACTIVE_STATUSES, DEFAULT_BATCHES_TABLE, TERMINAL_STATUSES, TRACE_CHECK_SUFFIX,
            VERSION_SUFFIX, batches_table, dependent_ddl, set_current_version, table_ddl,
            takeover_upgrade, trace_upgrade, version_table,
        },
        schema::POSTGRES_MAX_IDENTIFIER_LEN,
    };

    #[test]
    fn table_name_leaves_room_for_derived_names() {
        batches_table(DEFAULT_BATCHES_TABLE).unwrap();
        let longest = batches_table(&"a".repeat(48)).unwrap();
        assert!(version_table(&longest).len() <= POSTGRES_MAX_IDENTIFIER_LEN);
        assert!(TRACE_CHECK_SUFFIX.len() <= VERSION_SUFFIX.len());
        assert!(longest.derived(TRACE_CHECK_SUFFIX).len() <= POSTGRES_MAX_IDENTIFIER_LEN);
        assert!(batches_table(&"a".repeat(49)).is_err());
        for bad in ["Batches", "bad-name", "", "1batches"] {
            assert!(batches_table(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn ddl_names_every_object_after_the_table() {
        let batches = batches_table("b1").unwrap();
        let table = table_ddl(&batches);
        let ddl = dependent_ddl(&batches);
        let [list, claim, versions] = ddl.as_slice() else {
            panic!("unexpected statement count {}", ddl.len());
        };
        assert!(table.starts_with("CREATE TABLE IF NOT EXISTS b1 ("));
        assert!(table.contains("CONSTRAINT b1_pkey PRIMARY KEY"));
        assert!(table.contains("pass_through_headers BYTEA,"));
        assert!(table.contains("traceparent          TEXT,"));
        assert!(table.contains(
            "CONSTRAINT b1_trace_chk CHECK (tracestate IS NULL OR traceparent IS NOT NULL)"
        ));
        let upgrade = trace_upgrade(&batches);
        assert_eq!(
            upgrade,
            [
                "ALTER TABLE b1 ADD COLUMN IF NOT EXISTS traceparent TEXT, \
                 ADD COLUMN IF NOT EXISTS tracestate TEXT",
                "ALTER TABLE b1 ADD CONSTRAINT b1_trace_chk \
                 CHECK (tracestate IS NULL OR traceparent IS NOT NULL)",
            ]
        );
        assert!(
            table
                .contains("takeovers            BIGINT NOT NULL DEFAULT 0 CHECK (takeovers >= 0),")
        );
        assert_eq!(
            takeover_upgrade(&batches),
            [
                "ALTER TABLE b1 ADD COLUMN IF NOT EXISTS takeovers BIGINT NOT NULL DEFAULT 0 \
              CHECK (takeovers >= 0)"
            ]
        );
        assert_eq!(
            set_current_version(&batches),
            "UPDATE b1_schema_version SET version = 3"
        );
        assert_eq!(
            list,
            "CREATE INDEX IF NOT EXISTS b1_list_idx ON b1 (tenant_id, created_at, id)"
        );
        assert_eq!(
            claim,
            "CREATE INDEX IF NOT EXISTS b1_claim_idx ON b1 \
             ((COALESCE(lease_expires_at, 0)), expires_at) \
             WHERE status IN ('validating', 'in_progress', 'finalizing', 'cancelling')"
        );
        assert_eq!(
            versions,
            "CREATE TABLE IF NOT EXISTS b1_schema_version (version BIGINT CONSTRAINT b1_ver_pkey PRIMARY KEY)"
        );
    }

    #[test]
    fn the_status_check_and_active_set_match_the_domain() {
        let table = table_ddl(&batches_table("b").unwrap());
        for status in BatchStatus::ALL {
            assert!(
                table.contains(&format!("'{}'", status.as_str())),
                "{status} is allowed by the CHECK"
            );
            assert_eq!(
                ACTIVE_STATUSES.contains(&format!("'{}'", status.as_str())),
                !status.is_terminal(),
                "{status}"
            );
            assert_eq!(
                TERMINAL_STATUSES.contains(&format!("'{}'", status.as_str())),
                status.is_terminal(),
                "{status}"
            );
        }
    }
}
