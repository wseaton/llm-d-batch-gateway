//! DDL and initialization of the worker tables of a batches table: the
//! request ledger (one row per input line) and the finalization attempts.
//! Every name derives from the batches table.
//!
//! Dispatch columns of the ledger, added by version 2:
//!
//! * `prefix_hash`: FNV-32a hash of the line's system prompt, `4294967295`
//!   for a line without one; lines are dispatched by model, then this hash,
//!   then ordinal.
//! * `line_offset`, `line_length`: where the line sits in the batch's input
//!   copy; null for lines recorded before version 2.

use sqlx::PgPool;

use crate::schema::{
    ExpectedTable, SchemaError, TableName, begin_initialization, run_ddl, stamp_schema_version,
    stored_schema_version, validate_tables,
};

/// Current worker schema version. Bump it when the DDL changes.
pub const WORKER_SCHEMA_VERSION: i64 = 2;

/// The worker schema version before the dispatch columns, which
/// initialization upgrades in place.
pub const WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER: i64 = 1;

/// The prefix hash of a line without a system prompt.
const NO_PREFIX_HASH: i64 = 4_294_967_295;

/// Suffix of the request ledger table.
const LEDGER_SUFFIX: &str = "_req";

/// Suffix of the ledger primary-key constraint.
const LEDGER_KEY_SUFFIX: &str = "_req_pkey";

/// Suffix of the ledger foreign key to the batches table.
const LEDGER_FOREIGN_KEY_SUFFIX: &str = "_req_fkey";

/// Suffix of the partial index behind the dispatch scan and the
/// unfinished-line statements.
const DISPATCH_INDEX_SUFFIX: &str = "_req_disp_idx";

/// Suffix of the index behind result checkpoints.
const TOKEN_INDEX_SUFFIX: &str = "_req_tok_idx";

/// Suffix of the partial index behind the dispatch order.
const ORDER_INDEX_SUFFIX: &str = "_req_ord_idx";

/// Suffix of the constraint pairing `line_offset` and `line_length`.
const SPAN_CHECK_SUFFIX: &str = "_req_span_chk";

/// Suffix of the finalization attempts table.
const ATTEMPTS_SUFFIX: &str = "_fin";

/// Suffix of the attempts primary-key constraint.
const ATTEMPTS_KEY_SUFFIX: &str = "_fin_pkey";

/// Suffix of the attempts foreign key to the batches table.
const ATTEMPTS_FOREIGN_KEY_SUFFIX: &str = "_fin_fkey";

/// Suffix of the worker schema version table.
const VERSION_SUFFIX: &str = "_wrk_version";

/// Suffix of the worker schema version primary-key constraint.
const VERSION_KEY_SUFFIX: &str = "_wrk_ver_pkey";

/// The ledger table contract: primary key `(batch_id, ordinal)`, no other
/// unique index.
const LEDGER_TABLE: ExpectedTable = ExpectedTable {
    columns: &[
        "batch_id",
        "ordinal",
        "custom_id",
        "request_id",
        "model",
        "state",
        "token",
        "attempts",
        "status_code",
        "response_request_id",
        "body",
        "body_key",
        "error_code",
        "error_message",
    ],
    primary_key: &["batch_id", "ordinal"],
    unique_indexes: &[],
};

/// The dispatch columns [`WORKER_SCHEMA_VERSION`] adds to [`LEDGER_TABLE`].
const DISPATCH_COLUMNS: ExpectedTable = ExpectedTable {
    columns: &["prefix_hash", "line_offset", "line_length"],
    primary_key: &["batch_id", "ordinal"],
    unique_indexes: &[],
};

/// The attempts table contract: primary key `(batch_id, epoch)`.
const ATTEMPTS_TABLE: ExpectedTable = ExpectedTable {
    columns: &["batch_id", "epoch", "started_at"],
    primary_key: &["batch_id", "epoch"],
    unique_indexes: &[],
};

/// The request ledger table of `batches`.
#[must_use]
pub fn ledger_table(batches: &TableName) -> String {
    batches.derived(LEDGER_SUFFIX)
}

/// The finalization attempts table of `batches`.
#[must_use]
pub fn attempts_table(batches: &TableName) -> String {
    batches.derived(ATTEMPTS_SUFFIX)
}

/// The worker schema version table of `batches`.
#[must_use]
pub fn worker_version_table(batches: &TableName) -> String {
    batches.derived(VERSION_SUFFIX)
}

/// The idempotent DDL creating the worker tables.
pub(crate) fn table_ddl(batches: &TableName) -> Vec<String> {
    let ledger = ledger_table(batches);
    let ledger_key = batches.derived(LEDGER_KEY_SUFFIX);
    let ledger_fkey = batches.derived(LEDGER_FOREIGN_KEY_SUFFIX);
    let attempts = attempts_table(batches);
    let attempts_key = batches.derived(ATTEMPTS_KEY_SUFFIX);
    let attempts_fkey = batches.derived(ATTEMPTS_FOREIGN_KEY_SUFFIX);
    let span_check = batches.derived(SPAN_CHECK_SUFFIX);
    vec![
        format!(
            "CREATE TABLE IF NOT EXISTS {ledger} (\n\
             \x20 batch_id            TEXT    NOT NULL\n\
             \x20                     CONSTRAINT {ledger_fkey} REFERENCES {batches} (id) ON DELETE CASCADE,\n\
             \x20 ordinal             BIGINT  NOT NULL CHECK (ordinal >= 0),\n\
             \x20 custom_id           TEXT    NOT NULL,\n\
             \x20 request_id          TEXT    NOT NULL,\n\
             \x20 model               TEXT,\n\
             \x20 state               TEXT    NOT NULL\n\
             \x20                     CHECK (state IN ('pending','assigned','enqueued','done')),\n\
             \x20 token               TEXT,\n\
             \x20 attempts            INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),\n\
             \x20 status_code         INTEGER CHECK (status_code BETWEEN 100 AND 599),\n\
             \x20 response_request_id TEXT,\n\
             \x20 body                BYTEA,\n\
             \x20 body_key            TEXT,\n\
             \x20 error_code          TEXT,\n\
             \x20 error_message       TEXT,\n\
             \x20 prefix_hash         BIGINT  NOT NULL DEFAULT {NO_PREFIX_HASH}\n\
             \x20                     CHECK (prefix_hash BETWEEN 0 AND {NO_PREFIX_HASH}),\n\
             \x20 line_offset         BIGINT  CHECK (line_offset >= 0),\n\
             \x20 line_length         BIGINT  CHECK (line_length >= 0),\n\
             \x20 CONSTRAINT {span_check} CHECK ((line_offset IS NULL) = (line_length IS NULL)),\n\
             \x20 CONSTRAINT {ledger_key} PRIMARY KEY (batch_id, ordinal),\n\
             \x20 CHECK (state <> 'pending' OR token IS NULL),\n\
             \x20 CHECK (state NOT IN ('assigned','enqueued') OR token IS NOT NULL),\n\
             \x20 CHECK ((state = 'done') = (status_code IS NOT NULL OR error_code IS NOT NULL)),\n\
             \x20 CHECK (status_code IS NULL OR error_code IS NULL),\n\
             \x20 CHECK ((status_code IS NULL) = (response_request_id IS NULL)),\n\
             \x20 CHECK (status_code IS NULL OR ((body IS NULL) <> (body_key IS NULL))),\n\
             \x20 CHECK (status_code IS NOT NULL OR (body IS NULL AND body_key IS NULL)),\n\
             \x20 CHECK ((error_code IS NULL) = (error_message IS NULL))\n\
             )"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS {attempts} (\n\
             \x20 batch_id   TEXT   NOT NULL\n\
             \x20            CONSTRAINT {attempts_fkey} REFERENCES {batches} (id) ON DELETE CASCADE,\n\
             \x20 epoch      BIGINT NOT NULL CHECK (epoch > 0),\n\
             \x20 started_at BIGINT NOT NULL,\n\
             \x20 CONSTRAINT {attempts_key} PRIMARY KEY (batch_id, epoch)\n\
             )"
        ),
    ]
}

/// The idempotent DDL for the ledger indexes and the version table.
pub(crate) fn dependent_ddl(batches: &TableName) -> Vec<String> {
    let ledger = ledger_table(batches);
    let dispatch = batches.derived(DISPATCH_INDEX_SUFFIX);
    let token = batches.derived(TOKEN_INDEX_SUFFIX);
    let versions = worker_version_table(batches);
    let version_key = batches.derived(VERSION_KEY_SUFFIX);
    vec![
        format!(
            "CREATE INDEX IF NOT EXISTS {dispatch} ON {ledger} (batch_id, state, ordinal) \
             WHERE state <> 'done'"
        ),
        format!("CREATE INDEX IF NOT EXISTS {token} ON {ledger} (request_id, token)"),
        format!(
            "CREATE TABLE IF NOT EXISTS {versions} (version BIGINT CONSTRAINT {version_key} PRIMARY KEY)"
        ),
    ]
}

/// The statements that bring a validated ledger at
/// [`WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER`] to
/// [`WORKER_SCHEMA_VERSION`]: add the dispatch columns and their
/// constraint, then set the version. Existing lines have no system prompt
/// hash and no span.
pub(crate) fn dispatch_order_upgrade(batches: &TableName) -> Vec<String> {
    let ledger = ledger_table(batches);
    let versions = worker_version_table(batches);
    let span_check = batches.derived(SPAN_CHECK_SUFFIX);
    vec![
        format!(
            "ALTER TABLE {ledger} \
             ADD COLUMN IF NOT EXISTS prefix_hash BIGINT NOT NULL DEFAULT {NO_PREFIX_HASH} \
             CHECK (prefix_hash BETWEEN 0 AND {NO_PREFIX_HASH}), \
             ADD COLUMN IF NOT EXISTS line_offset BIGINT CHECK (line_offset >= 0), \
             ADD COLUMN IF NOT EXISTS line_length BIGINT CHECK (line_length >= 0)"
        ),
        format!(
            "ALTER TABLE {ledger} ADD CONSTRAINT {span_check} \
             CHECK ((line_offset IS NULL) = (line_length IS NULL))"
        ),
        format!("UPDATE {versions} SET version = {WORKER_SCHEMA_VERSION}"),
    ]
}

/// The idempotent DDL of the index behind the dispatch order, run once the
/// dispatch columns exist.
pub(crate) fn order_index_ddl(batches: &TableName) -> String {
    let ledger = ledger_table(batches);
    let order = batches.derived(ORDER_INDEX_SUFFIX);
    format!(
        "CREATE INDEX IF NOT EXISTS {order} ON {ledger} \
         (batch_id, state, (COALESCE(model, '') COLLATE \"C\"), prefix_hash, ordinal) \
         WHERE state IN ('pending', 'assigned')"
    )
}

/// Create the worker tables of an initialized batches table if needed,
/// check them against their contracts, create their indexes, stamp,
/// upgrade or check the worker schema version, then check the dispatch
/// columns and create their index, in one transaction under the schema
/// lock.
///
/// A ledger at [`WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER`] is
/// upgraded: the dispatch columns are added, with no prompt hash and no
/// span for existing lines, then the version is set to
/// [`WORKER_SCHEMA_VERSION`].
///
/// # Errors
///
/// Returns [`SchemaError`] for a failed statement, an incompatible existing
/// table, or a stored version other than these two.
pub async fn initialize_worker_schema(
    pool: &PgPool,
    batches: &TableName,
) -> Result<(), SchemaError> {
    let mut tx = begin_initialization(pool).await?;
    run_ddl(&mut tx, &table_ddl(batches)).await?;
    let ledger = ledger_table(batches);
    validate_tables(
        &mut tx,
        &[
            (&ledger, LEDGER_TABLE),
            (&attempts_table(batches), ATTEMPTS_TABLE),
        ],
    )
    .await?;
    run_ddl(&mut tx, &dependent_ddl(batches)).await?;
    let versions = worker_version_table(batches);
    match stored_schema_version(&mut tx, &versions).await? {
        None => stamp_schema_version(&mut tx, &versions, WORKER_SCHEMA_VERSION).await?,
        Some(WORKER_SCHEMA_VERSION) => {}
        Some(WORKER_SCHEMA_VERSION_WITHOUT_DISPATCH_ORDER) => {
            run_ddl(&mut tx, &dispatch_order_upgrade(batches)).await?;
        }
        Some(stored) => {
            return Err(SchemaError::VersionMismatch {
                table: versions,
                stored,
                expected: WORKER_SCHEMA_VERSION,
            });
        }
    }
    validate_tables(&mut tx, &[(&ledger, DISPATCH_COLUMNS)]).await?;
    run_ddl(&mut tx, &[order_index_ddl(batches)]).await?;
    tx.commit().await.map_err(SchemaError::Database)
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::{
            schema::batches_table,
            worker::schema::{
                attempts_table, dependent_ddl, dispatch_order_upgrade, ledger_table,
                order_index_ddl, table_ddl,
            },
        },
        schema::POSTGRES_MAX_IDENTIFIER_LEN,
    };

    #[test]
    fn every_derived_name_fits_the_identifier_limit() {
        let longest = batches_table(&"b".repeat(48)).unwrap();
        let ddl = [
            table_ddl(&longest),
            dependent_ddl(&longest),
            dispatch_order_upgrade(&longest),
            vec![order_index_ddl(&longest)],
        ]
        .concat();
        let names: Vec<&str> = ddl
            .iter()
            .flat_map(|statement| {
                statement.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            })
            .filter(|word| word.starts_with(longest.as_str()))
            .collect();
        assert!(names.len() >= 10, "{names:?}");
        for name in names {
            assert!(name.len() <= POSTGRES_MAX_IDENTIFIER_LEN, "{name}");
        }
    }

    #[test]
    fn ddl_names_every_object_after_the_batches_table() {
        let batches = batches_table("b1").unwrap();
        let tables = table_ddl(&batches);
        let [ledger, attempts] = tables.as_slice() else {
            panic!("unexpected statement count {}", tables.len());
        };
        assert!(ledger.starts_with("CREATE TABLE IF NOT EXISTS b1_req ("));
        assert!(ledger.contains("CONSTRAINT b1_req_fkey REFERENCES b1 (id) ON DELETE CASCADE"));
        assert!(ledger.contains("CONSTRAINT b1_req_pkey PRIMARY KEY (batch_id, ordinal)"));
        assert!(ledger.contains(
            "CONSTRAINT b1_req_span_chk CHECK ((line_offset IS NULL) = (line_length IS NULL))"
        ));
        assert!(ledger.contains("prefix_hash         BIGINT  NOT NULL DEFAULT 4294967295"));
        assert_eq!(
            dispatch_order_upgrade(&batches),
            [
                "ALTER TABLE b1_req \
                 ADD COLUMN IF NOT EXISTS prefix_hash BIGINT NOT NULL DEFAULT 4294967295 \
                 CHECK (prefix_hash BETWEEN 0 AND 4294967295), \
                 ADD COLUMN IF NOT EXISTS line_offset BIGINT CHECK (line_offset >= 0), \
                 ADD COLUMN IF NOT EXISTS line_length BIGINT CHECK (line_length >= 0)",
                "ALTER TABLE b1_req ADD CONSTRAINT b1_req_span_chk \
                 CHECK ((line_offset IS NULL) = (line_length IS NULL))",
                "UPDATE b1_wrk_version SET version = 2",
            ]
        );
        assert_eq!(
            order_index_ddl(&batches),
            "CREATE INDEX IF NOT EXISTS b1_req_ord_idx ON b1_req \
             (batch_id, state, (COALESCE(model, '') COLLATE \"C\"), prefix_hash, ordinal) \
             WHERE state IN ('pending', 'assigned')"
        );
        assert!(attempts.starts_with("CREATE TABLE IF NOT EXISTS b1_fin ("));
        assert!(attempts.contains("CONSTRAINT b1_fin_pkey PRIMARY KEY (batch_id, epoch)"));
        assert_eq!(ledger_table(&batches), "b1_req");
        assert_eq!(attempts_table(&batches), "b1_fin");
        assert_eq!(
            dependent_ddl(&batches),
            [
                "CREATE INDEX IF NOT EXISTS b1_req_disp_idx ON b1_req (batch_id, state, ordinal) \
                 WHERE state <> 'done'",
                "CREATE INDEX IF NOT EXISTS b1_req_tok_idx ON b1_req (request_id, token)",
                "CREATE TABLE IF NOT EXISTS b1_wrk_version (version BIGINT CONSTRAINT b1_wrk_ver_pkey PRIMARY KEY)",
            ]
        );
    }
}
