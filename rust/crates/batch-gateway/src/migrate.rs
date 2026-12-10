//! `batch-gateway migrate`: apply, list, verify or report the schema
//! migrations of the configured tables. Reads only the `postgres`,
//! `files.table` and `batches.table` settings; reports go to `out`, logs to
//! the log output.

use std::io::Write;

use batch_gateway_config::sections::SharedConfigError;
use batch_gateway_postgres::{
    migrations::{
        self, AppliedMigration, Compatibility, Execution, LATEST_MIGRATION, Migration,
        MigrationError, SchemaStatus,
    },
    pool::PoolError,
};

use crate::config::Config;

/// What `batch-gateway migrate` does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    /// Adopt tables of builds before migrations, apply every pending
    /// migration and check every table against its contract.
    Apply,
    /// Print what [`Mode::Apply`] would do, changing nothing.
    DryRun,
    /// Check the history and, when nothing is pending, every table against
    /// its contract, changing nothing.
    Verify,
    /// Print the applied and pending migrations, changing nothing.
    Status,
}

/// How a migrate run ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// Nothing is left to apply.
    Current,
    /// Migrations or an adoption are pending; only modes that change
    /// nothing end this way.
    Pending,
}

/// A migrate run failed.
#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    /// A table name is invalid.
    #[error(transparent)]
    Tables(SharedConfigError),
    /// Postgres could not be reached.
    #[error("connect to postgres")]
    Postgres(#[source] PoolError),
    /// The migrations could not be read, applied or verified.
    #[error(transparent)]
    Migration(MigrationError),
    /// The report could not be written.
    #[error("write the report")]
    Output(#[source] std::io::Error),
}

/// Run `mode` against the tables `config` names, writing a report to `out`.
///
/// # Errors
///
/// Returns [`MigrateError`] when a table name is invalid, Postgres cannot
/// be reached, the migrations cannot be read, applied or verified, or the
/// report cannot be written.
pub async fn run(
    config: &Config,
    mode: Mode,
    out: &mut impl Write,
) -> Result<Outcome, MigrateError> {
    let tables = config.shared.tables().map_err(MigrateError::Tables)?;
    let db = config
        .shared
        .postgres
        .connect()
        .await
        .map_err(MigrateError::Postgres)?;
    let result = match mode {
        Mode::Apply => migrations::apply(&db, &tables).await.map(|report| {
            let mut lines = Vec::new();
            if let Some(legacy) = report.adopted {
                lines.push(format!("adopted {legacy} as migration 0001"));
            }
            lines.extend(
                report
                    .applied
                    .iter()
                    .map(|migration| format!("applied {}", describe(migration))),
            );
            lines.push(summary(&report.status));
            (lines, Outcome::Current)
        }),
        Mode::DryRun => migrations::status(&db, &tables)
            .await
            .map(|status| (planned(&status), outcome(&status))),
        Mode::Status => migrations::status(&db, &tables).await.map(|status| {
            let mut lines: Vec<String> = status.applied.iter().map(applied).collect();
            lines.extend(planned(&status));
            (lines, outcome(&status))
        }),
        Mode::Verify => migrations::verify(&db, &tables).await.map(|status| {
            let mut lines = planned(&status);
            if status.is_current() {
                lines.push("every table matches its contract".to_owned());
            }
            (lines, outcome(&status))
        }),
    };
    db.close().await;
    let (lines, outcome) = result.map_err(MigrateError::Migration)?;
    for line in lines {
        writeln!(out, "{line}").map_err(MigrateError::Output)?;
    }
    Ok(outcome)
}

/// [`Outcome::Current`] when nothing is pending.
fn outcome(status: &SchemaStatus) -> Outcome {
    if status.is_current() {
        Outcome::Current
    } else {
        Outcome::Pending
    }
}

/// The adoption and migrations [`Mode::Apply`] would run, and a summary.
fn planned(status: &SchemaStatus) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(legacy) = status.legacy {
        lines.push(format!("pending adoption of {legacy} as migration 0001"));
    }
    let skip = usize::from(status.legacy.is_some());
    lines.extend(
        status
            .pending
            .iter()
            .skip(skip)
            .map(|migration| format!("pending {}", describe(migration))),
    );
    lines.push(summary(status));
    lines
}

/// `0002 name (compatible, autocommit)`.
fn describe(migration: &Migration) -> String {
    let compatibility = match migration.compatibility {
        Compatibility::Compatible => "compatible",
        Compatibility::Breaking => "breaking",
    };
    let execution = match migration.execution {
        Execution::Transaction => "transaction",
        Execution::Autocommit => "autocommit",
    };
    format!(
        "{} {} ({compatibility}, {execution})",
        migration.number, migration.name
    )
}

/// One line of the applied history.
fn applied(row: &AppliedMigration) -> String {
    let mut line = format!(
        "applied {} {} at {} (min compatible {})",
        row.number, row.name, row.applied_at, row.min_compatible
    );
    if let Some(legacy) = &row.adopted_from {
        use std::fmt::Write as _;
        let _ = write!(line, ", adopted from {legacy}");
    }
    if row.number > LATEST_MIGRATION {
        line.push_str(", newer than this binary");
    }
    line
}

/// Where the schema stands relative to this binary.
fn summary(status: &SchemaStatus) -> String {
    let database = status
        .database()
        .map_or_else(|| "none".to_owned(), |number| number.to_string());
    let pending = status.pending.len();
    let state = if status.is_current() {
        "current".to_owned()
    } else {
        format!("{pending} pending")
    };
    format!("schema at {database}, binary supports {LATEST_MIGRATION}: {state}")
}
