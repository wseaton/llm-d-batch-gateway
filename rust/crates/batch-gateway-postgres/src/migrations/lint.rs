//! Rules over the SQL of migrations that reject what would break the
//! previous release or block writes, checked for every migration in
//! [`MIGRATIONS`](crate::migrations::MIGRATIONS) by the tests below.

use crate::migrations::{Compatibility, Execution, Migration, SchemaTables, Step};

/// A rule a migration step breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Rule {
    /// A compatible migration drops an object.
    Drop,
    /// A compatible migration renames an object.
    Rename,
    /// A compatible migration empties a table.
    Truncate,
    /// A compatible migration changes a type.
    TypeChange,
    /// A compatible migration makes a column `NOT NULL`.
    SetNotNull,
    /// A compatible migration adds a `NOT NULL` column without a default,
    /// which inserts of the previous release fail.
    NotNullWithoutDefault,
    /// A compatible migration adds a constraint or unique index that writes
    /// of the previous release may violate.
    AddsConstraint,
    /// A migration after the baseline builds an index on an existing table
    /// with a plain `CREATE INDEX`, which blocks writes.
    BlockingIndex,
    /// An autocommit migration has a SQL step that cannot be repeated.
    NotIdempotent,
}

/// A rule broken by one step of a migration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Violation {
    /// The index of the step.
    pub(crate) step: usize,
    /// The rule.
    pub(crate) rule: Rule,
}

/// The upper-case words of `sql`, without string literals.
fn words(sql: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quoted = false;
    for c in sql.chars() {
        if c == '\'' {
            quoted = !quoted;
        }
        if !quoted && (c.is_ascii_alphanumeric() || c == '_') {
            word.push(c.to_ascii_uppercase());
        } else if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// Whether `words` contains `sequence`.
fn has(words: &[String], sequence: &[&str]) -> bool {
    words.windows(sequence.len()).any(|window| {
        window
            .iter()
            .zip(sequence)
            .all(|(word, expected)| word == expected)
    })
}

/// The tables `CREATE TABLE` statements in `steps` create, upper case.
fn created_tables(steps: &[Step]) -> Vec<String> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Sql(sql) => Some(words(sql)),
            Step::CreateIndexConcurrently { .. } => None,
        })
        .filter_map(|words| {
            let position = words
                .windows(2)
                .position(|w| w[0] == "CREATE" && w[1] == "TABLE")?;
            words
                .iter()
                .skip(position + 2)
                .find(|word| !["IF", "NOT", "EXISTS"].contains(&word.as_str()))
                .cloned()
        })
        .collect()
}

/// The rules a compatible migration's statement breaks.
fn compatibility_rules(words: &[String]) -> Vec<Rule> {
    let mut rules = Vec::new();
    for (word, rule) in [
        ("DROP", Rule::Drop),
        ("RENAME", Rule::Rename),
        ("TRUNCATE", Rule::Truncate),
        ("UNIQUE", Rule::AddsConstraint),
    ] {
        if words.iter().any(|w| w == word) {
            rules.push(rule);
        }
    }
    if words.iter().enumerate().any(|(position, word)| {
        word == "TYPE"
            && words
                .iter()
                .take(position)
                .rev()
                .take(5)
                .any(|before| before == "ALTER")
    }) {
        rules.push(Rule::TypeChange);
    }
    if has(words, &["SET", "NOT", "NULL"]) {
        rules.push(Rule::SetNotNull);
    }
    let adds: Vec<usize> = words
        .iter()
        .enumerate()
        .filter(|(_, word)| *word == "ADD")
        .map(|(position, _)| position)
        .collect();
    for (n, start) in adds.iter().enumerate() {
        let end = adds.get(n + 1).copied().unwrap_or(words.len());
        let clause = &words[*start..end];
        let kind = clause.get(1).map(String::as_str);
        if matches!(
            kind,
            Some("CONSTRAINT" | "PRIMARY" | "UNIQUE" | "FOREIGN" | "CHECK" | "EXCLUDE")
        ) {
            rules.push(Rule::AddsConstraint);
        } else if has(clause, &["NOT", "NULL"]) && !clause.iter().any(|w| w == "DEFAULT") {
            rules.push(Rule::NotNullWithoutDefault);
        }
    }
    rules.sort_by_key(|rule| *rule as u8);
    rules.dedup();
    rules
}

/// Every rule `migration` breaks for `tables`.
pub(crate) fn lint(migration: &Migration, tables: &SchemaTables) -> Vec<Violation> {
    lint_steps(migration, &migration.steps(tables))
}

/// Every rule `steps`, rendered from `migration`, break.
fn lint_steps(migration: &Migration, steps: &[Step]) -> Vec<Violation> {
    let created = created_tables(steps);
    let mut violations = Vec::new();
    for (step, sql) in steps.iter().enumerate().filter_map(|(n, step)| match step {
        Step::Sql(sql) => Some((n, sql)),
        Step::CreateIndexConcurrently { .. } => None,
    }) {
        let words = words(sql);
        let mut rules = Vec::new();
        if migration.compatibility == Compatibility::Compatible {
            rules.extend(compatibility_rules(&words));
        }
        if migration.number.get() > 1
            && let Some(index) = words.iter().position(|w| w == "INDEX")
            && words.iter().take(index).any(|w| w == "CREATE")
        {
            let on = words
                .iter()
                .skip(index)
                .skip_while(|w| *w != "ON")
                .nth(1)
                .filter(|w| *w != "ONLY")
                .cloned()
                .unwrap_or_default();
            if !created.contains(&on) {
                rules.push(Rule::BlockingIndex);
            }
        }
        if migration.execution == Execution::Autocommit
            && !has(&words, &["IF", "NOT", "EXISTS"])
            && !has(&words, &["IF", "EXISTS"])
        {
            rules.push(Rule::NotIdempotent);
        }
        violations.extend(rules.into_iter().map(|rule| Violation { step, rule }));
    }
    violations
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::schema::batches_table,
        files::schema::files_table,
        migrations::{
            Compatibility, Execution, MIGRATIONS, Migration, MigrationNumber, SchemaTables, Step,
            lint::{Rule, lint, lint_steps, words},
        },
    };

    fn tables(files: &str, batches: &str) -> SchemaTables {
        SchemaTables {
            files: files_table(files).unwrap(),
            batches: batches_table(batches).unwrap(),
        }
    }

    fn no_steps(_tables: &SchemaTables) -> Vec<Step> {
        Vec::new()
    }

    /// The rules broken by `sql`, `;`-separated statements, as the steps of
    /// migration 7.
    fn rules_of(sql: &str, compatibility: Compatibility, execution: Execution) -> Vec<Rule> {
        let migration = Migration {
            number: MigrationNumber(7),
            name: "probe",
            compatibility,
            execution,
            steps: no_steps,
        };
        let steps: Vec<Step> = sql
            .split(';')
            .map(|statement| Step::Sql(statement.trim().to_owned()))
            .collect();
        lint_steps(&migration, &steps)
            .into_iter()
            .map(|violation| violation.rule)
            .collect()
    }

    #[test]
    fn every_migration_passes_the_lint() {
        for tables in [
            tables("batch_gateway_files", "batch_gateway_batches"),
            tables(&"f".repeat(48), &"b".repeat(48)),
        ] {
            for migration in MIGRATIONS {
                assert_eq!(lint(migration, &tables), [], "{}", migration.name);
            }
        }
    }

    #[test]
    fn string_literals_are_not_words() {
        assert_eq!(
            words("CHECK (state IN ('drop table', 'x''y')) AND a_b = 1"),
            ["CHECK", "STATE", "IN", "AND", "A_B", "1"]
        );
    }

    #[test]
    fn compatible_migrations_only_add() {
        let compatible = |sql| rules_of(sql, Compatibility::Compatible, Execution::Transaction);
        for (sql, rule) in [
            ("DROP TABLE b_old", Rule::Drop),
            ("ALTER TABLE b DROP COLUMN metadata", Rule::Drop),
            ("ALTER TABLE b RENAME COLUMN a TO c", Rule::Rename),
            ("ALTER TABLE b RENAME TO c", Rule::Rename),
            ("TRUNCATE b", Rule::Truncate),
            (
                "ALTER TABLE b ALTER COLUMN epoch TYPE INTEGER",
                Rule::TypeChange,
            ),
            (
                "ALTER TABLE b ALTER epoch SET DATA TYPE INTEGER",
                Rule::TypeChange,
            ),
            ("ALTER TYPE mood ADD VALUE 'x'", Rule::TypeChange),
            (
                "ALTER TABLE b ALTER COLUMN metadata SET NOT NULL",
                Rule::SetNotNull,
            ),
            (
                "ALTER TABLE b ADD COLUMN x TEXT NOT NULL",
                Rule::NotNullWithoutDefault,
            ),
            (
                "ALTER TABLE b ADD x TEXT NOT NULL",
                Rule::NotNullWithoutDefault,
            ),
            (
                "ALTER TABLE b ADD COLUMN y TEXT, ADD COLUMN x TEXT NOT NULL",
                Rule::NotNullWithoutDefault,
            ),
            (
                "ALTER TABLE b ADD CONSTRAINT c CHECK (epoch < 9)",
                Rule::AddsConstraint,
            ),
            (
                "ALTER TABLE b ADD UNIQUE (input_file_id)",
                Rule::AddsConstraint,
            ),
            ("ALTER TABLE b ADD PRIMARY KEY (id)", Rule::AddsConstraint),
            ("CREATE UNIQUE INDEX u ON b_new (x)", Rule::AddsConstraint),
        ] {
            assert!(
                compatible(sql).contains(&rule),
                "{sql}: {:?}",
                compatible(sql)
            );
        }
        for sql in [
            "ALTER TABLE b ADD COLUMN x TEXT",
            "ALTER TABLE b ADD COLUMN x BIGINT NOT NULL DEFAULT 0 CHECK (x >= 0)",
            "CREATE TABLE b_new (id TEXT NOT NULL, CONSTRAINT b_new_pkey PRIMARY KEY (id))",
            "UPDATE b SET metadata = '{}' WHERE metadata IS NULL",
            "ALTER TABLE b ADD COLUMN dropped_at BIGINT",
            "COMMENT ON COLUMN b.id IS 'drop me'",
        ] {
            assert_eq!(compatible(sql), [], "{sql}");
        }
        assert_eq!(
            rules_of(
                "ALTER TABLE b DROP COLUMN metadata",
                Compatibility::Breaking,
                Execution::Transaction
            ),
            [],
            "breaking migrations may remove"
        );
    }

    #[test]
    fn indexes_on_existing_tables_are_built_concurrently() {
        let breaking = |sql| rules_of(sql, Compatibility::Breaking, Execution::Transaction);
        assert_eq!(breaking("CREATE INDEX i ON b (x)"), [Rule::BlockingIndex]);
        assert_eq!(
            breaking("CREATE INDEX IF NOT EXISTS i ON ONLY b (x)"),
            [Rule::BlockingIndex]
        );
        assert_eq!(
            breaking("CREATE TABLE b_new (x TEXT); CREATE INDEX i ON b_new (x)"),
            []
        );
        assert_eq!(
            rules_of(
                "CREATE INDEX IF NOT EXISTS i ON b (x)",
                Compatibility::Compatible,
                Execution::Autocommit
            ),
            [Rule::BlockingIndex]
        );
    }

    #[test]
    fn autocommit_statements_are_repeatable() {
        let autocommit = |sql| rules_of(sql, Compatibility::Breaking, Execution::Autocommit);
        assert_eq!(
            autocommit("ALTER TABLE b ADD COLUMN x TEXT"),
            [Rule::NotIdempotent]
        );
        assert_eq!(
            autocommit("ALTER TABLE b ADD COLUMN IF NOT EXISTS x TEXT"),
            []
        );
        assert_eq!(autocommit("DROP INDEX IF EXISTS i"), []);
    }
}
