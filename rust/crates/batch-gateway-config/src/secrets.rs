//! Secret settings replaced from the environment before a YAML document is
//! deserialized.
//!
//! Each [`SecretOverride`] names a variable and the setting it replaces;
//! `<variable>_FILE` names a file whose content, without one trailing
//! newline, is the secret instead. Setting both forms of one variable is an
//! error. The shared sections take [`SHARED_SECRET_OVERRIDES`]:
//!
//! | Variable | Setting |
//! |---|---|
//! | `BATCH_GATEWAY_POSTGRES_URL` | `postgres.url` |
//! | `BATCH_GATEWAY_S3_SECRET_ACCESS_KEY` | `store.s3.secret_access_key` |
//! | `BATCH_GATEWAY_S3_SESSION_TOKEN` | `store.s3.session_token` |
//! | `BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` | `store.gcs.service_account_key` |
//!
//! An adapter with more secret settings declares its own overrides and
//! applies them in the same [`apply`] call.
//!
//! The proxy token has no setting in the document: it is read only from
//! [`PROXY_TOKEN_VARIABLE`] or its `_FILE` form, with [`read`].

use std::fmt;

use serde_yaml::{Mapping, Value};

/// The variable holding the proxy token, `tenancy.proxy_token` of
/// [`crate::sections::TenancyConfig`].
pub const PROXY_TOKEN_VARIABLE: &str = "BATCH_GATEWAY_PROXY_TOKEN";

/// A secret read from the environment, kept out of `Debug` output.
#[derive(Clone, Eq, PartialEq)]
pub struct SecretValue(String);

impl SecretValue {
    /// The secret.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for SecretValue {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// One secret setting replaceable from the environment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SecretOverride {
    /// The environment variable; `<variable>_FILE` names a file instead.
    pub variable: &'static str,
    /// Path of the setting from the document root. A missing first section
    /// is created; a missing deeper section is an error.
    pub path: &'static [&'static str],
    /// The `kind` the setting's section must have, for internally tagged
    /// sections.
    pub kind: Option<&'static str>,
}

/// The secret overrides of the shared sections, in the order they are
/// applied.
pub const SHARED_SECRET_OVERRIDES: [SecretOverride; 4] = [
    SecretOverride {
        variable: "BATCH_GATEWAY_POSTGRES_URL",
        path: &["postgres", "url"],
        kind: None,
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_S3_SECRET_ACCESS_KEY",
        path: &["store", "s3", "secret_access_key"],
        kind: None,
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_S3_SESSION_TOKEN",
        path: &["store", "s3", "session_token"],
        kind: None,
    },
    SecretOverride {
        variable: "BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY",
        path: &["store", "gcs", "service_account_key"],
        kind: None,
    },
];

/// A secret override could not be applied.
#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    /// Both forms of a secret override are set.
    #[error("both {variable} and {variable}_FILE are set")]
    Ambiguous {
        /// The variable.
        variable: &'static str,
    },
    /// A secret file could not be read.
    #[error("read the file named by {variable}_FILE")]
    File {
        /// The variable.
        variable: &'static str,
        /// Why it could not be read.
        #[source]
        source: std::io::Error,
    },
    /// A secret override targets a section the document does not
    /// configure.
    #[error("{variable} is set but the configuration has no `{section}` section")]
    TargetMissing {
        /// The variable.
        variable: &'static str,
        /// The missing section.
        section: String,
    },
    /// A secret override targets a section of another kind.
    #[error("{variable} is set but `{section}` is not of kind {kind}")]
    KindMismatch {
        /// The variable.
        variable: &'static str,
        /// The section.
        section: String,
        /// The kind the variable applies to.
        kind: &'static str,
    },
}

/// Replace the settings of `overrides` in `document` with the values found
/// through `env`, in order. Returns whether any override applied.
///
/// # Errors
///
/// Returns [`SecretError`] for the first override whose variables are
/// ambiguous, whose file cannot be read, or whose target section is missing
/// or of another kind.
pub fn apply<'a>(
    document: &mut Value,
    overrides: impl IntoIterator<Item = &'a SecretOverride>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<bool, SecretError> {
    let mut applied = false;
    for secret in overrides {
        let Some(value) = secret_value(secret.variable, &env)? else {
            continue;
        };
        set_path(document, secret, value)?;
        applied = true;
    }
    Ok(applied)
}

/// The secret in `variable`, or in the file `<variable>_FILE` names
/// without one trailing newline; `None` when neither is set.
///
/// # Errors
///
/// Returns [`SecretError`] when both forms are set or the file cannot be
/// read.
pub fn read(
    variable: &'static str,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Option<SecretValue>, SecretError> {
    Ok(secret_value(variable, &env)?.map(SecretValue))
}

/// The value of `variable`, or the content of the file `<variable>_FILE`
/// names without one trailing newline.
fn secret_value(
    variable: &'static str,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, SecretError> {
    let direct = env(variable);
    let file = env(&format!("{variable}_FILE"));
    match (direct, file) {
        (Some(_), Some(_)) => Err(SecretError::Ambiguous { variable }),
        (Some(value), None) => Ok(Some(value)),
        (None, Some(path)) => {
            let mut content = std::fs::read_to_string(&path)
                .map_err(|source| SecretError::File { variable, source })?;
            let new_len = content
                .strip_suffix("\r\n")
                .or_else(|| content.strip_suffix('\n'))
                .map_or(content.len(), str::len);
            content.truncate(new_len);
            Ok(Some(content))
        }
        (None, None) => Ok(None),
    }
}

/// Write `value` at the override's path. A missing top-level section is
/// created; a missing nested section is an error.
fn set_path(
    document: &mut Value,
    secret: &SecretOverride,
    value: String,
) -> Result<(), SecretError> {
    let missing = |depth: usize| SecretError::TargetMissing {
        variable: secret.variable,
        section: secret
            .path
            .iter()
            .take(depth)
            .copied()
            .collect::<Vec<_>>()
            .join("."),
    };
    let Some((leaf, sections)) = secret.path.split_last() else {
        return Ok(());
    };
    let mut node = document;
    for (depth, section) in sections.iter().enumerate() {
        let mapping = node.as_mapping_mut().ok_or_else(|| missing(depth))?;
        let key = Value::String((*section).to_owned());
        if depth == 0 && !mapping.contains_key(&key) {
            mapping.insert(key.clone(), Value::Mapping(Mapping::new()));
        }
        node = mapping.get_mut(&key).ok_or_else(|| missing(depth + 1))?;
    }
    let mapping = node
        .as_mapping_mut()
        .ok_or_else(|| missing(sections.len()))?;
    if let Some(kind) = secret.kind
        && mapping.get("kind").and_then(Value::as_str) != Some(kind)
    {
        return Err(SecretError::KindMismatch {
            variable: secret.variable,
            section: sections.join("."),
            kind,
        });
    }
    mapping.insert(Value::String((*leaf).to_owned()), Value::String(value));
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_yaml::Value;

    use crate::secrets::{
        PROXY_TOKEN_VARIABLE, SHARED_SECRET_OVERRIDES, SecretError, SecretOverride, apply, read,
    };

    const TRANSPORT: [SecretOverride; 2] = [
        SecretOverride {
            variable: "TEST_REDIS_URL",
            path: &["worker", "transport", "url"],
            kind: Some("redis"),
        },
        SecretOverride {
            variable: "TEST_SQL_URL",
            path: &["worker", "transport", "url"],
            kind: Some("sql"),
        },
    ];

    struct TempFile(std::path::PathBuf);

    impl TempFile {
        fn new(name: &str, content: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "batch-gateway-config-secrets-{}-{name}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("secret");
            std::fs::write(&path, content).unwrap();
            Self(path)
        }

        fn path(&self) -> &str {
            self.0.to_str().unwrap()
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            if let Some(dir) = self.0.parent() {
                std::fs::remove_dir_all(dir).unwrap();
            }
        }
    }

    fn doc(yaml: &str) -> Value {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn run(
        document: &mut Value,
        overrides: &[SecretOverride],
        env: &[(&str, &str)],
    ) -> Result<bool, SecretError> {
        let env: BTreeMap<String, String> = env
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        apply(document, overrides, |name| env.get(name).cloned())
    }

    fn at<'a>(document: &'a Value, path: &[&str]) -> &'a Value {
        path.iter().fold(document, |node, key| &node[*key])
    }

    #[test]
    fn the_proxy_token_is_read_from_either_form() {
        let env = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect()
        };
        let none = env(&[]);
        assert_eq!(
            read(PROXY_TOKEN_VARIABLE, |name| none.get(name).cloned()).unwrap(),
            None
        );
        let direct = env(&[("BATCH_GATEWAY_PROXY_TOKEN", "t0ken")]);
        let token = read(PROXY_TOKEN_VARIABLE, |name| direct.get(name).cloned())
            .unwrap()
            .unwrap();
        assert_eq!(token.expose(), "t0ken");
        assert_eq!(format!("{token:?}"), "<redacted>");
        let file = TempFile::new("proxy-token", "from-file\n");
        let by_file = env(&[("BATCH_GATEWAY_PROXY_TOKEN_FILE", file.path())]);
        assert_eq!(
            read(PROXY_TOKEN_VARIABLE, |name| by_file.get(name).cloned())
                .unwrap()
                .unwrap()
                .expose(),
            "from-file"
        );
        let both = env(&[
            ("BATCH_GATEWAY_PROXY_TOKEN", "a"),
            ("BATCH_GATEWAY_PROXY_TOKEN_FILE", file.path()),
        ]);
        assert!(matches!(
            read(PROXY_TOKEN_VARIABLE, |name| both.get(name).cloned()),
            Err(SecretError::Ambiguous {
                variable: "BATCH_GATEWAY_PROXY_TOKEN"
            })
        ));
    }

    #[test]
    fn nothing_set_changes_nothing() {
        let original = doc("postgres: {url: postgres://file/db}\n");
        let mut document = original.clone();
        assert!(!run(&mut document, &SHARED_SECRET_OVERRIDES, &[]).unwrap());
        assert_eq!(document, original);
    }

    #[test]
    fn every_shared_override_replaces_its_setting() {
        let mut document = doc(
            "postgres: {url: postgres://file/db}\nstore: {s3: {bucket: b, secret_access_key: old}}\n",
        );
        assert!(
            run(
                &mut document,
                &SHARED_SECRET_OVERRIDES,
                &[
                    ("BATCH_GATEWAY_POSTGRES_URL", "postgres://env/db"),
                    ("BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "s3-key"),
                    ("BATCH_GATEWAY_S3_SESSION_TOKEN", "s3-token"),
                ],
            )
            .unwrap()
        );
        assert_eq!(at(&document, &["postgres", "url"]), "postgres://env/db");
        assert_eq!(
            at(&document, &["store", "s3", "secret_access_key"]),
            "s3-key"
        );
        assert_eq!(at(&document, &["store", "s3", "session_token"]), "s3-token");
        assert_eq!(at(&document, &["store", "s3", "bucket"]), "b");

        let mut document = doc("store: {gcs: {bucket: b}}\n");
        run(
            &mut document,
            &SHARED_SECRET_OVERRIDES,
            &[("BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY", "{}")],
        )
        .unwrap();
        assert_eq!(
            at(&document, &["store", "gcs", "service_account_key"]),
            "{}"
        );
    }

    #[test]
    fn a_missing_top_level_section_is_created() {
        let mut document = doc("store: {filesystem: {root: /d}}\n");
        run(
            &mut document,
            &SHARED_SECRET_OVERRIDES,
            &[("BATCH_GATEWAY_POSTGRES_URL", "postgres://env/db")],
        )
        .unwrap();
        assert_eq!(at(&document, &["postgres", "url"]), "postgres://env/db");
    }

    #[test]
    fn file_forms_are_read_without_one_trailing_newline() {
        for (content, expected) in [
            ("postgres://file/db\n", "postgres://file/db"),
            ("postgres://file/db\r\n", "postgres://file/db"),
            ("postgres://file/db", "postgres://file/db"),
            ("postgres://file/db\n\n", "postgres://file/db\n"),
        ] {
            let file = TempFile::new("trailing", content);
            let mut document = doc("postgres: {url: x}\n");
            run(
                &mut document,
                &SHARED_SECRET_OVERRIDES,
                &[("BATCH_GATEWAY_POSTGRES_URL_FILE", file.path())],
            )
            .unwrap();
            assert_eq!(at(&document, &["postgres", "url"]), expected, "{content:?}");
        }
    }

    #[test]
    fn both_forms_are_ambiguous() {
        let mut document = doc("postgres: {url: x}\n");
        let error = run(
            &mut document,
            &SHARED_SECRET_OVERRIDES,
            &[
                ("BATCH_GATEWAY_POSTGRES_URL", "a"),
                ("BATCH_GATEWAY_POSTGRES_URL_FILE", "/x"),
            ],
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                SecretError::Ambiguous {
                    variable: "BATCH_GATEWAY_POSTGRES_URL"
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "both BATCH_GATEWAY_POSTGRES_URL and BATCH_GATEWAY_POSTGRES_URL_FILE are set"
        );
    }

    #[test]
    fn an_unreadable_file_is_an_error() {
        let mut document = doc("postgres: {url: x}\n");
        let error = run(
            &mut document,
            &SHARED_SECRET_OVERRIDES,
            &[("BATCH_GATEWAY_POSTGRES_URL_FILE", "/nonexistent/secret")],
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                SecretError::File {
                    variable: "BATCH_GATEWAY_POSTGRES_URL",
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_missing_nested_section_is_an_error() {
        for (yaml, variable, section) in [
            (
                "store: {filesystem: {root: /d}}\n",
                "BATCH_GATEWAY_S3_SESSION_TOKEN",
                "store.s3",
            ),
            (
                "postgres: {url: x}\n",
                "BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY",
                "store.gcs",
            ),
            ("store: 7\n", "BATCH_GATEWAY_S3_SECRET_ACCESS_KEY", "store"),
        ] {
            let mut document = doc(yaml);
            match run(&mut document, &SHARED_SECRET_OVERRIDES, &[(variable, "v")]) {
                Err(SecretError::TargetMissing {
                    variable: reported,
                    section: missing,
                }) => assert_eq!((reported, missing.as_str()), (variable, section)),
                other => panic!("{yaml}: {other:?}"),
            }
        }
    }

    #[test]
    fn adapter_overrides_run_through_the_same_call_and_check_the_kind() {
        let overrides: Vec<SecretOverride> = SHARED_SECRET_OVERRIDES
            .iter()
            .chain(&TRANSPORT)
            .copied()
            .collect();
        let redis = "postgres: {url: x}\nworker: {transport: {kind: redis, url: redis://r}}\n";
        let mut document = doc(redis);
        run(
            &mut document,
            &overrides,
            &[
                ("TEST_REDIS_URL", "rediss://secret@r/1"),
                ("BATCH_GATEWAY_POSTGRES_URL", "postgres://env/db"),
            ],
        )
        .unwrap();
        assert_eq!(
            at(&document, &["worker", "transport", "url"]),
            "rediss://secret@r/1"
        );
        assert_eq!(at(&document, &["postgres", "url"]), "postgres://env/db");

        let mut document = doc(redis);
        match run(&mut document, &overrides, &[("TEST_SQL_URL", "x")]) {
            Err(SecretError::KindMismatch {
                variable,
                section,
                kind,
            }) => assert_eq!(
                (variable, section.as_str(), kind),
                ("TEST_SQL_URL", "worker.transport", "sql")
            ),
            other => panic!("{other:?}"),
        }

        let mut document = doc("postgres: {url: x}\n");
        match run(&mut document, &overrides, &[("TEST_REDIS_URL", "x")]) {
            Err(SecretError::TargetMissing { section, .. }) => {
                assert_eq!(section, "worker.transport");
            }
            other => panic!("{other:?}"),
        }
    }
}
