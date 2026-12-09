//! The allowlist of intentional differences between the left and right gateways.

use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::diff::{DiffKind, Difference};
use crate::pointer::{PointerPattern, split};

/// Errors raised while loading an allowlist.
#[derive(Debug, thiserror::Error)]
pub enum AllowlistError {
    /// The allowlist file could not be read.
    #[error("read allowlist {path}: {source}")]
    Read {
        /// Path of the allowlist file.
        path: String,
        /// Underlying I/O error.
        source: std::io::Error,
    },
    /// The allowlist is not valid JSON of the expected shape.
    #[error("parse allowlist: {0}")]
    Parse(#[from] serde_json::Error),
    /// An entry has no reason.
    #[error("allowlist entry {index} has an empty reason")]
    MissingReason {
        /// Zero-based index of the entry.
        index: usize,
    },
}

/// A scenario or step name pattern: an exact name, or `*` for any.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum NamePattern {
    /// Matches every name.
    Any,
    /// Matches one name exactly.
    Exact(String),
}

impl NamePattern {
    /// Reports whether `name` matches.
    pub fn matches(&self, name: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(expected) => expected == name,
        }
    }
}

impl From<String> for NamePattern {
    fn from(raw: String) -> Self {
        if raw == "*" {
            Self::Any
        } else {
            Self::Exact(raw)
        }
    }
}

impl From<NamePattern> for String {
    fn from(pattern: NamePattern) -> Self {
        match pattern {
            NamePattern::Any => "*".to_owned(),
            NamePattern::Exact(name) => name,
        }
    }
}

/// One intentional difference.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowEntry {
    /// Scenario the difference belongs to.
    pub scenario: NamePattern,
    /// Step the difference belongs to.
    pub step: NamePattern,
    /// JSON pointer into the step value (`/status`, `/headers/<name>`, `/body/...`), with `*` segments.
    pub path: PointerPattern,
    /// Kind of difference; any kind when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<DiffKind>,
    /// Required left value; any value when absent.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub left: Option<Value>,
    /// Required right value; any value when absent.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub right: Option<Value>,
    /// One sentence explaining why the difference is intended.
    pub reason: String,
}

fn present_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl AllowEntry {
    /// Reports whether this entry covers `difference` in `scenario`.
    pub fn covers(&self, scenario: &str, difference: &Difference) -> bool {
        self.scenario.matches(scenario)
            && self.step.matches(&difference.step)
            && split(&difference.pointer).is_ok_and(|tokens| self.path.matches(&tokens))
            && self.kind.is_none_or(|kind| kind == difference.kind)
            && expected_matches(self.left.as_ref(), difference.left.as_ref())
            && expected_matches(self.right.as_ref(), difference.right.as_ref())
    }
}

fn expected_matches(expected: Option<&Value>, actual: Option<&Value>) -> bool {
    expected.is_none_or(|expected| actual == Some(expected))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistFile {
    entries: Vec<AllowEntry>,
}

/// A loaded allowlist.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Allowlist {
    entries: Vec<AllowEntry>,
}

impl Allowlist {
    /// An allowlist that covers nothing.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Loads an allowlist from a JSON file.
    ///
    /// # Errors
    ///
    /// Returns [`AllowlistError`] when the file cannot be read or is invalid.
    pub fn load(path: &Path) -> Result<Self, AllowlistError> {
        let raw = std::fs::read_to_string(path).map_err(|source| AllowlistError::Read {
            path: path.display().to_string(),
            source,
        })?;
        Self::from_json(&raw)
    }

    /// Parses an allowlist from JSON text.
    ///
    /// # Errors
    ///
    /// Returns [`AllowlistError`] when the text is invalid or an entry has no reason.
    pub fn from_json(raw: &str) -> Result<Self, AllowlistError> {
        let file: AllowlistFile = serde_json::from_str(raw)?;
        if let Some(index) = file
            .entries
            .iter()
            .position(|entry| entry.reason.trim().is_empty())
        {
            return Err(AllowlistError::MissingReason { index });
        }
        Ok(Self {
            entries: file.entries,
        })
    }

    /// All entries, in file order.
    pub fn entries(&self) -> &[AllowEntry] {
        &self.entries
    }

    /// Index of the first entry covering `difference` in `scenario`.
    pub fn find(&self, scenario: &str, difference: &Difference) -> Option<usize> {
        self.entries
            .iter()
            .position(|entry| entry.covers(scenario, difference))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::allowlist::{Allowlist, AllowlistError, NamePattern};
    use crate::diff::{DiffKind, Difference};

    fn difference(
        step: &str,
        pointer: &str,
        kind: DiffKind,
        left: Value,
        right: Value,
    ) -> Difference {
        Difference {
            step: step.to_owned(),
            pointer: pointer.to_owned(),
            kind,
            left: Some(left),
            right: Some(right),
        }
    }

    const ALLOWLIST: &str = r#"{
        "entries": [
            {
                "scenario": "unknown-routes",
                "step": "put-files",
                "path": "/status",
                "kind": "value_mismatch",
                "left": 404,
                "right": 405,
                "reason": "wrong method"
            },
            {
                "scenario": "*",
                "step": "*",
                "path": "/body/first_id",
                "left": "",
                "right": null,
                "reason": "empty page cursor"
            },
            {
                "scenario": "*",
                "step": "*",
                "path": "/body/*/message",
                "reason": "wording"
            }
        ]
    }"#;

    #[test]
    fn matches_exact_entry_only_with_expected_values() {
        let allowlist = Allowlist::from_json(ALLOWLIST).unwrap();
        let allowed = difference(
            "put-files",
            "/status",
            DiffKind::ValueMismatch,
            json!(404),
            json!(405),
        );
        assert_eq!(allowlist.find("unknown-routes", &allowed), Some(0));
        let server_error = difference(
            "put-files",
            "/status",
            DiffKind::ValueMismatch,
            json!(404),
            json!(500),
        );
        assert_eq!(allowlist.find("unknown-routes", &server_error), None);
        assert_eq!(allowlist.find("other-scenario", &allowed), None);
    }

    #[test]
    fn explicit_null_is_an_expected_value() {
        let allowlist = Allowlist::from_json(ALLOWLIST).unwrap();
        let null_cursor = difference(
            "list",
            "/body/first_id",
            DiffKind::TypeMismatch,
            json!(""),
            Value::Null,
        );
        assert_eq!(allowlist.find("any", &null_cursor), Some(1));
        let string_cursor = difference(
            "list",
            "/body/first_id",
            DiffKind::ValueMismatch,
            json!(""),
            json!("x"),
        );
        assert_eq!(allowlist.find("any", &string_cursor), None);
    }

    #[test]
    fn wildcard_segments_match_one_token() {
        let allowlist = Allowlist::from_json(ALLOWLIST).unwrap();
        let message = difference(
            "s",
            "/body/error/message",
            DiffKind::ValueMismatch,
            json!("a"),
            json!("b"),
        );
        assert_eq!(allowlist.find("x", &message), Some(2));
        let deeper = difference(
            "s",
            "/body/a/b/message",
            DiffKind::ValueMismatch,
            json!("a"),
            json!("b"),
        );
        assert_eq!(allowlist.find("x", &deeper), None);
    }

    #[test]
    fn rejects_empty_reason_and_unknown_fields() {
        let empty_reason =
            r#"{"entries": [{"scenario": "*", "step": "*", "path": "/status", "reason": " "}]}"#;
        assert!(matches!(
            Allowlist::from_json(empty_reason),
            Err(AllowlistError::MissingReason { index: 0 })
        ));
        let unknown = r#"{"entries": [{"scenario": "*", "step": "*", "path": "/status", "reason": "r", "extra": 1}]}"#;
        assert!(matches!(
            Allowlist::from_json(unknown),
            Err(AllowlistError::Parse(_))
        ));
        let bad_pointer =
            r#"{"entries": [{"scenario": "*", "step": "*", "path": "status", "reason": "r"}]}"#;
        assert!(matches!(
            Allowlist::from_json(bad_pointer),
            Err(AllowlistError::Parse(_))
        ));
    }

    #[test]
    fn checked_in_allowlist_names_known_scenarios() {
        let raw = include_str!("../allowlist.json");
        let allowlist = Allowlist::from_json(raw).unwrap();
        assert!(!allowlist.entries().is_empty());
        let scenarios = crate::scenario::all();
        for entry in allowlist.entries() {
            if let NamePattern::Exact(name) = &entry.scenario {
                assert!(
                    scenarios.iter().any(|s| s.name() == name),
                    "allowlist names unknown scenario {name:?}"
                );
            }
        }
    }
}
