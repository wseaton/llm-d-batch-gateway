//! The allowlist of intentional differences between the left and right
//! gateways: transcript entries, and metrics entries that name one family
//! exactly. An entry may be limited to one kind of right-hand gateway; it
//! neither covers nor goes stale in runs against the other kind.

use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::diff::{DiffKind, Difference};
use crate::metrics::{Labels, MetricCheck, MetricDifference};
use crate::pointer::{PointerPattern, split};
use crate::runner::Side;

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
    /// A metrics entry is not specific enough or names fields its check
    /// does not use.
    #[error("metrics allowlist entry {index}: {problem}")]
    InvalidMetricEntry {
        /// Zero-based index in the `metrics` array.
        index: usize,
        /// What is wrong.
        problem: &'static str,
    },
}

/// The kind of gateway on the right-hand side of a run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum RightKind {
    /// The standalone `batch-gateway` binary.
    #[default]
    Standalone,
    /// The filters embedded in praxis-ai.
    Praxis,
}

/// Whether an entry limited to `only` applies to a run against `kind`.
fn applies(only: Option<RightKind>, kind: RightKind) -> bool {
    only.is_none_or(|only| only == kind)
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
    /// The kind of right-hand gateway the entry is limited to; every kind
    /// when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_kind: Option<RightKind>,
    /// One sentence explaining why the difference is intended.
    pub reason: String,
}

fn present_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl AllowEntry {
    /// Reports whether this entry applies to runs against `kind`.
    pub fn applies_to(&self, kind: RightKind) -> bool {
        applies(self.right_kind, kind)
    }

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

/// One intentional metrics difference.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricEntry {
    /// What differs.
    pub check: MetricCheck,
    /// Exact family name.
    pub family: String,
    /// Exact scenario name; required by every check but the family checks,
    /// which must not name one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scenario: Option<String>,
    /// Labels the series must carry; any series of the family when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series: Option<Labels>,
    /// Side of a gauge that was not restored; either side when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub side: Option<Side>,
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
    /// The kind of right-hand gateway the entry is limited to; every kind
    /// when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_kind: Option<RightKind>,
    /// One sentence explaining why the difference is intended.
    pub reason: String,
}

impl MetricEntry {
    /// Reports whether this entry applies to runs against `kind`.
    pub fn applies_to(&self, kind: RightKind) -> bool {
        applies(self.right_kind, kind)
    }

    /// Reports whether this entry covers `difference`, found in `scenario`
    /// or, for family checks, over the whole run.
    pub fn covers(&self, scenario: Option<&str>, difference: &MetricDifference) -> bool {
        self.check == difference.check
            && self.family == difference.family
            && self.scenario.as_deref() == scenario
            && self.series.as_ref().is_none_or(|series| {
                series
                    .iter()
                    .all(|(name, value)| difference.series.get(name) == Some(value))
            })
            && self.side.is_none_or(|side| difference.side == Some(side))
            && expected_matches(self.left.as_ref(), difference.left.as_ref())
            && expected_matches(self.right.as_ref(), difference.right.as_ref())
    }

    fn validate(&self) -> Result<(), &'static str> {
        if self.reason.trim().is_empty() {
            return Err("empty reason");
        }
        if self.family.is_empty() || self.family.contains('*') {
            return Err("family must be an exact name");
        }
        match (self.check.is_family_level(), &self.scenario) {
            (true, Some(_)) => Err("family checks cover the whole run and take no scenario"),
            (true, None) if self.series.is_some() => Err("family checks take no series"),
            (false, None) => Err("series checks name the scenario they cover"),
            (false, Some(name)) if name.contains('*') => Err("scenario must be an exact name"),
            _ if self.side.is_some() && self.check != MetricCheck::GaugeNotRestored => {
                Err("only gauge_not_restored takes a side")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistFile {
    entries: Vec<AllowEntry>,
    #[serde(default)]
    metrics: Vec<MetricEntry>,
}

/// A loaded allowlist, applied to runs against one kind of right-hand
/// gateway.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Allowlist {
    entries: Vec<AllowEntry>,
    metrics: Vec<MetricEntry>,
    right_kind: RightKind,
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
        for (index, entry) in file.metrics.iter().enumerate() {
            entry
                .validate()
                .map_err(|problem| AllowlistError::InvalidMetricEntry { index, problem })?;
        }
        Ok(Self {
            entries: file.entries,
            metrics: file.metrics,
            right_kind: RightKind::default(),
        })
    }

    /// This allowlist applied to runs against `kind`.
    #[must_use]
    pub fn for_right_kind(self, kind: RightKind) -> Self {
        Self {
            right_kind: kind,
            ..self
        }
    }

    /// The kind of right-hand gateway the allowlist is applied to.
    pub fn right_kind(&self) -> RightKind {
        self.right_kind
    }

    /// All entries, in file order.
    pub fn entries(&self) -> &[AllowEntry] {
        &self.entries
    }

    /// Index of the first applicable entry covering `difference` in
    /// `scenario`.
    pub fn find(&self, scenario: &str, difference: &Difference) -> Option<usize> {
        self.entries.iter().position(|entry| {
            entry.applies_to(self.right_kind) && entry.covers(scenario, difference)
        })
    }

    /// All metrics entries, in file order.
    pub fn metrics(&self) -> &[MetricEntry] {
        &self.metrics
    }

    /// Index of the first applicable metrics entry covering `difference`.
    pub fn find_metric(
        &self,
        scenario: Option<&str>,
        difference: &MetricDifference,
    ) -> Option<usize> {
        self.metrics.iter().position(|entry| {
            entry.applies_to(self.right_kind) && entry.covers(scenario, difference)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::allowlist::{Allowlist, AllowlistError, NamePattern, RightKind};
    use crate::diff::{DiffKind, Difference};
    use crate::metrics::{Labels, MetricCheck, MetricDifference};
    use crate::runner::Side;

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
        assert!(!allowlist.metrics().is_empty());
        let scenarios = crate::scenario::all();
        let known = |name: &str| scenarios.iter().any(|s| s.name() == name);
        for entry in allowlist.entries() {
            if let NamePattern::Exact(name) = &entry.scenario {
                assert!(known(name), "allowlist names unknown scenario {name:?}");
            }
        }
        for entry in allowlist.metrics() {
            if let Some(name) = &entry.scenario {
                assert!(
                    known(name),
                    "metrics allowlist names unknown scenario {name:?}"
                );
            }
        }
    }

    fn metric(
        check: MetricCheck,
        family: &str,
        series: &[(&str, &str)],
        side: Option<Side>,
        left: Option<Value>,
        right: Option<Value>,
    ) -> MetricDifference {
        MetricDifference {
            check,
            family: family.to_owned(),
            series: series
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect::<Labels>(),
            side,
            left,
            right,
        }
    }

    const METRICS: &str = r#"{
        "entries": [],
        "metrics": [
            {"check": "family_missing_on_right", "family": "go_goroutines", "reason": "Go runtime"},
            {"check": "delta", "family": "http_requests_total", "scenario": "unknown-routes",
             "series": {"path": "/", "status": "404"}, "left": 1, "right": 0, "reason": "405 keeps the route"},
            {"check": "gauge_not_restored", "family": "active_workers", "scenario": "batches-happy-path",
             "side": "right", "reason": "late"}
        ]
    }"#;

    #[test]
    fn metric_entries_match_exactly() {
        let allowlist = Allowlist::from_json(METRICS).unwrap();
        let runtime = metric(
            MetricCheck::FamilyMissingOnRight,
            "go_goroutines",
            &[],
            None,
            None,
            None,
        );
        assert_eq!(allowlist.find_metric(None, &runtime), Some(0));
        assert_eq!(
            allowlist.find_metric(Some("files-crud"), &runtime),
            None,
            "family entries cover the run, not a scenario"
        );
        let other_family = metric(
            MetricCheck::FamilyMissingOnRight,
            "go_threads",
            &[],
            None,
            None,
            None,
        );
        assert_eq!(allowlist.find_metric(None, &other_family), None);

        let labels = [("method", "PUT"), ("path", "/"), ("status", "404")];
        let delta = metric(
            MetricCheck::Delta,
            "http_requests_total",
            &labels,
            None,
            Some(json!(1)),
            Some(json!(0)),
        );
        assert_eq!(
            allowlist.find_metric(Some("unknown-routes"), &delta),
            Some(1)
        );
        assert_eq!(allowlist.find_metric(Some("files-crud"), &delta), None);
        let twice = metric(
            MetricCheck::Delta,
            "http_requests_total",
            &labels,
            None,
            Some(json!(2)),
            Some(json!(0)),
        );
        assert_eq!(allowlist.find_metric(Some("unknown-routes"), &twice), None);
        let other_series = metric(
            MetricCheck::Delta,
            "http_requests_total",
            &[("path", "/v1/files"), ("status", "404")],
            None,
            Some(json!(1)),
            Some(json!(0)),
        );
        assert_eq!(
            allowlist.find_metric(Some("unknown-routes"), &other_series),
            None
        );

        let gauge = |side| {
            metric(
                MetricCheck::GaugeNotRestored,
                "active_workers",
                &[],
                Some(side),
                None,
                None,
            )
        };
        assert_eq!(
            allowlist.find_metric(Some("batches-happy-path"), &gauge(Side::Right)),
            Some(2)
        );
        assert_eq!(
            allowlist.find_metric(Some("batches-happy-path"), &gauge(Side::Left)),
            None
        );
    }

    #[test]
    fn entries_limited_to_a_right_kind_cover_only_its_runs() {
        let raw = r#"{
            "entries": [
                {"scenario": "*", "step": "*", "path": "/status", "right_kind": "praxis", "reason": "praxis"},
                {"scenario": "*", "step": "*", "path": "/status", "reason": "any"}
            ],
            "metrics": [
                {"check": "family_missing_on_left", "family": "praxis_http_requests_total",
                 "right_kind": "praxis", "reason": "praxis"},
                {"check": "family_missing_on_right", "family": "jobs_processed_total",
                 "right_kind": "standalone", "reason": "standalone"}
            ]
        }"#;
        let status = difference("s", "/status", DiffKind::ValueMismatch, json!(1), json!(2));
        let praxis_family = metric(
            MetricCheck::FamilyMissingOnLeft,
            "praxis_http_requests_total",
            &[],
            None,
            None,
            None,
        );
        let worker_family = metric(
            MetricCheck::FamilyMissingOnRight,
            "jobs_processed_total",
            &[],
            None,
            None,
            None,
        );

        let standalone = Allowlist::from_json(raw).unwrap();
        assert_eq!(standalone.right_kind(), RightKind::Standalone);
        assert_eq!(standalone.find("x", &status), Some(1));
        assert_eq!(standalone.find_metric(None, &praxis_family), None);
        assert_eq!(standalone.find_metric(None, &worker_family), Some(1));

        let praxis = Allowlist::from_json(raw)
            .unwrap()
            .for_right_kind(RightKind::Praxis);
        assert_eq!(praxis.find("x", &status), Some(0));
        assert_eq!(praxis.find_metric(None, &praxis_family), Some(0));
        assert_eq!(praxis.find_metric(None, &worker_family), None);

        let bad = r#"{"entries": [{"scenario": "*", "step": "*", "path": "/status", "right_kind": "sidecar", "reason": "r"}]}"#;
        assert!(matches!(
            Allowlist::from_json(bad),
            Err(AllowlistError::Parse(_))
        ));
    }

    #[test]
    fn metric_entries_must_be_specific() {
        let entry = |fields: &str| {
            Allowlist::from_json(&format!(
                r#"{{"entries": [], "metrics": [{{{fields}, "reason": "r"}}]}}"#
            ))
        };
        for (fields, problem) in [
            (
                r#""check": "family_shape", "family": "go_*""#,
                "family must be an exact name",
            ),
            (
                r#""check": "family_shape", "family": "x", "scenario": "files-crud""#,
                "family checks cover the whole run and take no scenario",
            ),
            (
                r#""check": "family_shape", "family": "x", "series": {}"#,
                "family checks take no series",
            ),
            (
                r#""check": "delta", "family": "x""#,
                "series checks name the scenario they cover",
            ),
            (
                r#""check": "delta", "family": "x", "scenario": "*""#,
                "scenario must be an exact name",
            ),
            (
                r#""check": "delta", "family": "x", "scenario": "s", "side": "left""#,
                "only gauge_not_restored takes a side",
            ),
        ] {
            match entry(fields) {
                Err(AllowlistError::InvalidMetricEntry {
                    index: 0,
                    problem: found,
                }) => {
                    assert_eq!(found, problem, "{fields}");
                }
                other => panic!("{fields}: {other:?}"),
            }
        }
        assert!(matches!(
            entry(r#""check": "delta", "family": "x", "scenario": "s", "extra": 1"#),
            Err(AllowlistError::Parse(_))
        ));
        assert!(matches!(
            Allowlist::from_json(
                r#"{"entries": [], "metrics": [{"check": "delta", "family": "x", "scenario": "s", "reason": ""}]}"#
            ),
            Err(AllowlistError::InvalidMetricEntry {
                index: 0,
                problem: "empty reason"
            })
        ));
    }
}
