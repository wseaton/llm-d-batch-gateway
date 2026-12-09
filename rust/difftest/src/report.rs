//! Turning scenario runs into a verdict, a readable report and a JSON report.

use std::io::{self, Write};

use serde::Serialize;
use serde_json::Value;

use crate::allowlist::{AllowEntry, Allowlist};
use crate::diff::{Difference, diff_observations};
use crate::normalize::normalize;
use crate::runner::{ScenarioRun, SideRun};
use crate::transcript::{Observation, Step};

/// Verdict for one scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// No differences outside the allowlist and no side errors.
    Pass,
    /// Differences outside the allowlist.
    Fail,
    /// A side stopped with an error.
    Error,
}

impl Outcome {
    fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
            Self::Error => "ERROR",
        }
    }
}

/// A difference covered by an allowlist entry.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AllowedDifference {
    /// The difference.
    #[serde(flatten)]
    pub difference: Difference,
    /// Reason given by the entry.
    pub reason: String,
}

/// Raw and normalized transcript of one side.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SideReport {
    /// Error that stopped this side.
    pub error: Option<String>,
    /// Wall time in seconds.
    pub elapsed_secs: f64,
    /// Steps as recorded.
    pub raw: Vec<Step>,
    /// Steps after normalization.
    pub normalized: Vec<Observation>,
}

/// Everything known about one scenario.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ScenarioReport {
    /// Scenario name.
    pub name: String,
    /// Verdict.
    pub outcome: Outcome,
    /// Attempts used.
    pub attempts: u32,
    /// Differences not covered by the allowlist.
    pub differences: Vec<Difference>,
    /// Differences covered by the allowlist.
    pub allowed: Vec<AllowedDifference>,
    /// Left side.
    pub left: SideReport,
    /// Right side.
    pub right: SideReport,
}

/// An allowlist entry that covered nothing in a scenario that ran.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StaleEntry {
    /// Zero-based index in the allowlist file.
    pub index: usize,
    /// The entry.
    pub entry: AllowEntry,
}

/// The whole run.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RunReport {
    /// Left base URL.
    pub left: String,
    /// Right base URL.
    pub right: String,
    /// Whether every scenario passed.
    pub passed: bool,
    /// Per-scenario results.
    pub scenarios: Vec<ScenarioReport>,
    /// Allowlist entries that never matched.
    pub stale_allowlist: Vec<StaleEntry>,
}

fn side_report(run: SideRun) -> SideReport {
    let normalized = normalize(&run.steps);
    SideReport {
        error: run.error.map(|error| error.to_string()),
        elapsed_secs: run.elapsed.as_secs_f64(),
        raw: run.steps,
        normalized,
    }
}

/// Diffs every run, applies the allowlist and finds stale entries.
pub fn evaluate(
    runs: Vec<ScenarioRun>,
    allowlist: &Allowlist,
    left: &str,
    right: &str,
) -> RunReport {
    let mut hits = vec![0_usize; allowlist.entries().len()];
    let mut exercised = vec![false; allowlist.entries().len()];
    let mut scenarios = Vec::with_capacity(runs.len());
    for run in runs {
        for (flag, entry) in exercised.iter_mut().zip(allowlist.entries()) {
            *flag |= entry.scenario.matches(run.name);
        }
        let left_side = side_report(run.left);
        let right_side = side_report(run.right);
        let mut differences = Vec::new();
        let mut allowed = Vec::new();
        for difference in diff_observations(&left_side.normalized, &right_side.normalized) {
            let entry = allowlist
                .find(run.name, &difference)
                .and_then(|index| Some((index, allowlist.entries().get(index)?)));
            match entry {
                Some((index, entry)) => {
                    if let Some(count) = hits.get_mut(index) {
                        *count += 1;
                    }
                    allowed.push(AllowedDifference {
                        difference,
                        reason: entry.reason.clone(),
                    });
                }
                None => differences.push(difference),
            }
        }
        let outcome = if left_side.error.is_some() || right_side.error.is_some() {
            Outcome::Error
        } else if differences.is_empty() {
            Outcome::Pass
        } else {
            Outcome::Fail
        };
        scenarios.push(ScenarioReport {
            name: run.name.to_owned(),
            outcome,
            attempts: run.attempts,
            differences,
            allowed,
            left: left_side,
            right: right_side,
        });
    }
    let stale_allowlist = allowlist
        .entries()
        .iter()
        .enumerate()
        .filter(|(index, _)| {
            exercised.get(*index).copied().unwrap_or(false)
                && hits.get(*index).copied().unwrap_or(0) == 0
        })
        .map(|(index, entry)| StaleEntry {
            index,
            entry: entry.clone(),
        })
        .collect();
    RunReport {
        left: left.to_owned(),
        right: right.to_owned(),
        passed: scenarios.iter().all(|s| s.outcome == Outcome::Pass),
        scenarios,
        stale_allowlist,
    }
}

fn compact(value: Option<&Value>) -> String {
    const LIMIT: usize = 160;
    let Some(value) = value else {
        return "<absent>".to_owned();
    };
    let text = serde_json::to_string(value).unwrap_or_default();
    if text.chars().count() > LIMIT {
        let truncated: String = text.chars().take(LIMIT).collect();
        format!("{truncated}...")
    } else {
        text
    }
}

fn write_difference(out: &mut impl Write, difference: &Difference) -> io::Result<()> {
    let pointer = if difference.pointer.is_empty() {
        "<step>"
    } else {
        difference.pointer.as_str()
    };
    writeln!(
        out,
        "    {} {} {}",
        difference.step,
        pointer,
        difference.kind.as_str()
    )?;
    writeln!(out, "      left:  {}", compact(difference.left.as_ref()))?;
    writeln!(out, "      right: {}", compact(difference.right.as_ref()))
}

/// Writes the readable report.
///
/// # Errors
///
/// Returns the I/O error from `out`.
pub fn write_text(report: &RunReport, out: &mut impl Write) -> io::Result<()> {
    writeln!(
        out,
        "difftest: left {} vs right {}",
        report.left, report.right
    )?;
    for scenario in &report.scenarios {
        let retries = if scenario.attempts > 1 {
            format!(", {} attempts", scenario.attempts)
        } else {
            String::new()
        };
        writeln!(
            out,
            "{:<5} {} (left {:.1}s, right {:.1}s{retries})",
            scenario.outcome.label(),
            scenario.name,
            scenario.left.elapsed_secs,
            scenario.right.elapsed_secs,
        )?;
        for (side, report) in [("left", &scenario.left), ("right", &scenario.right)] {
            if let Some(error) = &report.error {
                writeln!(out, "  {side} stopped: {error}")?;
            }
        }
        for difference in &scenario.differences {
            write_difference(out, difference)?;
        }
        if !scenario.allowed.is_empty() {
            writeln!(out, "  {} allowed difference(s)", scenario.allowed.len())?;
        }
    }
    for stale in &report.stale_allowlist {
        writeln!(
            out,
            "STALE allowlist entry {} ({} / {} / {}): {}",
            stale.index,
            String::from(stale.entry.scenario.clone()),
            String::from(stale.entry.step.clone()),
            stale.entry.path,
            stale.entry.reason
        )?;
    }
    let count = |outcome: Outcome| {
        report
            .scenarios
            .iter()
            .filter(|s| s.outcome == outcome)
            .count()
    };
    writeln!(
        out,
        "{} passed, {} failed, {} errored, {} stale allowlist entries",
        count(Outcome::Pass),
        count(Outcome::Fail),
        count(Outcome::Error),
        report.stale_allowlist.len()
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use crate::allowlist::Allowlist;
    use crate::context::ScenarioError;
    use crate::report::{Outcome, evaluate, write_text};
    use crate::runner::{ScenarioRun, SideRun};
    use crate::transcript::{Semantics, Step};

    fn side(status: u16, error: Option<ScenarioError>) -> SideRun {
        SideRun {
            steps: vec![Step {
                name: "put-files".to_owned(),
                value: json!({"status": status, "headers": {}, "body": {}}),
                semantics: Semantics::default(),
            }],
            error,
            elapsed: Duration::from_millis(5),
        }
    }

    fn run(name: &'static str, left: SideRun, right: SideRun) -> ScenarioRun {
        ScenarioRun {
            name,
            attempts: 1,
            left,
            right,
        }
    }

    const ALLOWLIST: &str = r#"{"entries": [
        {"scenario": "unknown-routes", "step": "put-files", "path": "/status", "left": 404, "right": 405, "reason": "wrong method"},
        {"scenario": "unknown-routes", "step": "*", "path": "/body/never", "reason": "never matches"},
        {"scenario": "other", "step": "*", "path": "/status", "reason": "not exercised"}
    ]}"#;

    #[test]
    fn allowlisted_difference_passes_and_unused_entries_are_stale() {
        let allowlist = Allowlist::from_json(ALLOWLIST).unwrap();
        let report = evaluate(
            vec![run("unknown-routes", side(404, None), side(405, None))],
            &allowlist,
            "l",
            "r",
        );
        assert!(report.passed);
        assert_eq!(report.scenarios[0].outcome, Outcome::Pass);
        assert_eq!(report.scenarios[0].allowed.len(), 1);
        let stale: Vec<usize> = report.stale_allowlist.iter().map(|s| s.index).collect();
        assert_eq!(stale, vec![1]);
    }

    #[test]
    fn uncovered_difference_fails() {
        let report = evaluate(
            vec![run("unknown-routes", side(404, None), side(500, None))],
            &Allowlist::from_json(ALLOWLIST).unwrap(),
            "l",
            "r",
        );
        assert!(!report.passed);
        assert_eq!(report.scenarios[0].outcome, Outcome::Fail);
        let mut text = Vec::new();
        write_text(&report, &mut text).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(text.contains("FAIL  unknown-routes"), "{text}");
        assert!(text.contains("put-files /status value_mismatch"), "{text}");
    }

    #[test]
    fn side_error_is_an_error_even_without_differences() {
        let report = evaluate(
            vec![run(
                "unknown-routes",
                side(404, None),
                side(404, Some(ScenarioError::Precondition("late".to_owned()))),
            )],
            &Allowlist::empty(),
            "l",
            "r",
        );
        assert!(!report.passed);
        assert_eq!(report.scenarios[0].outcome, Outcome::Error);
    }
}
