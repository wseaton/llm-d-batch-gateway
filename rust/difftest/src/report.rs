//! Turning scenario runs into a verdict, a readable report and a JSON report.

use std::io::{self, Write};

use serde::Serialize;
use serde_json::Value;

use crate::allowlist::{AllowEntry, Allowlist, MetricEntry};
use crate::diff::{Difference, diff_observations};
use crate::metrics::{Families, MetricDifference, comparable, compare_families, compare_window};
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

/// A metrics difference covered by an allowlist entry.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AllowedMetricDifference {
    /// The difference.
    #[serde(flatten)]
    pub difference: MetricDifference,
    /// Reason given by the entry.
    pub reason: String,
}

/// Metrics differences of one scenario or of the run, split by the allowlist.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct MetricsVerdict {
    /// Differences not covered by the allowlist.
    pub differences: Vec<MetricDifference>,
    /// Differences covered by the allowlist.
    pub allowed: Vec<AllowedMetricDifference>,
    /// Families the scenario masks.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub masked: Vec<String>,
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
    /// Metrics differences, when compared.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricsVerdict>,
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

/// A metrics allowlist entry that covered nothing it could have.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StaleMetricEntry {
    /// Zero-based index in the `metrics` array of the allowlist file.
    pub index: usize,
    /// The entry.
    pub entry: MetricEntry,
}

/// What the run recorded and how the families compared.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MetricsReport {
    /// Run directory holding the recording.
    pub recording: String,
    /// Recorded endpoints: left, right and shared.
    pub targets: [Vec<String>; 3],
    /// Families both sides export with the same shape.
    pub compared_families: usize,
    /// Family differences over the whole run.
    pub families: MetricsVerdict,
    /// Metrics allowlist entries that covered nothing.
    pub stale_allowlist: Vec<StaleMetricEntry>,
}

/// The metrics side of a run: where it was recorded and what each side
/// exported.
#[derive(Debug, Clone)]
pub struct RunMetrics {
    /// Run directory holding the recording.
    pub recording: String,
    /// Recorded endpoints: left, right and shared.
    pub targets: [Vec<String>; 3],
    /// Families the left side exported.
    pub left: Families,
    /// Families the right side exported.
    pub right: Families,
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
    /// Metrics comparison; absent with `--no-metrics`.
    pub metrics: Option<MetricsReport>,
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

/// Splits `differences` found in `scenario` (or over the run when `None`)
/// by the metrics allowlist, counting the hits of each entry.
fn judge_metrics(
    differences: Vec<MetricDifference>,
    scenario: Option<&str>,
    allowlist: &Allowlist,
    hits: &mut [usize],
) -> MetricsVerdict {
    let mut verdict = MetricsVerdict::default();
    for difference in differences {
        let entry = allowlist
            .find_metric(scenario, &difference)
            .and_then(|index| Some((index, allowlist.metrics().get(index)?)));
        match entry {
            Some((index, entry)) => {
                if let Some(count) = hits.get_mut(index) {
                    *count += 1;
                }
                verdict.allowed.push(AllowedMetricDifference {
                    difference,
                    reason: entry.reason.clone(),
                });
            }
            None => verdict.differences.push(difference),
        }
    }
    verdict
}

/// Diffs every run, applies the allowlist and finds stale entries. With
/// `metrics`, also compares the families of the run and the metric deltas of
/// every scenario; a stale metrics entry fails the run.
pub fn evaluate(
    runs: Vec<ScenarioRun>,
    allowlist: &Allowlist,
    left: &str,
    right: &str,
    metrics: Option<RunMetrics>,
) -> RunReport {
    let mut hits = vec![0_usize; allowlist.entries().len()];
    let mut exercised = vec![false; allowlist.entries().len()];
    let mut metric_hits = vec![0_usize; allowlist.metrics().len()];
    let mut metric_exercised = vec![false; allowlist.metrics().len()];
    let compared = metrics
        .as_ref()
        .map(|metrics| comparable(&metrics.left, &metrics.right))
        .unwrap_or_default();
    let mut scenarios = Vec::with_capacity(runs.len());
    for run in runs {
        let metrics_verdict = run.windows.as_ref().map(|windows| {
            for (flag, entry) in metric_exercised.iter_mut().zip(allowlist.metrics()) {
                *flag |= entry.applies_to(allowlist.right_kind())
                    && entry.scenario.as_deref() == Some(run.name);
            }
            let unmasked = compared
                .iter()
                .filter(|family| !run.masked_metrics.contains(&family.as_str()))
                .cloned()
                .collect();
            let mut verdict = judge_metrics(
                compare_window(&unmasked, &windows.left, &windows.right),
                Some(run.name),
                allowlist,
                &mut metric_hits,
            );
            verdict.masked = run
                .masked_metrics
                .iter()
                .map(|family| (*family).to_owned())
                .collect();
            verdict
        });
        for (flag, entry) in exercised.iter_mut().zip(allowlist.entries()) {
            *flag |= entry.applies_to(allowlist.right_kind()) && entry.scenario.matches(run.name);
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
        let metrics_clean = metrics_verdict
            .as_ref()
            .is_none_or(|verdict| verdict.differences.is_empty());
        let outcome = if left_side.error.is_some() || right_side.error.is_some() {
            Outcome::Error
        } else if differences.is_empty() && metrics_clean {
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
            metrics: metrics_verdict,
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
    let metrics = metrics.map(|metrics| {
        for (flag, entry) in metric_exercised.iter_mut().zip(allowlist.metrics()) {
            *flag |= entry.applies_to(allowlist.right_kind())
                && entry.check.is_family_level()
                && (metrics.left.contains(&entry.family) || metrics.right.contains(&entry.family));
        }
        let families = judge_metrics(
            compare_families(&metrics.left, &metrics.right),
            None,
            allowlist,
            &mut metric_hits,
        );
        let stale_allowlist = allowlist
            .metrics()
            .iter()
            .enumerate()
            .filter(|(index, _)| {
                metric_exercised.get(*index).copied().unwrap_or(false)
                    && metric_hits.get(*index).copied().unwrap_or(0) == 0
            })
            .map(|(index, entry)| StaleMetricEntry {
                index,
                entry: entry.clone(),
            })
            .collect();
        MetricsReport {
            recording: metrics.recording,
            targets: metrics.targets,
            compared_families: compared.len(),
            families,
            stale_allowlist,
        }
    });
    let metrics_passed = metrics.as_ref().is_none_or(|metrics| {
        metrics.families.differences.is_empty() && metrics.stale_allowlist.is_empty()
    });
    RunReport {
        left: left.to_owned(),
        right: right.to_owned(),
        passed: metrics_passed && scenarios.iter().all(|s| s.outcome == Outcome::Pass),
        scenarios,
        stale_allowlist,
        metrics,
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

fn labels_text(difference: &MetricDifference) -> String {
    let labels: Vec<String> = difference
        .series
        .iter()
        .map(|(name, value)| format!("{name}={value:?}"))
        .collect();
    let side = difference
        .side
        .map(|side| format!(" ({})", side.as_str()))
        .unwrap_or_default();
    if labels.is_empty() {
        side
    } else {
        format!("{{{}}}{side}", labels.join(","))
    }
}

fn write_metric_difference(out: &mut impl Write, difference: &MetricDifference) -> io::Result<()> {
    writeln!(
        out,
        "    metrics {} {}{}",
        difference.check.as_str(),
        difference.family,
        labels_text(difference)
    )?;
    writeln!(out, "      left:  {}", compact(difference.left.as_ref()))?;
    writeln!(out, "      right: {}", compact(difference.right.as_ref()))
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
        if let Some(metrics) = &scenario.metrics {
            for difference in &metrics.differences {
                write_metric_difference(out, difference)?;
            }
            if !metrics.allowed.is_empty() {
                writeln!(
                    out,
                    "  {} allowed metrics difference(s)",
                    metrics.allowed.len()
                )?;
            }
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
    let stale_metrics = match &report.metrics {
        Some(metrics) => {
            write_metrics(metrics, out)?;
            metrics.stale_allowlist.len()
        }
        None => {
            writeln!(out, "metrics: not compared (--no-metrics)")?;
            0
        }
    };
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
        report.stale_allowlist.len() + stale_metrics
    )
}

fn write_metrics(metrics: &MetricsReport, out: &mut impl Write) -> io::Result<()> {
    let [left, right, shared] = &metrics.targets;
    writeln!(
        out,
        "metrics: left {left:?}, right {right:?}, shared {shared:?}; {} families compared, {} family difference(s) allowed",
        metrics.compared_families,
        metrics.families.allowed.len()
    )?;
    for difference in &metrics.families.differences {
        write_metric_difference(out, difference)?;
    }
    for stale in &metrics.stale_allowlist {
        writeln!(
            out,
            "STALE metrics allowlist entry {} ({} {}{}): {}",
            stale.index,
            stale.entry.check.as_str(),
            stale.entry.family,
            stale
                .entry
                .scenario
                .as_ref()
                .map(|scenario| format!(" in {scenario}"))
                .unwrap_or_default(),
            stale.entry.reason
        )?;
    }
    writeln!(out, "metrics recording: {}", metrics.recording)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use serde_json::json;

    use crate::allowlist::Allowlist;
    use crate::context::ScenarioError;
    use crate::metrics::{Families, MetricCheck, Sample, SampleValue, Snapshot, Window};
    use crate::report::{Outcome, RunMetrics, evaluate, write_text};
    use crate::runner::{ScenarioRun, SideRun, Windows};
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
            marks: None,
            polls: BTreeMap::new(),
        }
    }

    fn run(name: &'static str, left: SideRun, right: SideRun) -> ScenarioRun {
        ScenarioRun {
            name,
            attempts: 1,
            left,
            right,
            windows: None,
            masked_metrics: &[],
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
            None,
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
            None,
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
            None,
        );
        assert!(!report.passed);
        assert_eq!(report.scenarios[0].outcome, Outcome::Error);
    }

    fn counter(family: &str, labels: &[(&str, &str)], value: f64) -> Sample {
        Sample {
            family: family.to_owned(),
            labels: labels
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
            value: SampleValue::Counter(value),
        }
    }

    fn window(end: &[Sample]) -> Window {
        let mut snapshot = Snapshot::default();
        snapshot.add(end);
        Window {
            start: Snapshot::default(),
            end: snapshot,
        }
    }

    const METRICS_ALLOWLIST: &str = r#"{"entries": [], "metrics": [
        {"check": "family_missing_on_right", "family": "go_goroutines", "reason": "Go runtime"},
        {"check": "family_missing_on_right", "family": "go_threads", "reason": "never exported in this run"},
        {"check": "family_missing_on_left", "family": "batch_gateway_gc_runs_total", "reason": "Rust only"},
        {"check": "delta", "family": "http_requests_total", "scenario": "unknown-routes",
         "series": {"status": "404"}, "left": 1, "right": 0, "reason": "405 keeps the route"},
        {"check": "delta", "family": "http_requests_total", "scenario": "unknown-routes",
         "series": {"status": "500"}, "reason": "stale: nothing failed"},
        {"check": "delta", "family": "http_requests_total", "scenario": "files-crud", "reason": "not run"}
    ]}"#;

    #[test]
    fn metrics_are_judged_per_scenario_and_per_run() {
        let mut left_families = Families::default();
        left_families.add(&[
            counter("http_requests_total", &[("status", "404")], 1.0),
            counter("go_goroutines", &[], 9.0),
            counter("jobs_processed_total", &[], 1.0),
        ]);
        let mut right_families = Families::default();
        right_families.add(&[
            counter("http_requests_total", &[("status", "405")], 1.0),
            counter("batch_gateway_gc_runs_total", &[], 1.0),
        ]);
        let mut scenario = run("unknown-routes", side(404, None), side(404, None));
        scenario.windows = Some(Windows {
            left: window(&[counter("http_requests_total", &[("status", "404")], 1.0)]),
            right: window(&[counter("http_requests_total", &[("status", "405")], 1.0)]),
        });
        let report = evaluate(
            vec![scenario],
            &Allowlist::from_json(METRICS_ALLOWLIST).unwrap(),
            "l",
            "r",
            Some(RunMetrics {
                recording: "runs/x".to_owned(),
                targets: [
                    vec!["go-apiserver".to_owned()],
                    vec!["rust-gateway".to_owned()],
                    Vec::new(),
                ],
                left: left_families,
                right: right_families,
            }),
        );
        assert!(!report.passed);
        let scenario = &report.scenarios[0];
        assert_eq!(scenario.outcome, Outcome::Fail);
        let verdict = scenario.metrics.as_ref().unwrap();
        assert_eq!(verdict.allowed.len(), 1);
        assert_eq!(verdict.differences.len(), 1);
        assert_eq!(verdict.differences[0].series["status"], "405");

        let metrics = report.metrics.as_ref().unwrap();
        assert_eq!(metrics.compared_families, 1);
        assert_eq!(metrics.families.allowed.len(), 2);
        assert_eq!(metrics.families.differences.len(), 1);
        assert_eq!(
            metrics.families.differences[0].family,
            "jobs_processed_total"
        );
        assert_eq!(
            metrics.families.differences[0].check,
            MetricCheck::FamilyMissingOnRight
        );
        let stale: Vec<usize> = metrics.stale_allowlist.iter().map(|s| s.index).collect();
        assert_eq!(
            stale,
            [4],
            "go_threads was never seen and files-crud never ran"
        );

        let mut text = Vec::new();
        write_text(&report, &mut text).unwrap();
        let text = String::from_utf8(text).unwrap();
        for line in [
            "FAIL  unknown-routes",
            "    metrics delta http_requests_total{status=\"405\"}",
            "  1 allowed metrics difference(s)",
            "    metrics family_missing_on_right jobs_processed_total",
            "STALE metrics allowlist entry 4 (delta http_requests_total in unknown-routes): stale: nothing failed",
            "metrics recording: runs/x",
            "0 passed, 1 failed, 0 errored, 1 stale allowlist entries",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
    }

    #[test]
    fn masked_families_are_not_compared_for_their_scenario() {
        let mut families = Families::default();
        families.add(&[counter(
            "model_request_execution_duration_seconds",
            &[],
            1.0,
        )]);
        let scenario = |masked| {
            let mut scenario = run("unknown-routes", side(404, None), side(404, None));
            scenario.masked_metrics = masked;
            scenario.windows = Some(Windows {
                left: window(&[counter(
                    "model_request_execution_duration_seconds",
                    &[],
                    40.0,
                )]),
                right: window(&[counter(
                    "model_request_execution_duration_seconds",
                    &[],
                    0.0,
                )]),
            });
            scenario
        };
        let metrics = || RunMetrics {
            recording: "runs/x".to_owned(),
            targets: [Vec::new(), Vec::new(), Vec::new()],
            left: families.clone(),
            right: families.clone(),
        };
        let masked = evaluate(
            vec![scenario(&["model_request_execution_duration_seconds"])],
            &Allowlist::empty(),
            "l",
            "r",
            Some(metrics()),
        );
        assert!(masked.passed);
        assert_eq!(
            masked.scenarios[0].metrics.as_ref().unwrap().masked,
            ["model_request_execution_duration_seconds"]
        );
        let unmasked = evaluate(
            vec![scenario(&[])],
            &Allowlist::empty(),
            "l",
            "r",
            Some(metrics()),
        );
        assert!(!unmasked.passed);
    }

    #[test]
    fn no_metrics_is_reported() {
        let report = evaluate(
            vec![run("unknown-routes", side(404, None), side(404, None))],
            &Allowlist::from_json(METRICS_ALLOWLIST).unwrap(),
            "l",
            "r",
            None,
        );
        assert!(
            report.passed,
            "metrics entries are not stale when metrics were not compared"
        );
        let mut text = Vec::new();
        write_text(&report, &mut text).unwrap();
        assert!(
            String::from_utf8(text)
                .unwrap()
                .contains("metrics: not compared (--no-metrics)")
        );
    }
}
