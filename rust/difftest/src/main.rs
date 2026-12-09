//! Differential test runner comparing the Go and Rust batch gateways.
//!
//! Runs the same scripted API sessions against a left (reference) and right gateway with fresh
//! tenants, normalizes ids and timestamps, diffs the transcripts and the metrics Vector recorded
//! around each scenario, and fails on any difference the allowlist does not cover.

mod allowlist;
mod client;
mod clock;
mod context;
mod diff;
mod metrics;
mod normalize;
mod pointer;
mod recording;
mod report;
mod runner;
mod scenario;
mod transcript;

use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;

use crate::allowlist::{Allowlist, RightKind};
use crate::client::GatewayClient;
use crate::clock::Nanos;
use crate::context::PollSettings;
use crate::recording::{Recording, RecordingSettings};
use crate::report::RunMetrics;
use crate::runner::{RunSettings, Side, Target};

const DEFAULT_ALLOWLIST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/allowlist.json");
const DEFAULT_REPORT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../target/difftest/report.json"
);
const DEFAULT_RECORDINGS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../target/difftest/vector");
const DEFAULT_RUNS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../target/difftest/runs");

/// Command line.
#[derive(Debug, Parser)]
#[command(about = "Diff the Go and Rust batch gateways over scripted API sessions")]
struct Cli {
    /// Base URL of the reference gateway.
    #[arg(long, env = "DIFFTEST_LEFT", default_value = "http://127.0.0.1:18080")]
    left: String,
    /// Base URL of the gateway under test.
    #[arg(long, env = "DIFFTEST_RIGHT", default_value = "http://127.0.0.1:18180")]
    right: String,
    /// Kind of the gateway under test; allowlist entries limited to another
    /// kind are ignored.
    #[arg(long, env = "DIFFTEST_RIGHT_KIND", value_enum, default_value_t = RightKind::Standalone)]
    right_kind: RightKind,
    /// Tenant header sent to the left gateway.
    #[arg(long, default_value = "X-MaaS-Username")]
    left_tenant_header: String,
    /// Tenant header sent to the right gateway.
    #[arg(long, default_value = "X-MaaS-Username")]
    right_tenant_header: String,
    /// Prefix of tenant values sent to the left gateway.
    #[arg(long, default_value = "difftest-left")]
    left_tenant_prefix: String,
    /// Prefix of tenant values sent to the right gateway.
    #[arg(long, default_value = "difftest-right")]
    right_tenant_prefix: String,
    /// Run only these scenarios (repeatable).
    #[arg(long = "scenario", short = 's')]
    scenarios: Vec<String>,
    /// List scenarios and exit.
    #[arg(long)]
    list: bool,
    /// Allowlist file.
    #[arg(long, default_value = DEFAULT_ALLOWLIST)]
    allowlist: PathBuf,
    /// Use an empty allowlist.
    #[arg(long, conflicts_with = "allowlist")]
    no_allowlist: bool,
    /// Where to write the JSON report.
    #[arg(long, default_value = DEFAULT_REPORT)]
    report_json: PathBuf,
    /// Longest wait for one batch state change, in seconds.
    #[arg(long, default_value_t = 120)]
    batch_timeout_secs: u64,
    /// Delay between batch polls, in milliseconds.
    #[arg(long, default_value_t = 250)]
    poll_interval_ms: u64,
    /// Attempts per scenario when a timing precondition is not met.
    #[arg(long, default_value_t = 3)]
    attempts: u32,
    /// Scenarios run concurrently.
    #[arg(long, default_value_t = 4)]
    jobs: usize,
    /// Per-request HTTP timeout, in seconds.
    #[arg(long, default_value_t = 30)]
    request_timeout_secs: u64,
    /// Skip the metrics comparison (and let scenarios run concurrently).
    #[arg(long)]
    no_metrics: bool,
    /// Directory Vector records metrics and markers into.
    #[arg(long, env = "DIFFTEST_RECORDINGS_DIR", default_value = DEFAULT_RECORDINGS)]
    recordings: PathBuf,
    /// Where each run's directory (recording slice, markers, report) goes.
    #[arg(long, default_value = DEFAULT_RUNS)]
    runs_dir: PathBuf,
    /// Vector endpoint accepting scenario markers.
    #[arg(
        long,
        env = "DIFFTEST_MARKER_URL",
        default_value = "http://127.0.0.1:18686/markers"
    )]
    marker_url: String,
    /// Time after a scenario's last request before its end sample is taken, in milliseconds.
    #[arg(long, default_value_t = 2500)]
    metrics_settle_ms: u64,
    /// Longest wait for Vector to record a marker or scrape, in seconds.
    #[arg(long, default_value_t = 30)]
    metrics_timeout_secs: u64,
}

fn run_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    format!("{millis:x}")
}

/// `path` with `.` and `..` components resolved lexically, so reports name
/// `rust/target/...` rather than `rust/difftest/../target/...`.
fn lexical(path: &Path) -> PathBuf {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir if resolved.file_name().is_some() => {
                resolved.pop();
            }
            other => resolved.push(other),
        }
    }
    resolved
}

fn write_json_report(path: &Path, report: &report::RunReport) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let json = serde_json::to_vec_pretty(report).context("encode JSON report")?;
    std::fs::write(path, json).with_context(|| format!("write {}", path.display()))
}

async fn run(mut cli: Cli) -> anyhow::Result<ExitCode> {
    for path in [&mut cli.report_json, &mut cli.recordings, &mut cli.runs_dir] {
        *path = lexical(path);
    }
    let mut stdout = std::io::stdout().lock();
    let all = scenario::all();
    if cli.list {
        for scenario in &all {
            writeln!(stdout, "{:<28} {}", scenario.name(), scenario.summary())?;
        }
        return Ok(ExitCode::SUCCESS);
    }
    let unknown: Vec<&String> = cli
        .scenarios
        .iter()
        .filter(|name| !all.iter().any(|s| s.name() == name.as_str()))
        .collect();
    if !unknown.is_empty() {
        writeln!(stdout, "unknown scenario(s): {unknown:?}; see --list")?;
        return Ok(ExitCode::from(2));
    }
    let selected: Vec<Box<dyn scenario::Scenario>> = all
        .into_iter()
        .filter(|s| cli.scenarios.is_empty() || cli.scenarios.iter().any(|name| name == s.name()))
        .collect();

    let allowlist = if cli.no_allowlist {
        Allowlist::empty()
    } else {
        Allowlist::load(&cli.allowlist)?
    }
    .for_right_kind(cli.right_kind);
    let request_timeout = Duration::from_secs(cli.request_timeout_secs);
    let left = Target {
        side: Side::Left,
        client: GatewayClient::new(&cli.left, &cli.left_tenant_header, request_timeout)?,
        tenant_prefix: cli.left_tenant_prefix.clone(),
    };
    let right = Target {
        side: Side::Right,
        client: GatewayClient::new(&cli.right, &cli.right_tenant_header, request_timeout)?,
        tenant_prefix: cli.right_tenant_prefix.clone(),
    };
    let started = Nanos::now();
    let settings = RunSettings {
        run_id: run_id(),
        poll: PollSettings {
            interval: Duration::from_millis(cli.poll_interval_ms),
            timeout: Duration::from_secs(cli.batch_timeout_secs),
        },
        attempts: cli.attempts.max(1),
        jobs: cli.jobs,
    };
    tracing::info!(run_id = %settings.run_id, left = %cli.left, right = %cli.right, scenarios = selected.len(), "starting");
    let run_dir = cli
        .runs_dir
        .join(format!("{}-{}", started.compact(), settings.run_id));

    let (runs, metrics) = if cli.no_metrics {
        (
            runner::run_all(&selected, &left, &right, &settings).await?,
            None,
        )
    } else {
        writeln!(
            stdout,
            "metrics: comparing; scenarios run one at a time (--jobs ignored)"
        )?;
        let mut recording = Recording::open(
            RecordingSettings {
                dir: cli.recordings.clone(),
                marker_url: cli.marker_url.clone(),
                settle: Duration::from_millis(cli.metrics_settle_ms),
                timeout: Duration::from_secs(cli.metrics_timeout_secs),
            },
            &settings.run_id,
        )
        .await?;
        let runs =
            runner::run_recorded(&selected, &left, &right, &settings, &mut recording).await?;
        let metrics = RunMetrics {
            recording: run_dir.display().to_string(),
            targets: recording.targets(),
            left: recording.families(Side::Left),
            right: recording.families(Side::Right),
        };
        recording.finish(&run_dir).await?;
        (runs, Some(metrics))
    };
    let report = report::evaluate(
        runs,
        &allowlist,
        left.client.base_url(),
        right.client.base_url(),
        metrics,
    );
    report::write_text(&report, &mut stdout)?;
    write_json_report(&cli.report_json, &report)?;
    write_json_report(&run_dir.join("report.json"), &report)?;
    writeln!(stdout, "JSON report: {}", cli.report_json.display())?;
    writeln!(stdout, "run directory: {}", run_dir.display())?;
    Ok(if report.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<ExitCode> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();
    run(Cli::parse()).await
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::lexical;

    #[test]
    fn paths_resolve_lexically() {
        assert_eq!(
            lexical(Path::new("/a/rust/difftest/../target/./difftest")),
            Path::new("/a/rust/target/difftest")
        );
        assert_eq!(lexical(Path::new("../x/../y")), Path::new("../y"));
    }
}
