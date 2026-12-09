//! Differential test runner comparing the Go and Rust batch gateways.
//!
//! Runs the same scripted API sessions against a left (reference) and right gateway with fresh
//! tenants, normalizes ids and timestamps, diffs the transcripts, and fails on any difference
//! the allowlist does not cover.

mod allowlist;
mod client;
mod context;
mod diff;
mod normalize;
mod pointer;
mod report;
mod runner;
mod scenario;
mod transcript;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;

use crate::allowlist::Allowlist;
use crate::client::GatewayClient;
use crate::context::PollSettings;
use crate::runner::{RunSettings, Side, Target};

const DEFAULT_ALLOWLIST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/allowlist.json");
const DEFAULT_REPORT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../target/difftest/report.json"
);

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
}

fn run_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis())
        .unwrap_or_default();
    format!("{millis:x}")
}

fn write_json_report(path: &Path, report: &report::RunReport) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let json = serde_json::to_vec_pretty(report).context("encode JSON report")?;
    std::fs::write(path, json).with_context(|| format!("write {}", path.display()))
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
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
    };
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

    let runs = runner::run_all(&selected, &left, &right, &settings).await;
    let report = report::evaluate(
        runs,
        &allowlist,
        left.client.base_url(),
        right.client.base_url(),
    );
    report::write_text(&report, &mut stdout)?;
    write_json_report(&cli.report_json, &report)?;
    writeln!(stdout, "JSON report: {}", cli.report_json.display())?;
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
