//! Runs scenarios against both gateways concurrently, with retries for unmet preconditions.

use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::stream;

use crate::client::GatewayClient;
use crate::context::{PollSettings, ScenarioError, SideCtx, Tenants};
use crate::scenario::Scenario;
use crate::transcript::Step;

/// Side of the comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    /// The reference gateway.
    Left,
    /// The gateway under test.
    Right,
}

impl Side {
    /// Lowercase name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Right => "right",
        }
    }
}

/// One gateway and how to address its tenants.
#[derive(Debug, Clone)]
pub struct Target {
    /// Which side this is.
    pub side: Side,
    /// HTTP client for the gateway.
    pub client: GatewayClient,
    /// Prefix of every tenant value sent to this gateway.
    pub tenant_prefix: String,
}

/// Settings shared by every scenario of a run.
#[derive(Debug, Clone)]
pub struct RunSettings {
    /// Unique id of this run, part of every tenant value.
    pub run_id: String,
    /// Polling for batch state changes.
    pub poll: PollSettings,
    /// Attempts per scenario when a precondition is not met.
    pub attempts: u32,
    /// Scenarios run concurrently.
    pub jobs: usize,
}

/// The result of one scenario on one side.
#[derive(Debug)]
pub struct SideRun {
    /// Recorded steps.
    pub steps: Vec<Step>,
    /// Error that stopped the scenario on this side.
    pub error: Option<ScenarioError>,
    /// Wall time on this side.
    pub elapsed: Duration,
}

impl SideRun {
    fn precondition_failed(&self) -> bool {
        matches!(self.error, Some(ScenarioError::Precondition(_)))
    }
}

/// The result of one scenario on both sides.
#[derive(Debug)]
pub struct ScenarioRun {
    /// Scenario name.
    pub name: &'static str,
    /// Attempts used.
    pub attempts: u32,
    /// Left side.
    pub left: SideRun,
    /// Right side.
    pub right: SideRun,
}

fn tenants(target: &Target, settings: &RunSettings, scenario: &str, attempt: u32) -> Tenants {
    let primary = format!(
        "{}-{}-{scenario}-{attempt}",
        target.tenant_prefix, settings.run_id
    );
    Tenants {
        secondary: format!("{primary}-other"),
        primary,
    }
}

async fn run_side(
    scenario: &dyn Scenario,
    target: &Target,
    settings: &RunSettings,
    attempt: u32,
) -> SideRun {
    let started = Instant::now();
    let mut ctx = SideCtx::new(
        target.client.clone(),
        tenants(target, settings, scenario.name(), attempt),
        settings.poll,
    );
    let result = scenario.run(&mut ctx).await;
    if let Err(error) = &result {
        tracing::warn!(scenario = scenario.name(), side = target.side.as_str(), attempt, %error, "scenario stopped");
    }
    SideRun {
        steps: ctx.into_steps(),
        error: result.err(),
        elapsed: started.elapsed(),
    }
}

async fn run_scenario(
    scenario: &dyn Scenario,
    left: &Target,
    right: &Target,
    settings: &RunSettings,
) -> ScenarioRun {
    let mut attempt = 1;
    loop {
        tracing::info!(scenario = scenario.name(), attempt, "running");
        let (left_run, right_run) = tokio::join!(
            run_side(scenario, left, settings, attempt),
            run_side(scenario, right, settings, attempt)
        );
        let retry = left_run.precondition_failed() || right_run.precondition_failed();
        if !retry || attempt >= settings.attempts {
            return ScenarioRun {
                name: scenario.name(),
                attempts: attempt,
                left: left_run,
                right: right_run,
            };
        }
        attempt += 1;
    }
}

/// Runs `scenarios` against both targets, returning results in input order.
pub async fn run_all(
    scenarios: &[Box<dyn Scenario>],
    left: &Target,
    right: &Target,
    settings: &RunSettings,
) -> Vec<ScenarioRun> {
    let mut runs: Vec<(usize, ScenarioRun)> = stream::iter(scenarios.iter().enumerate())
        .map(|(index, scenario)| async move {
            (
                index,
                run_scenario(scenario.as_ref(), left, right, settings).await,
            )
        })
        .buffer_unordered(settings.jobs.max(1))
        .collect()
        .await;
    runs.sort_by_key(|(index, _)| *index);
    runs.into_iter().map(|(_, run)| run).collect()
}
