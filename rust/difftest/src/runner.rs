//! Runs scenarios against both gateways concurrently, with retries for unmet preconditions.
//! When metrics are compared, scenarios run one at a time so each one's metric deltas are its
//! own, and every attempt on each side is bracketed by markers in the recording.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures::StreamExt;
use futures::stream;
use serde::{Deserialize, Serialize};

use crate::client::GatewayClient;
use crate::context::{PollSettings, ScenarioError, SideCtx, Tenants};
use crate::metrics::Window;
use crate::recording::{Marker, Phase, Recording, RecordingError};
use crate::scenario::Scenario;
use crate::transcript::Step;

/// Side of the comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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
    /// Markers before and after this attempt, when recording.
    pub marks: Option<(Marker, Marker)>,
    /// Unrecorded batch polls of every attempt, by response status.
    pub polls: BTreeMap<u16, u64>,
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
    /// Metrics of each side before and after the scenario, when compared.
    pub windows: Option<Windows>,
    /// Families whose deltas depend on timing in this scenario.
    pub masked_metrics: &'static [&'static str],
}

/// Metrics of both sides before and after one scenario.
#[derive(Debug)]
pub struct Windows {
    /// Left side.
    pub left: Window,
    /// Right side.
    pub right: Window,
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
    recording: Option<&Recording>,
) -> Result<SideRun, RecordingError> {
    let side = target.side.as_str();
    let start = match recording {
        Some(recording) => Some(recording.mark(scenario.name(), side, Phase::Start).await?),
        None => None,
    };
    let started = Instant::now();
    let mut ctx = SideCtx::new(
        target.client.clone(),
        tenants(target, settings, scenario.name(), attempt),
        settings.poll,
    );
    let result = scenario.run(&mut ctx).await;
    let elapsed = started.elapsed();
    if let Err(error) = &result {
        tracing::warn!(scenario = scenario.name(), side, attempt, %error, "scenario stopped");
    }
    let marks = match (recording, start) {
        (Some(recording), Some(start)) => Some((
            start,
            recording.mark(scenario.name(), side, Phase::End).await?,
        )),
        _ => None,
    };
    let polls = ctx.polls().clone();
    Ok(SideRun {
        steps: ctx.into_steps(),
        error: result.err(),
        elapsed,
        marks,
        polls,
    })
}

async fn run_scenario(
    scenario: &dyn Scenario,
    left: &Target,
    right: &Target,
    settings: &RunSettings,
    recording: Option<&Recording>,
) -> Result<ScenarioRun, RecordingError> {
    let mut attempt = 1;
    let mut first_starts = None;
    let mut left_polls = BTreeMap::new();
    let mut right_polls = BTreeMap::new();
    loop {
        tracing::info!(scenario = scenario.name(), attempt, "running");
        let (left_run, right_run) = tokio::join!(
            run_side(scenario, left, settings, attempt, recording),
            run_side(scenario, right, settings, attempt, recording)
        );
        let (mut left_run, mut right_run) = (left_run?, right_run?);
        for (run, total) in [(&left_run, &mut left_polls), (&right_run, &mut right_polls)] {
            for (status, count) in &run.polls {
                *total.entry(*status).or_default() += count;
            }
        }
        let starts = (
            left_run.marks.as_ref().map(|(start, _)| start.clone()),
            right_run.marks.as_ref().map(|(start, _)| start.clone()),
        );
        let first_starts = first_starts.get_or_insert(starts);
        let retry = left_run.precondition_failed() || right_run.precondition_failed();
        if !retry || attempt >= settings.attempts {
            for (run, first, polls) in [
                (&mut left_run, first_starts.0.take(), left_polls),
                (&mut right_run, first_starts.1.take(), right_polls),
            ] {
                if let (Some((start, _)), Some(first)) = (run.marks.as_mut(), first) {
                    *start = first;
                }
                run.polls = polls;
            }
            return Ok(ScenarioRun {
                name: scenario.name(),
                attempts: attempt,
                left: left_run,
                right: right_run,
                windows: None,
                masked_metrics: scenario.masked_metrics(),
            });
        }
        attempt += 1;
    }
}

/// Runs `scenarios` against both targets, `settings.jobs` at a time, returning results in input
/// order.
///
/// # Errors
///
/// Never fails: only recording markers can, and this run records none.
pub async fn run_all(
    scenarios: &[Box<dyn Scenario>],
    left: &Target,
    right: &Target,
    settings: &RunSettings,
) -> Result<Vec<ScenarioRun>, RecordingError> {
    let mut runs: Vec<(usize, Result<ScenarioRun, RecordingError>)> =
        stream::iter(scenarios.iter().enumerate())
            .map(|(index, scenario)| async move {
                (
                    index,
                    run_scenario(scenario.as_ref(), left, right, settings, None).await,
                )
            })
            .buffer_unordered(settings.jobs.max(1))
            .collect()
            .await;
    runs.sort_by_key(|(index, _)| *index);
    runs.into_iter().map(|(_, run)| run).collect()
}

/// Runs `scenarios` one at a time against both targets, taking each side's
/// metrics before and after every scenario from `recording`.
///
/// # Errors
///
/// Returns [`RecordingError`] when a marker or scrape is not recorded.
pub async fn run_recorded(
    scenarios: &[Box<dyn Scenario>],
    left: &Target,
    right: &Target,
    settings: &RunSettings,
    recording: &mut Recording,
) -> Result<Vec<ScenarioRun>, RecordingError> {
    let mut runs = Vec::with_capacity(scenarios.len());
    for scenario in scenarios {
        let mut run =
            run_scenario(scenario.as_ref(), left, right, settings, Some(recording)).await?;
        let mut windows = Windows {
            left: Window::default(),
            right: Window::default(),
        };
        for (side, side_run, window) in [
            (Side::Left, &run.left, &mut windows.left),
            (Side::Right, &run.right, &mut windows.right),
        ] {
            if let Some((start, end)) = &side_run.marks {
                *window = recording.window(side, start, end).await?;
                for (status, count) in &side_run.polls {
                    window.end.discount_poll(*status, *count);
                }
            }
        }
        run.windows = Some(windows);
        runs.push(run);
    }
    Ok(runs)
}
