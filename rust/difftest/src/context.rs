//! The per-side context a scenario runs in: client, tenants, polling and the transcript.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::client::{Call, Exchange, GatewayClient, Tenant};
use crate::pointer::{PointerError, PointerPattern};
use crate::transcript::{Semantics, Step};

/// Errors that stop a scenario on one side.
#[derive(Debug, thiserror::Error)]
pub enum ScenarioError {
    /// The HTTP request failed before a response was read.
    #[error("{call}: {source}")]
    Http {
        /// `METHOD /path` of the call.
        call: String,
        /// Underlying error.
        source: reqwest::Error,
    },
    /// A step name was recorded twice.
    #[error("step {0:?} is recorded twice")]
    DuplicateStep(String),
    /// A recording used an invalid pointer.
    #[error("invalid comparison pointer: {0}")]
    Pointer(#[from] PointerError),
    /// A response lacked a value the scenario needs to continue.
    #[error("{step}: response has no {what}")]
    Missing {
        /// Step or call that lacked the value.
        step: String,
        /// What was expected.
        what: String,
    },
    /// The scenario could not establish its starting state; the runner retries it.
    #[error("precondition not met: {0}")]
    Precondition(String),
    /// A batch did not reach the awaited state in time.
    #[error(
        "timed out after {waited_secs}s waiting for batch {batch} to reach {target} (last status {last_status})"
    )]
    Timeout {
        /// Raw batch id.
        batch: String,
        /// Awaited states.
        target: String,
        /// Seconds waited.
        waited_secs: u64,
        /// Last observed status.
        last_status: String,
    },
}

/// Polling settings for batch state changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollSettings {
    /// Delay between polls.
    pub interval: Duration,
    /// Longest wait for one state change.
    pub timeout: Duration,
}

/// The tenant values one side uses for one scenario attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tenants {
    /// Value sent for [`Tenant::Primary`].
    pub primary: String,
    /// Value sent for [`Tenant::Secondary`].
    pub secondary: String,
}

/// Everything a scenario needs to run against one gateway.
#[derive(Debug)]
pub struct SideCtx {
    client: GatewayClient,
    tenants: Tenants,
    poll: PollSettings,
    steps: Vec<Step>,
    calls: u64,
    polls: BTreeMap<u16, u64>,
}

impl SideCtx {
    /// A fresh context with an empty transcript.
    pub fn new(client: GatewayClient, tenants: Tenants, poll: PollSettings) -> Self {
        Self {
            client,
            tenants,
            poll,
            steps: Vec::new(),
            calls: 0,
            polls: BTreeMap::new(),
        }
    }

    /// Unrecorded `GET /v1/batches/{batch_id}` requests made while waiting
    /// for a batch, by response status.
    pub fn polls(&self) -> &BTreeMap<u16, u64> {
        &self.polls
    }

    /// The recorded steps so far.
    pub fn into_steps(self) -> Vec<Step> {
        self.steps
    }

    fn tenant_value(&self, tenant: Tenant) -> &str {
        match tenant {
            Tenant::Primary => &self.tenants.primary,
            Tenant::Secondary => &self.tenants.secondary,
        }
    }

    /// Executes `call`, recording it when the call asks to be recorded.
    ///
    /// # Errors
    ///
    /// Returns [`ScenarioError`] when the request fails or the recording is invalid.
    pub async fn send(&mut self, call: Call) -> Result<Exchange, ScenarioError> {
        self.calls += 1;
        let request_id = format!("difftest-{}", self.calls);
        let exchange = self
            .client
            .execute(&call, self.tenant_value(call.tenant), &request_id)
            .await
            .map_err(|source| ScenarioError::Http {
                call: call.describe(),
                source,
            })?;
        if let Some(record) = &call.record {
            let semantics = semantics(&record.unordered, &record.masked)?;
            self.push(&record.step, exchange.to_value(), semantics)?;
        }
        Ok(exchange)
    }

    /// Records a derived observation.
    ///
    /// # Errors
    ///
    /// Returns [`ScenarioError`] when the step name is taken or a pointer is invalid.
    pub fn observe(
        &mut self,
        step: &str,
        value: Value,
        unordered: &[&str],
        masked: &[&str],
    ) -> Result<(), ScenarioError> {
        let unordered: Vec<String> = unordered.iter().map(|p| (*p).to_owned()).collect();
        let masked: Vec<String> = masked.iter().map(|p| (*p).to_owned()).collect();
        self.push(step, value, semantics(&unordered, &masked)?)
    }

    fn push(
        &mut self,
        step: &str,
        value: Value,
        semantics: Semantics,
    ) -> Result<(), ScenarioError> {
        if self.steps.iter().any(|existing| existing.name == step) {
            return Err(ScenarioError::DuplicateStep(step.to_owned()));
        }
        self.steps.push(Step {
            name: step.to_owned(),
            value,
            semantics,
        });
        Ok(())
    }

    /// Polls a batch without recording until its status is one of `targets`, returning the last exchange.
    ///
    /// # Errors
    ///
    /// Returns [`ScenarioError::Timeout`] when the batch does not get there within the poll timeout.
    pub async fn wait_for_batch(
        &mut self,
        tenant: Tenant,
        batch_id: &str,
        targets: &[&str],
    ) -> Result<Exchange, ScenarioError> {
        let started = Instant::now();
        loop {
            let exchange = self
                .send(Call::get(format!("/v1/batches/{batch_id}")).tenant(tenant))
                .await?;
            *self.polls.entry(exchange.status).or_default() += 1;
            let status = exchange.str_at("/status").unwrap_or("<none>").to_owned();
            if targets.contains(&status.as_str()) {
                return Ok(exchange);
            }
            if started.elapsed() >= self.poll.timeout {
                return Err(ScenarioError::Timeout {
                    batch: batch_id.to_owned(),
                    target: targets.join("|"),
                    waited_secs: started.elapsed().as_secs(),
                    last_status: status,
                });
            }
            tokio::time::sleep(self.poll.interval).await;
        }
    }
}

fn semantics(unordered: &[String], masked: &[String]) -> Result<Semantics, PointerError> {
    Ok(Semantics {
        unordered: unordered
            .iter()
            .map(|p| PointerPattern::parse(p))
            .collect::<Result<_, _>>()?,
        masked: masked
            .iter()
            .map(|p| PointerPattern::parse(p))
            .collect::<Result<_, _>>()?,
    })
}
