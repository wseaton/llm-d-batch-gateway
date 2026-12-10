//! Scenarios: scripted API sessions run once against each gateway and then diffed.
//!
//! A scenario only talks to one side at a time through [`SideCtx`]; the runner runs it against
//! both sides with fresh tenants. To add one, implement [`Scenario`] and list it in [`all`].

mod batches;
mod files;
mod misc;
pub mod support;

use async_trait::async_trait;

use crate::context::{ScenarioError, SideCtx};

/// One scripted API session.
#[async_trait]
pub trait Scenario: Send + Sync {
    /// Unique kebab-case name, used for selection and in the allowlist.
    fn name(&self) -> &'static str;

    /// One-line description.
    fn summary(&self) -> &'static str;

    /// Metric families whose deltas in this scenario depend on timing the
    /// scenario does not control, like the request counts it masks; their
    /// deltas are not compared for it.
    fn masked_metrics(&self) -> &'static [&'static str] {
        &[]
    }

    /// Runs the session against one gateway, recording steps in `ctx`.
    ///
    /// # Errors
    ///
    /// Returns [`ScenarioError`] when the session cannot continue on this side.
    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError>;
}

/// Every scenario, in report order.
pub fn all() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(files::FilesCrud),
        Box::new(files::FilesListPagination),
        Box::new(files::FilesUploadValidation),
        Box::new(batches::BatchesCreateValidation),
        Box::new(batches::BatchesHappyPath),
        Box::new(batches::BatchesMixedResults),
        Box::new(batches::BatchesInvalidInput),
        Box::new(batches::BatchesCancelInProgress),
        Box::new(batches::BatchesCancelBeforeStart),
        Box::new(batches::BatchesListPagination),
        Box::new(misc::UnknownIds),
        Box::new(misc::CrossTenantIsolation),
        Box::new(misc::UnknownRoutes),
    ]
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use crate::scenario::all;

    #[test]
    fn names_are_unique_kebab_case() {
        let scenarios = all();
        let names: BTreeSet<&str> = scenarios.iter().map(|s| s.name()).collect();
        assert_eq!(names.len(), scenarios.len());
        for name in names {
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
                "{name}"
            );
        }
    }
}
