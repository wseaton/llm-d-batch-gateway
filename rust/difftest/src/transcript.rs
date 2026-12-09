//! Recorded scenario steps and the comparison semantics attached to them.

use serde::Serialize;
use serde_json::Value;

use crate::pointer::PointerPattern;

/// How the values of one step are compared beyond the default rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Semantics {
    /// Arrays at these pointers are compared as multisets.
    pub unordered: Vec<PointerPattern>,
    /// Values at these pointers are replaced by a marker, so neither presence nor content is compared.
    pub masked: Vec<PointerPattern>,
}

/// One recorded step of a scenario on one side, before normalization.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Step {
    /// Step name, unique within a scenario.
    pub name: String,
    /// Recorded value: `{status, headers, body}` for HTTP exchanges, any JSON for derived observations.
    pub value: Value,
    /// Comparison semantics for this step.
    pub semantics: Semantics,
}

/// One normalized step, ready to be diffed against the other side.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Observation {
    /// Step name.
    pub name: String,
    /// Normalized value.
    pub value: Value,
}
