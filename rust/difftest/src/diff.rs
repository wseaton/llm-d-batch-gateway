//! Structural diff of two normalized transcripts.
//!
//! Objects compare by key regardless of key order, arrays compare by position, and numbers
//! compare by value so `1` equals `1.0`.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::pointer::render;
use crate::transcript::Observation;

/// Kind of difference between the left and right value at one pointer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffKind {
    /// Both sides have a scalar of the same JSON type with different values.
    ValueMismatch,
    /// The two sides have values of different JSON types.
    TypeMismatch,
    /// The key exists only on the right.
    MissingOnLeft,
    /// The key exists only on the left.
    MissingOnRight,
    /// The arrays have different lengths; common elements are compared as well.
    LengthMismatch,
    /// The step was recorded only on the right.
    StepMissingOnLeft,
    /// The step was recorded only on the left.
    StepMissingOnRight,
}

impl DiffKind {
    /// Snake-case name used in reports and the allowlist.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ValueMismatch => "value_mismatch",
            Self::TypeMismatch => "type_mismatch",
            Self::MissingOnLeft => "missing_on_left",
            Self::MissingOnRight => "missing_on_right",
            Self::LengthMismatch => "length_mismatch",
            Self::StepMissingOnLeft => "step_missing_on_left",
            Self::StepMissingOnRight => "step_missing_on_right",
        }
    }
}

/// One difference between the two sides of a scenario.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Difference {
    /// Step in which the difference was found.
    pub step: String,
    /// JSON pointer into the step value; empty for whole-step differences.
    pub pointer: String,
    /// Kind of difference.
    pub kind: DiffKind,
    /// Left value at the pointer, absent when the left has none.
    pub left: Option<Value>,
    /// Right value at the pointer, absent when the right has none.
    pub right: Option<Value>,
}

/// Diffs two normalized transcripts, matching steps by name.
pub fn diff_observations(left: &[Observation], right: &[Observation]) -> Vec<Difference> {
    let mut differences = Vec::new();
    for observation in left {
        match right.iter().find(|other| other.name == observation.name) {
            Some(other) => {
                let mut differ = Differ {
                    step: &observation.name,
                    differences: &mut differences,
                };
                differ.values(&observation.value, &other.value, &mut Vec::new());
            }
            None => differences.push(Difference {
                step: observation.name.clone(),
                pointer: String::new(),
                kind: DiffKind::StepMissingOnRight,
                left: Some(observation.value.clone()),
                right: None,
            }),
        }
    }
    for observation in right {
        if !left.iter().any(|other| other.name == observation.name) {
            differences.push(Difference {
                step: observation.name.clone(),
                pointer: String::new(),
                kind: DiffKind::StepMissingOnLeft,
                left: None,
                right: Some(observation.value.clone()),
            });
        }
    }
    differences
}

struct Differ<'a> {
    step: &'a str,
    differences: &'a mut Vec<Difference>,
}

impl Differ<'_> {
    fn push(
        &mut self,
        path: &[String],
        kind: DiffKind,
        left: Option<&Value>,
        right: Option<&Value>,
    ) {
        self.differences.push(Difference {
            step: self.step.to_owned(),
            pointer: render(path),
            kind,
            left: left.cloned(),
            right: right.cloned(),
        });
    }

    fn values(&mut self, left: &Value, right: &Value, path: &mut Vec<String>) {
        match (left, right) {
            (Value::Object(left_map), Value::Object(right_map)) => {
                self.objects(left_map, right_map, path);
            }
            (Value::Array(left_items), Value::Array(right_items)) => {
                if left_items.len() != right_items.len() {
                    self.push(
                        path,
                        DiffKind::LengthMismatch,
                        Some(&Value::from(left_items.len())),
                        Some(&Value::from(right_items.len())),
                    );
                }
                for (index, (left_item, right_item)) in
                    left_items.iter().zip(right_items).enumerate()
                {
                    path.push(index.to_string());
                    self.values(left_item, right_item, path);
                    path.pop();
                }
            }
            (Value::Number(left_number), Value::Number(right_number)) => {
                if left_number != right_number && left_number.as_f64() != right_number.as_f64() {
                    self.push(path, DiffKind::ValueMismatch, Some(left), Some(right));
                }
            }
            _ if std::mem::discriminant(left) == std::mem::discriminant(right) => {
                if left != right {
                    self.push(path, DiffKind::ValueMismatch, Some(left), Some(right));
                }
            }
            _ => self.push(path, DiffKind::TypeMismatch, Some(left), Some(right)),
        }
    }

    fn objects(
        &mut self,
        left: &Map<String, Value>,
        right: &Map<String, Value>,
        path: &mut Vec<String>,
    ) {
        let mut keys: Vec<&String> = left.keys().chain(right.keys()).collect();
        keys.sort();
        keys.dedup();
        for key in keys {
            path.push(key.clone());
            match (left.get(key), right.get(key)) {
                (Some(left_value), Some(right_value)) => self.values(left_value, right_value, path),
                (Some(left_value), None) => {
                    self.push(path, DiffKind::MissingOnRight, Some(left_value), None);
                }
                (None, Some(right_value)) => {
                    self.push(path, DiffKind::MissingOnLeft, None, Some(right_value));
                }
                (None, None) => {}
            }
            path.pop();
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::diff::{DiffKind, Difference, diff_observations};
    use crate::transcript::Observation;

    fn obs(name: &str, value: Value) -> Observation {
        Observation {
            name: name.to_owned(),
            value,
        }
    }

    fn diff_one(left: Value, right: Value) -> Vec<Difference> {
        diff_observations(&[obs("s", left)], &[obs("s", right)])
    }

    #[test]
    fn equal_values_have_no_differences() {
        assert!(
            diff_one(
                json!({"a": [1, {"b": null}]}),
                json!({"a": [1, {"b": null}]})
            )
            .is_empty()
        );
    }

    #[test]
    fn key_order_is_ignored() {
        let left: Value = serde_json::from_str(r#"{"a": 1, "b": 2}"#).unwrap();
        let right: Value = serde_json::from_str(r#"{"b": 2, "a": 1}"#).unwrap();
        assert!(diff_one(left, right).is_empty());
    }

    #[test]
    fn numbers_compare_by_value() {
        assert!(diff_one(json!({"n": 1}), json!({"n": 1.0})).is_empty());
        let differences = diff_one(json!({"n": 1}), json!({"n": 2}));
        assert_eq!(differences.len(), 1);
        assert_eq!(differences[0].kind, DiffKind::ValueMismatch);
    }

    #[test]
    fn reports_pointer_kind_and_values() {
        let differences = diff_one(
            json!({"status": 404, "body": {"first_id": "", "gone": 1, "list": [1, 2]}}),
            json!({"status": 405, "body": {"first_id": null, "new": true, "list": [1]}}),
        );
        let summary: Vec<(String, DiffKind, Option<Value>, Option<Value>)> = differences
            .into_iter()
            .map(|d| (d.pointer, d.kind, d.left, d.right))
            .collect();
        assert_eq!(
            summary,
            vec![
                (
                    "/body/first_id".to_owned(),
                    DiffKind::TypeMismatch,
                    Some(json!("")),
                    Some(Value::Null)
                ),
                (
                    "/body/gone".to_owned(),
                    DiffKind::MissingOnRight,
                    Some(json!(1)),
                    None
                ),
                (
                    "/body/list".to_owned(),
                    DiffKind::LengthMismatch,
                    Some(json!(2)),
                    Some(json!(1))
                ),
                (
                    "/body/new".to_owned(),
                    DiffKind::MissingOnLeft,
                    None,
                    Some(json!(true))
                ),
                (
                    "/status".to_owned(),
                    DiffKind::ValueMismatch,
                    Some(json!(404)),
                    Some(json!(405))
                ),
            ]
        );
    }

    #[test]
    fn pointers_escape_keys() {
        let differences = diff_one(json!({"a/b": 1}), json!({"a/b": 2}));
        assert_eq!(differences[0].pointer, "/a~1b");
    }

    #[test]
    fn missing_steps_are_reported_per_side() {
        let differences = diff_observations(
            &[obs("both", json!(1)), obs("left-only", json!(2))],
            &[obs("right-only", json!(3)), obs("both", json!(1))],
        );
        let kinds: Vec<(&str, DiffKind)> = differences
            .iter()
            .map(|d| (d.step.as_str(), d.kind))
            .collect();
        assert_eq!(
            kinds,
            vec![
                ("left-only", DiffKind::StepMissingOnRight),
                ("right-only", DiffKind::StepMissingOnLeft),
            ]
        );
    }
}
