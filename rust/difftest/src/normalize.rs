//! Normalization of recorded steps before diffing.
//!
//! Identifiers become placeholders numbered by first appearance per kind, timestamps become
//! presence markers with ordering checks, masked pointers become a marker, and arrays marked
//! unordered are sorted by their normalized form.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;

use serde_json::{Map, Value};

use crate::transcript::{Observation, Semantics, Step};

/// Name of the synthetic step that records the raw shape of every identifier kind seen.
pub const ID_SHAPES_STEP: &str = "id-shapes";
/// Replacement for values at masked pointers.
pub const MASK_MARKER: &str = "<varies>";
/// Replacement for integer timestamps.
pub const TIMESTAMP_MARKER: &str = "<ts>";
/// Key added to objects whose timestamps are out of lifecycle order.
pub const TIMESTAMP_VIOLATIONS_KEY: &str = "$timestamp_order_violations";

const TIMESTAMP_KEYS: [&str; 10] = [
    "created_at",
    "in_progress_at",
    "finalizing_at",
    "completed_at",
    "failed_at",
    "expired_at",
    "cancelling_at",
    "cancelled_at",
    "expires_at",
    "created",
];

const TIMESTAMP_ORDER: [(&str, &str); 10] = [
    ("created_at", "in_progress_at"),
    ("in_progress_at", "finalizing_at"),
    ("finalizing_at", "completed_at"),
    ("created_at", "completed_at"),
    ("created_at", "failed_at"),
    ("created_at", "expired_at"),
    ("created_at", "cancelling_at"),
    ("cancelling_at", "cancelled_at"),
    ("created_at", "cancelled_at"),
    ("created_at", "expires_at"),
];

/// Kind of identifier recognized inside strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IdKind {
    /// File object identifier.
    File,
    /// Batch object identifier.
    Batch,
    /// Per-line batch request identifier.
    BatchRequest,
    /// Text completion identifier issued by the inference server.
    Completion,
    /// Chat completion identifier issued by the inference server.
    ChatCompletion,
}

impl IdKind {
    /// Label used in placeholders and in the id-shapes step.
    pub fn label(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Batch => "batch",
            Self::BatchRequest => "batch_req",
            Self::Completion => "cmpl",
            Self::ChatCompletion => "chatcmpl",
        }
    }

    fn min_suffix_len(self) -> usize {
        match self {
            Self::File | Self::Batch | Self::BatchRequest => 16,
            Self::Completion | Self::ChatCompletion => 8,
        }
    }
}

const ID_PREFIXES: [(&str, IdKind); 6] = [
    ("batch_req_", IdKind::BatchRequest),
    ("batch_", IdKind::Batch),
    ("file-", IdKind::File),
    ("file_", IdKind::File),
    ("chatcmpl-", IdKind::ChatCompletion),
    ("cmpl-", IdKind::Completion),
];

/// An identifier: a known prefix followed by a run of hex digits and dashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdToken<'a> {
    /// Identifier kind.
    pub kind: IdKind,
    /// Prefix including its separator, such as `file_` or `file-`.
    pub prefix: &'static str,
    /// Hex suffix after the prefix.
    pub suffix: &'a str,
}

impl IdToken<'_> {
    /// Format of the identifier with the suffix reduced to its shape, such as `file_<uuid>`.
    pub fn shape(&self) -> String {
        let is_uuid = self.suffix.len() == 36
            && self.suffix.bytes().enumerate().all(|(index, byte)| {
                if matches!(index, 8 | 13 | 18 | 23) {
                    byte == b'-'
                } else {
                    byte.is_ascii_hexdigit()
                }
            });
        let suffix = if is_uuid {
            "<uuid>".to_owned()
        } else if self.suffix.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            format!("<hex{}>", self.suffix.len())
        } else {
            format!("<hexdash{}>", self.suffix.len())
        };
        format!("{}{suffix}", self.prefix)
    }

    /// The same identifier with every hex digit replaced by `0`: well formed, but never issued.
    pub fn zeroed(&self) -> String {
        let suffix: String = self
            .suffix
            .chars()
            .map(|c| if c.is_ascii_hexdigit() { '0' } else { c })
            .collect();
        format!("{}{suffix}", self.prefix)
    }
}

/// Parses `text` as one whole identifier.
pub fn parse_id(text: &str) -> Option<IdToken<'_>> {
    let (range, token) = find_ids(text).into_iter().next()?;
    (range.start == 0 && range.end == text.len()).then_some(token)
}

fn find_ids(text: &str) -> Vec<(Range<usize>, IdToken<'_>)> {
    let bytes = text.as_bytes();
    let mut found = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let at_boundary = start
            .checked_sub(1)
            .and_then(|previous| bytes.get(previous))
            .is_none_or(|byte| !byte.is_ascii_alphanumeric());
        match at_boundary.then(|| match_id_at(text, start)).flatten() {
            Some((end, token)) => {
                found.push((start..end, token));
                start = end;
            }
            None => start += 1,
        }
    }
    found
}

fn match_id_at(text: &str, start: usize) -> Option<(usize, IdToken<'_>)> {
    let rest = text.get(start..)?;
    ID_PREFIXES.iter().find_map(|(prefix, kind)| {
        let after = rest.strip_prefix(prefix)?;
        let len = after
            .bytes()
            .take_while(|byte| byte.is_ascii_hexdigit() || *byte == b'-')
            .count();
        let suffix = after.get(..len)?;
        let continues_word = after
            .as_bytes()
            .get(len)
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_');
        (len >= kind.min_suffix_len() && !continues_word).then(|| {
            (
                start + prefix.len() + len,
                IdToken {
                    kind: *kind,
                    prefix,
                    suffix,
                },
            )
        })
    })
}

#[derive(Debug, Default)]
struct IdRegistry {
    placeholders: HashMap<String, String>,
    counts: BTreeMap<IdKind, usize>,
    shapes: BTreeMap<IdKind, BTreeSet<String>>,
}

impl IdRegistry {
    fn rewrite(&mut self, text: &str, assign: bool) -> String {
        let ids = find_ids(text);
        if ids.is_empty() {
            return text.to_owned();
        }
        let mut out = String::with_capacity(text.len());
        let mut cursor = 0;
        for (range, token) in ids {
            out.push_str(text.get(cursor..range.start).unwrap_or_default());
            let raw = text.get(range.clone()).unwrap_or_default();
            out.push_str(&self.placeholder(raw, token, assign));
            cursor = range.end;
        }
        out.push_str(text.get(cursor..).unwrap_or_default());
        out
    }

    fn placeholder(&mut self, raw: &str, token: IdToken<'_>, assign: bool) -> String {
        if let Some(existing) = self.placeholders.get(raw) {
            return existing.clone();
        }
        let label = token.kind.label();
        if !assign {
            return format!("<{label}:?>");
        }
        let count = self.counts.entry(token.kind).or_insert(0);
        *count += 1;
        let placeholder = format!("<{label}:{count}>");
        self.shapes
            .entry(token.kind)
            .or_default()
            .insert(token.shape());
        self.placeholders
            .insert(raw.to_owned(), placeholder.clone());
        placeholder
    }

    fn shapes_value(&self) -> Value {
        Value::Object(
            self.shapes
                .iter()
                .map(|(kind, shapes)| {
                    (
                        kind.label().to_owned(),
                        Value::Array(shapes.iter().cloned().map(Value::String).collect()),
                    )
                })
                .collect(),
        )
    }
}

/// Normalizes the steps of one side of a scenario, appending the [`ID_SHAPES_STEP`] observation.
pub fn normalize(steps: &[Step]) -> Vec<Observation> {
    let mut ids = IdRegistry::default();
    let mut observations: Vec<Observation> = steps
        .iter()
        .map(|step| {
            let mut walker = Walker {
                ids: &mut ids,
                semantics: &step.semantics,
                assign: true,
            };
            Observation {
                name: step.name.clone(),
                value: walker.value(&step.value, &mut Vec::new()),
            }
        })
        .collect();
    observations.push(Observation {
        name: ID_SHAPES_STEP.to_owned(),
        value: ids.shapes_value(),
    });
    observations
}

struct Walker<'a> {
    ids: &'a mut IdRegistry,
    semantics: &'a Semantics,
    assign: bool,
}

impl Walker<'_> {
    fn masked(&self, path: &[String]) -> bool {
        self.semantics
            .masked
            .iter()
            .any(|pattern| pattern.matches(path))
    }

    fn value(&mut self, value: &Value, path: &mut Vec<String>) -> Value {
        if self.masked(path) {
            return Value::String(MASK_MARKER.to_owned());
        }
        match value {
            Value::String(text) => Value::String(self.ids.rewrite(text, self.assign)),
            Value::Array(items) => {
                if self
                    .semantics
                    .unordered
                    .iter()
                    .any(|pattern| pattern.matches(path))
                {
                    self.unordered_array(items, path)
                } else {
                    let mut out = Vec::with_capacity(items.len());
                    for (index, item) in items.iter().enumerate() {
                        path.push(index.to_string());
                        out.push(self.value(item, path));
                        path.pop();
                    }
                    Value::Array(out)
                }
            }
            Value::Object(map) => self.object(map, path),
            Value::Null | Value::Bool(_) | Value::Number(_) => value.clone(),
        }
    }

    fn unordered_array(&mut self, items: &[Value], path: &mut Vec<String>) -> Value {
        let mut keyed = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            path.push(index.to_string());
            let assign = std::mem::replace(&mut self.assign, false);
            let probe = self.value(item, path);
            self.assign = assign;
            path.pop();
            keyed.push((canonical(&probe), item));
        }
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        let mut out = Vec::with_capacity(keyed.len());
        for (index, (_, item)) in keyed.into_iter().enumerate() {
            path.push(index.to_string());
            out.push(self.value(item, path));
            path.pop();
        }
        out.sort_by_cached_key(canonical);
        Value::Array(out)
    }

    fn object(&mut self, map: &Map<String, Value>, path: &mut Vec<String>) -> Value {
        let created_at = map.get("created_at").and_then(Value::as_i64);
        let mut keys: Vec<&String> = map.keys().collect();
        keys.sort();
        let mut out = Map::new();
        for key in keys {
            let Some(value) = map.get(key) else {
                continue;
            };
            path.push(key.clone());
            let normalized = if self.masked(path) {
                Value::String(MASK_MARKER.to_owned())
            } else if let Some(timestamp) = normalize_timestamp(key, value, created_at) {
                timestamp
            } else {
                self.value(value, path)
            };
            path.pop();
            out.insert(self.ids.rewrite(key, self.assign), normalized);
        }
        let violations = timestamp_violations(map);
        if !violations.is_empty() {
            out.insert(
                TIMESTAMP_VIOLATIONS_KEY.to_owned(),
                Value::Array(violations.into_iter().map(Value::String).collect()),
            );
        }
        Value::Object(out)
    }
}

fn canonical(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

fn normalize_timestamp(key: &str, value: &Value, created_at: Option<i64>) -> Option<Value> {
    if !TIMESTAMP_KEYS.contains(&key) {
        return None;
    }
    let timestamp = value.as_i64()?;
    if key == "expires_at"
        && let Some(created_at) = created_at
    {
        return Some(Value::String(format!(
            "created_at+{}s",
            timestamp.saturating_sub(created_at)
        )));
    }
    Some(Value::String(TIMESTAMP_MARKER.to_owned()))
}

fn timestamp_violations(map: &Map<String, Value>) -> Vec<String> {
    TIMESTAMP_ORDER
        .iter()
        .filter_map(|(earlier, later)| {
            let earlier_at = map.get(*earlier)?.as_i64()?;
            let later_at = map.get(*later)?.as_i64()?;
            (earlier_at > later_at).then(|| format!("{later} < {earlier}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::normalize::{ID_SHAPES_STEP, IdKind, normalize, parse_id};
    use crate::pointer::PointerPattern;
    use crate::transcript::{Semantics, Step};

    const GO_FILE: &str = "file_25985e1b-aba1-4223-ba0d-87c7f1f94928";
    const GO_FILE_2: &str = "file_f6153c4a-ab0f-5fd7-9d03-67e36fe68828";
    const GO_BATCH: &str = "batch_a6f447d6-61d0-4bba-815f-26323b1dd10c";
    const RUST_FILE: &str = "file-0123456789abcdef0123456789abcdef";

    fn step(name: &str, value: Value) -> Step {
        Step {
            name: name.to_owned(),
            value,
            semantics: Semantics::default(),
        }
    }

    fn step_with(name: &str, value: Value, unordered: &[&str], masked: &[&str]) -> Step {
        Step {
            name: name.to_owned(),
            value,
            semantics: Semantics {
                unordered: unordered
                    .iter()
                    .map(|p| PointerPattern::parse(p).unwrap())
                    .collect(),
                masked: masked
                    .iter()
                    .map(|p| PointerPattern::parse(p).unwrap())
                    .collect(),
            },
        }
    }

    #[test]
    fn parse_id_recognizes_each_kind() {
        let cases = [
            (GO_FILE, Some((IdKind::File, "file_<uuid>"))),
            (RUST_FILE, Some((IdKind::File, "file-<hex32>"))),
            (GO_BATCH, Some((IdKind::Batch, "batch_<uuid>"))),
            (
                "batch_0123456789abcdef0123456789abcdef",
                Some((IdKind::Batch, "batch_<hex32>")),
            ),
            (
                "batch_req_693e2783-5287-5130-b6bb-9b010876e89e",
                Some((IdKind::BatchRequest, "batch_req_<uuid>")),
            ),
            ("cmpl-7ca3eb7e", Some((IdKind::Completion, "cmpl-<hex8>"))),
            (
                "chatcmpl-0123456789abcdef",
                Some((IdKind::ChatCompletion, "chatcmpl-<hex16>")),
            ),
            ("batch_completed", None),
            ("batch_cancelled", None),
            ("file_too_short_abc", None),
            ("cmpl-1234", None),
            ("xfile_25985e1b-aba1-4223-ba0d-87c7f1f94928", None),
            ("does-not-exist", None),
        ];
        for (text, expected) in cases {
            let parsed = parse_id(text).map(|token| (token.kind, token.shape()));
            let expected = expected.map(|(kind, shape)| (kind, shape.to_owned()));
            assert_eq!(parsed, expected, "{text}");
        }
    }

    #[test]
    fn zeroed_keeps_shape() {
        let token = parse_id(GO_FILE).unwrap();
        assert_eq!(token.zeroed(), "file_00000000-0000-0000-0000-000000000000");
        let token = parse_id(RUST_FILE).unwrap();
        assert_eq!(token.zeroed(), "file-00000000000000000000000000000000");
    }

    #[test]
    fn ids_become_placeholders_by_first_appearance() {
        let steps = [
            step("upload", json!({"body": {"id": GO_FILE}})),
            step(
                "create",
                json!({"body": {"id": GO_BATCH, "input_file_id": GO_FILE}}),
            ),
            step(
                "missing",
                json!({"body": {"error": {"message": format!("File with ID {GO_FILE_2} not found")}}}),
            ),
        ];
        let observations = normalize(&steps);
        assert_eq!(observations[0].value, json!({"body": {"id": "<file:1>"}}));
        assert_eq!(
            observations[1].value,
            json!({"body": {"id": "<batch:1>", "input_file_id": "<file:1>"}})
        );
        assert_eq!(
            observations[2].value,
            json!({"body": {"error": {"message": "File with ID <file:2> not found"}}})
        );
        assert_eq!(observations[3].name, ID_SHAPES_STEP);
        assert_eq!(
            observations[3].value,
            json!({"file": ["file_<uuid>"], "batch": ["batch_<uuid>"]})
        );
    }

    #[test]
    fn ids_inside_filenames_are_replaced() {
        let steps = [step(
            "output",
            json!({"filename": format!("batch_output_{GO_BATCH}.jsonl")}),
        )];
        let observations = normalize(&steps);
        assert_eq!(
            observations[0].value,
            json!({"filename": "batch_output_<batch:1>.jsonl"})
        );
    }

    #[test]
    fn different_id_formats_normalize_identically() {
        let go = normalize(&[step("upload", json!({"body": {"id": GO_FILE}}))]);
        let rust = normalize(&[step("upload", json!({"body": {"id": RUST_FILE}}))]);
        assert_eq!(go[0], rust[0]);
        assert_ne!(go[1], rust[1]);
    }

    #[test]
    fn timestamps_become_markers_and_expiry_is_relative() {
        let steps = [step(
            "file",
            json!({"created_at": 1000, "expires_at": 4600, "completed_at": null, "created": 5}),
        )];
        let observations = normalize(&steps);
        assert_eq!(
            observations[0].value,
            json!({"completed_at": null, "created": "<ts>", "created_at": "<ts>", "expires_at": "created_at+3600s"})
        );
    }

    #[test]
    fn timestamp_order_violations_are_reported() {
        let steps = [step(
            "batch",
            json!({"created_at": 10, "in_progress_at": 9, "completed_at": 11}),
        )];
        let observations = normalize(&steps);
        assert_eq!(
            observations[0].value["$timestamp_order_violations"],
            json!(["in_progress_at < created_at"])
        );
        let ordered = normalize(&[step(
            "batch",
            json!({"created_at": 10, "in_progress_at": 10, "completed_at": 11}),
        )]);
        assert!(
            ordered[0]
                .value
                .get("$timestamp_order_violations")
                .is_none()
        );
    }

    #[test]
    fn masked_pointers_hide_presence_and_value() {
        let left = normalize(&[step_with(
            "final",
            json!({"body": {"request_counts": {"completed": 3, "total": 40}, "output_file_id": GO_FILE}}),
            &[],
            &["/body/request_counts/completed", "/body/output_file_id"],
        )]);
        let right = normalize(&[step_with(
            "final",
            json!({"body": {"request_counts": {"completed": 0, "total": 40}, "output_file_id": null}}),
            &[],
            &["/body/request_counts/completed", "/body/output_file_id"],
        )]);
        assert_eq!(left[0], right[0]);
    }

    #[test]
    fn unordered_arrays_compare_as_multisets() {
        let uploads = |a: &str, b: &str| {
            vec![
                step("upload-1", json!({"body": {"id": a}})),
                step("upload-2", json!({"body": {"id": b}})),
            ]
        };
        let mut left = uploads(GO_FILE, GO_FILE_2);
        left.push(step_with(
            "list",
            json!({"body": {"data": [{"id": GO_FILE_2}, {"id": GO_FILE}]}}),
            &["/body/data"],
            &[],
        ));
        let mut right = uploads(GO_FILE, GO_FILE_2);
        right.push(step_with(
            "list",
            json!({"body": {"data": [{"id": GO_FILE}, {"id": GO_FILE_2}]}}),
            &["/body/data"],
            &[],
        ));
        assert_eq!(normalize(&left), normalize(&right));
    }

    #[test]
    fn ordered_arrays_keep_their_order() {
        let left = normalize(&[step("order", json!(["b", "a"]))]);
        let right = normalize(&[step("order", json!(["a", "b"]))]);
        assert_ne!(left[0], right[0]);
    }

    #[test]
    fn unordered_ids_first_seen_inside_the_array_number_deterministically() {
        let list = |first: &str, second: &str| {
            normalize(&[step_with(
                "list",
                json!({"data": [{"id": first, "n": 1}, {"id": second, "n": 2}]}),
                &["/data"],
                &[],
            )])
        };
        assert_eq!(list(GO_FILE, GO_FILE_2)[0], list(GO_FILE_2, GO_FILE)[0]);
    }
}
