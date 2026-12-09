//! The generated OpenAPI document of the nine operations against the pinned
//! OpenAI excerpt in `tests/fixtures/openai-files-batches.yaml`: paths,
//! methods, parameters, required request fields, and response property
//! names, requiredness and nullability. Every known difference is listed in
//! [`KNOWN_MISMATCHES`]; a new one, or one that no longer occurs, fails.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// Differences between the generated document and the pinned excerpt.
const KNOWN_MISMATCHES: &[&str] = &[];

/// HTTP methods an OpenAPI path item may define.
const METHODS: [&str; 5] = ["get", "post", "delete", "put", "patch"];

/// One OpenAPI document with `$ref` resolution.
struct Document(Value);

impl Document {
    /// Follow `$ref` until a non-reference node.
    fn resolve<'a>(&'a self, node: &'a Value) -> &'a Value {
        let mut node = node;
        while let Some(reference) = node.get("$ref").and_then(Value::as_str) {
            let pointer = reference.trim_start_matches('#');
            node = self
                .0
                .pointer(pointer)
                .unwrap_or_else(|| panic!("unresolved {reference}"));
        }
        node
    }

    /// Operations as `(path without /v1, method)` to the operation object.
    fn operations(&self) -> BTreeMap<(String, String), &Value> {
        let mut out = BTreeMap::new();
        for (path, item) in self.0["paths"].as_object().unwrap() {
            let path = path.strip_prefix("/v1").unwrap_or(path).to_owned();
            for method in METHODS {
                if let Some(operation) = item.get(method) {
                    out.insert((path.clone(), method.to_owned()), operation);
                }
            }
        }
        out
    }

    /// The `(in, name, required)` of every parameter.
    fn parameters(&self, operation: &Value) -> BTreeSet<(String, String, bool)> {
        operation
            .get("parameters")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|parameter| {
                let parameter = self.resolve(parameter);
                (
                    parameter["in"].as_str().unwrap().to_owned(),
                    parameter["name"].as_str().unwrap().to_owned(),
                    parameter["required"].as_bool().unwrap_or(false),
                )
            })
            .collect()
    }

    /// The schema of the first media type of `content`, with its media
    /// type.
    fn media<'a>(&'a self, content: Option<&'a Value>) -> Option<(String, &'a Value)> {
        let (media, entry) = content?.as_object()?.iter().next()?;
        Some((media.clone(), self.resolve(entry.get("schema")?)))
    }

    /// Properties of an object schema, merging `allOf`, as name to whether
    /// the value may be null.
    fn properties(&self, schema: &Value) -> BTreeMap<String, bool> {
        let schema = self.resolve(schema);
        let mut out = BTreeMap::new();
        if let Some(parts) = schema.get("allOf").and_then(Value::as_array) {
            for part in parts {
                out.extend(self.properties(part));
            }
        }
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (name, property) in properties {
                out.insert(name.clone(), self.nullable(property));
            }
        }
        out
    }

    /// Required property names of an object schema, merging `allOf`.
    fn required(&self, schema: &Value) -> BTreeSet<String> {
        let schema = self.resolve(schema);
        let mut out = BTreeSet::new();
        if let Some(parts) = schema.get("allOf").and_then(Value::as_array) {
            for part in parts {
                out.extend(self.required(part));
            }
        }
        out.extend(
            schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(|name| name.as_str().unwrap().to_owned()),
        );
        out
    }

    /// Whether a schema admits null.
    fn nullable(&self, schema: &Value) -> bool {
        if schema.get("nullable").and_then(Value::as_bool) == Some(true) {
            return true;
        }
        match schema.get("type") {
            Some(Value::String(kind)) if kind == "null" => return true,
            Some(Value::Array(kinds)) if kinds.iter().any(|kind| kind == "null") => return true,
            _ => {}
        }
        for key in ["anyOf", "oneOf"] {
            if let Some(options) = schema.get(key).and_then(Value::as_array)
                && options
                    .iter()
                    .any(|option| self.nullable(self.resolve(option)))
            {
                return true;
            }
        }
        if let Some(reference) = schema.get("$ref") {
            let target = self.resolve(schema);
            if target != schema && reference.is_string() {
                return self.nullable(target);
            }
        }
        false
    }
}

/// Every difference between `ours` and `pinned`, one line each.
fn mismatches(ours: &Document, pinned: &Document) -> Vec<String> {
    let mut out = Vec::new();
    let our_operations = ours.operations();
    let pinned_operations = pinned.operations();
    let our_keys: BTreeSet<_> = our_operations.keys().cloned().collect();
    let pinned_keys: BTreeSet<_> = pinned_operations.keys().cloned().collect();
    for (path, method) in pinned_keys.difference(&our_keys) {
        out.push(format!("{method} {path}: missing"));
    }
    for (path, method) in our_keys.difference(&pinned_keys) {
        out.push(format!("{method} {path}: not in the pinned spec"));
    }
    for key in our_keys.intersection(&pinned_keys) {
        let (path, method) = key;
        let at = format!("{method} {path}");
        let ours_op = our_operations[key];
        let pinned_op = pinned_operations[key];
        if ours_op["operationId"] != pinned_op["operationId"] {
            out.push(format!(
                "{at}: operationId {} vs {}",
                ours_op["operationId"], pinned_op["operationId"]
            ));
        }
        let our_parameters = ours.parameters(ours_op);
        let pinned_parameters = pinned.parameters(pinned_op);
        for parameter in pinned_parameters.difference(&our_parameters) {
            out.push(format!("{at}: parameter {parameter:?} missing"));
        }
        for parameter in our_parameters.difference(&pinned_parameters) {
            out.push(format!(
                "{at}: parameter {parameter:?} not in the pinned spec"
            ));
        }
        let our_body = ours.media(ours_op.pointer("/requestBody/content"));
        let pinned_body = pinned.media(pinned_op.pointer("/requestBody/content"));
        match (our_body, pinned_body) {
            (Some((our_media, our_schema)), Some((pinned_media, pinned_schema))) => {
                if our_media != pinned_media {
                    out.push(format!("{at}: request media {our_media} vs {pinned_media}"));
                }
                compare_object(
                    &format!("{at} request"),
                    (ours, our_schema),
                    (pinned, pinned_schema),
                    false,
                    &mut out,
                );
            }
            (None, None) => {}
            (ours_body, pinned_body) => out.push(format!(
                "{at}: request body {} vs {}",
                ours_body.is_some(),
                pinned_body.is_some()
            )),
        }
        let our_response = ours.media(ours_op.pointer("/responses/200/content"));
        let pinned_response = pinned.media(pinned_op.pointer("/responses/200/content"));
        match (our_response, pinned_response) {
            (Some((our_media, our_schema)), Some((pinned_media, pinned_schema))) => {
                if our_media != pinned_media {
                    out.push(format!(
                        "{at}: response media {our_media} vs {pinned_media}"
                    ));
                }
                compare_object(
                    &format!("{at} response"),
                    (ours, our_schema),
                    (pinned, pinned_schema),
                    true,
                    &mut out,
                );
                let items = |document: &Document, schema: &Value| {
                    schema
                        .pointer("/properties/data/items")
                        .map(|items| document.resolve(items).clone())
                };
                if let (Some(our_items), Some(pinned_items)) =
                    (items(ours, our_schema), items(pinned, pinned_schema))
                {
                    compare_object(
                        &format!("{at} response data[]"),
                        (ours, &our_items),
                        (pinned, &pinned_items),
                        true,
                        &mut out,
                    );
                }
            }
            (None, None) => {}
            (ours_response, pinned_response) => out.push(format!(
                "{at}: 200 response {} vs {}",
                ours_response.is_some(),
                pinned_response.is_some()
            )),
        }
    }
    out
}

/// Compare required fields and, for responses, property names and
/// nullability of two object schemas.
fn compare_object(
    at: &str,
    (ours, our_schema): (&Document, &Value),
    (pinned, pinned_schema): (&Document, &Value),
    response: bool,
    out: &mut Vec<String>,
) {
    let our_required = ours.required(our_schema);
    let pinned_required = pinned.required(pinned_schema);
    for name in pinned_required.difference(&our_required) {
        out.push(format!("{at}: `{name}` required in the pinned spec only"));
    }
    for name in our_required.difference(&pinned_required) {
        out.push(format!("{at}: `{name}` required in ours only"));
    }
    if !response {
        return;
    }
    let our_properties = ours.properties(our_schema);
    let pinned_properties = pinned.properties(pinned_schema);
    for (name, nullable) in &pinned_properties {
        match our_properties.get(name) {
            None => out.push(format!("{at}: property `{name}` missing")),
            Some(ours_nullable) if ours_nullable != nullable => out.push(format!(
                "{at}: `{name}` nullable {ours_nullable} vs {nullable}"
            )),
            Some(_) => {}
        }
    }
    for name in our_properties.keys() {
        if !pinned_properties.contains_key(name) {
            out.push(format!("{at}: property `{name}` not in the pinned spec"));
        }
    }
}

#[test]
fn the_generated_document_matches_the_pinned_spec() {
    let ours =
        Document(serde_json::to_value(batch_gateway_core::api::openapi::document()).unwrap());
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/openai-files-batches.yaml"
    ))
    .unwrap();
    let pinned = Document(serde_yaml::from_str(&text).unwrap());
    assert_eq!(ours.operations().len(), 9);
    assert_eq!(pinned.operations().len(), 9);
    let file = |document: &Document| {
        let operation = document.operations()[&("/files/{file_id}".to_owned(), "get".to_owned())];
        let (_media, schema) = document
            .media(operation.pointer("/responses/200/content"))
            .unwrap();
        document.properties(schema)
    };
    assert_eq!(file(&pinned).len(), 9);
    let found = mismatches(&ours, &pinned);
    let known: Vec<String> = KNOWN_MISMATCHES
        .iter()
        .map(|line| (*line).to_owned())
        .collect();
    assert_eq!(found, known, "update KNOWN_MISMATCHES or fix the document");
}
