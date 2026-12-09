//! Building blocks shared by scenarios: input lines, uploads, downloads and list walks.

use std::collections::BTreeSet;

use serde_json::{Map, Value, json};

use crate::client::{Call, Exchange, FormField, Tenant};
use crate::context::{ScenarioError, SideCtx};
use crate::normalize::parse_id;

/// Model name served by the deterministic inference target.
pub const MODEL: &str = "difftest-model";
/// Model name no gateway routes.
pub const UNKNOWN_MODEL: &str = "difftest-unknown-model";
/// Batch endpoint every scenario uses.
pub const ENDPOINT: &str = "/v1/completions";
/// Completion window every scenario uses unless it tests the window.
pub const COMPLETION_WINDOW: &str = "24h";
/// Terminal batch statuses.
pub const TERMINAL: [&str; 4] = ["completed", "failed", "expired", "cancelled"];

/// A prompt with a fixed completion in `fixtures/vcr-dataset.jsonl`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prompt {
    /// Short completion.
    Alpha,
    /// Short completion.
    Bravo,
    /// Short completion.
    Charlie,
    /// Short completion.
    Delta,
    /// Short completion.
    Echo,
    /// Short completion.
    Foxtrot,
    /// Long completion that keeps a line in flight for a few seconds.
    Slow,
}

impl Prompt {
    /// Prompt text, byte-identical to the fixture row.
    pub fn text(self) -> &'static str {
        match self {
            Self::Alpha => {
                "Difftest prompt alpha. Explain in one sentence why a gateway rewrite needs differential tests against the reference."
            }
            Self::Bravo => {
                "Difftest prompt bravo. Name one property that makes an inference target useful for gateway testing."
            }
            Self::Charlie => {
                "Difftest prompt charlie. Describe what a batch output file contains for each successful request line."
            }
            Self::Delta => {
                "Difftest prompt delta. State what happens to request lines that fail while a batch is processed."
            }
            Self::Echo => {
                "Difftest prompt echo. Give a short reason to keep tenant isolation tests in every gateway suite."
            }
            Self::Foxtrot => {
                "Difftest prompt foxtrot. Explain what cursor pagination means for a list endpoint in two sentences."
            }
            Self::Slow => {
                "Difftest prompt slow. Write a long paragraph about batch processing so that the streamed response takes a while."
            }
        }
    }
}

/// One batch input line for the completions endpoint.
pub fn completion_line(custom_id: &str, model: &str, prompt: Prompt) -> String {
    json!({
        "custom_id": custom_id,
        "method": "POST",
        "url": ENDPOINT,
        "body": {"model": model, "prompt": prompt.text(), "max_tokens": 400},
    })
    .to_string()
}

/// Joins lines into a JSONL file with a trailing newline.
pub fn jsonl(lines: &[String]) -> Vec<u8> {
    let mut content = lines.join("\n");
    content.push('\n');
    content.into_bytes()
}

/// A multipart file upload with `purpose` sent before the file.
pub fn upload(filename: &str, purpose: &str, content: Vec<u8>) -> Call {
    Call::post("/v1/files").multipart(vec![
        FormField::Text {
            name: "purpose".to_owned(),
            value: purpose.to_owned(),
        },
        FormField::File {
            name: "file".to_owned(),
            filename: filename.to_owned(),
            content,
        },
    ])
}

/// A batch creation call for `input_file_id` with the default endpoint and window.
pub fn create_batch(input_file_id: &str) -> Call {
    Call::post("/v1/batches").json(json!({
        "input_file_id": input_file_id,
        "endpoint": ENDPOINT,
        "completion_window": COMPLETION_WINDOW,
    }))
}

/// The `id` of a created object.
///
/// # Errors
///
/// Returns [`ScenarioError::Missing`] when the response has no string `id`.
pub fn id_from(exchange: &Exchange, step: &str) -> Result<String, ScenarioError> {
    string_at(exchange, "/id", step)
}

/// The string at `pointer` of a response.
///
/// # Errors
///
/// Returns [`ScenarioError::Missing`] when there is no string at `pointer`.
pub fn string_at(exchange: &Exchange, pointer: &str, step: &str) -> Result<String, ScenarioError> {
    exchange
        .str_at(pointer)
        .map(str::to_owned)
        .ok_or_else(|| ScenarioError::Missing {
            step: step.to_owned(),
            what: format!("string at {pointer}"),
        })
}

/// A well-formed identifier of the same kind and format as `id` that was never issued.
///
/// # Errors
///
/// Returns [`ScenarioError::Missing`] when `id` is not a recognized identifier.
pub fn zeroed_id(id: &str, step: &str) -> Result<String, ScenarioError> {
    parse_id(id)
        .map(|token| token.zeroed())
        .ok_or_else(|| ScenarioError::Missing {
            step: step.to_owned(),
            what: format!("recognized identifier (got {id:?})"),
        })
}

/// JSONL lines keyed by `custom_id`, with the line order and duplicates kept as separate facts.
pub fn keyed_lines(lines: &[Value]) -> Value {
    let mut by_custom_id = Map::new();
    let mut order = Vec::with_capacity(lines.len());
    let mut duplicates = Vec::new();
    for line in lines {
        let custom_id = line
            .get("custom_id")
            .and_then(Value::as_str)
            .unwrap_or("<missing custom_id>")
            .to_owned();
        if by_custom_id.contains_key(&custom_id) {
            duplicates.push(Value::String(custom_id.clone()));
        }
        order.push(Value::String(custom_id.clone()));
        by_custom_id.insert(custom_id, line.clone());
    }
    json!({
        "line_count": lines.len(),
        "custom_id_order": order,
        "duplicate_custom_ids": duplicates,
        "by_custom_id": by_custom_id,
    })
}

/// A file content download as `tenant`, not recorded.
///
/// # Errors
///
/// Returns [`ScenarioError`] when the request fails.
pub async fn download(
    ctx: &mut SideCtx,
    file_id: &str,
    tenant: Tenant,
) -> Result<Exchange, ScenarioError> {
    ctx.send(
        Call::get(format!("/v1/files/{file_id}/content"))
            .tenant(tenant)
            .jsonl(),
    )
    .await
}

/// Downloads a file and records it with its lines keyed by `custom_id`.
///
/// # Errors
///
/// Returns [`ScenarioError`] when the request fails or the step name is taken.
pub async fn record_download(
    ctx: &mut SideCtx,
    step: &str,
    file_id: &str,
) -> Result<Vec<Value>, ScenarioError> {
    let exchange = download(ctx, file_id, Tenant::Primary).await?;
    let lines = exchange.lines().map(<[Value]>::to_vec).unwrap_or_default();
    let body = exchange
        .lines()
        .map(keyed_lines)
        .unwrap_or_else(|| exchange.body.to_value());
    ctx.observe(step, exchange.with_body(body), &[], &[])?;
    Ok(lines)
}

/// Pages through a list endpoint with `after` cursors and summarizes what came back.
///
/// The summary keeps per-page status, size, `has_more` and whether `first_id`/`last_id` match
/// the page data, plus every id seen. Page membership itself is left out, so the summary is
/// stable for lists whose order is not deterministic.
///
/// # Errors
///
/// Returns [`ScenarioError`] when a request fails.
pub async fn walk_pages(
    ctx: &mut SideCtx,
    path: &str,
    limit: u32,
    extra: &[(&str, &str)],
) -> Result<Value, ScenarioError> {
    const MAX_PAGES: usize = 20;
    let mut pages = Vec::new();
    let mut ids: Vec<String> = Vec::new();
    let mut after: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let mut call = Call::get(path).query("limit", limit.to_string());
        for (name, value) in extra {
            call = call.query(name, *value);
        }
        if let Some(cursor) = &after {
            call = call.query("after", cursor.clone());
        }
        let exchange = ctx.send(call).await?;
        let body = exchange.json().cloned().unwrap_or(Value::Null);
        let data = body
            .get("data")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let page_ids: Vec<String> = data
            .iter()
            .filter_map(|item| item.get("id")?.as_str().map(str::to_owned))
            .collect();
        let has_more = body.get("has_more").and_then(Value::as_bool);
        let cursors_match_data = match (page_ids.first(), page_ids.last()) {
            (Some(first), Some(last)) => Value::Bool(
                body.get("first_id").and_then(Value::as_str) == Some(first.as_str())
                    && body.get("last_id").and_then(Value::as_str) == Some(last.as_str()),
            ),
            _ => Value::Null,
        };
        pages.push(json!({
            "status": exchange.status,
            "count": data.len(),
            "has_more": has_more,
            "cursors_match_data": cursors_match_data,
        }));
        let next = page_ids.last().cloned();
        ids.extend(page_ids);
        if exchange.status != 200 || has_more != Some(true) {
            break;
        }
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    let unique: BTreeSet<&String> = ids.iter().collect();
    let duplicate_ids = ids.len().saturating_sub(unique.len());
    Ok(json!({"pages": pages, "ids": ids, "duplicate_ids": duplicate_ids}))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::scenario::support::{MODEL, Prompt, completion_line, jsonl, keyed_lines};

    #[test]
    fn every_prompt_has_a_fixture_row() {
        let fixture = include_str!("../../fixtures/vcr-dataset.jsonl");
        let prompts: Vec<String> = fixture
            .lines()
            .map(|line| {
                let row: Value = serde_json::from_str(line).unwrap();
                row["prompt"].as_str().unwrap().to_owned()
            })
            .collect();
        let all = [
            Prompt::Alpha,
            Prompt::Bravo,
            Prompt::Charlie,
            Prompt::Delta,
            Prompt::Echo,
            Prompt::Foxtrot,
            Prompt::Slow,
        ];
        for prompt in all {
            assert!(
                prompts.iter().any(|p| p == prompt.text()),
                "{prompt:?} has no row in fixtures/vcr-dataset.jsonl"
            );
        }
    }

    #[test]
    fn completion_line_keeps_field_order() {
        let line = completion_line("c-1", MODEL, Prompt::Alpha);
        assert!(line.starts_with(r#"{"custom_id":"c-1","method":"POST","url":"/v1/completions","body":{"model":"difftest-model","prompt":"#));
        assert!(line.ends_with(r#","max_tokens":400}}"#));
    }

    #[test]
    fn jsonl_ends_with_newline() {
        assert_eq!(jsonl(&["a".to_owned(), "b".to_owned()]), b"a\nb\n".to_vec());
    }

    #[test]
    fn keyed_lines_reports_order_and_duplicates() {
        let lines = vec![
            json!({"custom_id": "b", "n": 1}),
            json!({"custom_id": "a", "n": 2}),
            json!({"custom_id": "b", "n": 3}),
        ];
        let keyed = keyed_lines(&lines);
        assert_eq!(keyed["line_count"], json!(3));
        assert_eq!(keyed["custom_id_order"], json!(["b", "a", "b"]));
        assert_eq!(keyed["duplicate_custom_ids"], json!(["b"]));
        assert_eq!(keyed["by_custom_id"]["b"]["n"], json!(3));
    }
}
