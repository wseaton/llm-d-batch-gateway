//! Batch API scenarios.

use std::collections::BTreeSet;

use async_trait::async_trait;
use serde_json::{Map, Value, json};

use crate::client::{Call, Exchange, Tenant};
use crate::context::{ScenarioError, SideCtx};
use crate::scenario::Scenario;
use crate::scenario::support::{
    COMPLETION_WINDOW, ENDPOINT, MODEL, Prompt, TERMINAL, UNKNOWN_MODEL, completion_line,
    create_batch, download, id_from, jsonl, record_download, upload, walk_pages, zeroed_id,
};

const COUNT_MASKS: [&str; 3] = [
    "/body/request_counts/completed",
    "/body/request_counts/failed",
    "/body/usage",
];

/// Uploads `lines`, creates a batch for them with `extra` fields, and returns the batch id.
async fn start_batch(
    ctx: &mut SideCtx,
    lines: &[String],
    extra: Map<String, Value>,
) -> Result<String, ScenarioError> {
    let input = ctx
        .send(upload("input.jsonl", "batch", jsonl(lines)).record("upload-input"))
        .await?;
    let input_id = id_from(&input, "upload-input")?;
    let mut body = Map::new();
    body.insert("input_file_id".to_owned(), Value::String(input_id));
    body.insert("endpoint".to_owned(), Value::String(ENDPOINT.to_owned()));
    body.insert(
        "completion_window".to_owned(),
        Value::String(COMPLETION_WINDOW.to_owned()),
    );
    body.extend(extra);
    let created = ctx
        .send(
            Call::post("/v1/batches")
                .json(Value::Object(body))
                .record("create"),
        )
        .await?;
    id_from(&created, "create")
}

/// Waits for a terminal status, then records the batch, its files and their contents.
async fn record_finished(ctx: &mut SideCtx, batch_id: &str) -> Result<Exchange, ScenarioError> {
    ctx.wait_for_batch(Tenant::Primary, batch_id, &TERMINAL)
        .await?;
    let finished = ctx
        .send(Call::get(format!("/v1/batches/{batch_id}")).record("retrieve-finished"))
        .await?;
    if let Some(output_id) = finished.str_at("/output_file_id").map(str::to_owned) {
        ctx.send(Call::get(format!("/v1/files/{output_id}")).record("retrieve-output-file"))
            .await?;
        record_download(ctx, "download-output", &output_id).await?;
    }
    if let Some(error_id) = finished.str_at("/error_file_id").map(str::to_owned) {
        ctx.send(Call::get(format!("/v1/files/{error_id}")).record("retrieve-error-file"))
            .await?;
        record_download(ctx, "download-errors", &error_id).await?;
    }
    Ok(finished)
}

/// Batch creation validation errors.
pub struct BatchesCreateValidation;

#[async_trait]
impl Scenario for BatchesCreateValidation {
    fn name(&self) -> &'static str {
        "batches-create-validation"
    }

    fn summary(&self) -> &'static str {
        "reject invalid batch creation requests"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let input = ctx
            .send(
                upload(
                    "input.jsonl",
                    "batch",
                    jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]),
                )
                .record("upload-input"),
            )
            .await?;
        let input_id = id_from(&input, "upload-input")?;
        let notes = ctx
            .send(
                upload("notes.jsonl", "user_data", b"{\"note\": 1}\n".to_vec())
                    .record("upload-user-data"),
            )
            .await?;
        let notes_id = id_from(&notes, "upload-user-data")?;
        let missing_id = zeroed_id(&input_id, "upload-input")?;

        let valid = json!({
            "input_file_id": input_id,
            "endpoint": ENDPOINT,
            "completion_window": COMPLETION_WINDOW,
        });
        let with = |key: &str, value: Value| {
            let mut body = valid.clone();
            if let Some(map) = body.as_object_mut() {
                map.insert(key.to_owned(), value);
            }
            body
        };
        let without = |key: &str| {
            let mut body = valid.clone();
            if let Some(map) = body.as_object_mut() {
                map.remove(key);
            }
            body
        };
        let many_keys: Map<String, Value> = (0..17)
            .map(|index| (format!("k{index}"), Value::String("v".to_owned())))
            .collect();

        ctx.send(
            Call::post("/v1/batches")
                .raw_json("{\"input_file_id\": ")
                .record("malformed-json"),
        )
        .await?;
        let cases = [
            ("unknown-field", with("bogus_field", json!(true))),
            ("missing-completion-window", without("completion_window")),
            (
                "invalid-completion-window",
                with("completion_window", json!("banana")),
            ),
            ("missing-endpoint", without("endpoint")),
            ("invalid-endpoint", with("endpoint", json!("/v1/bogus"))),
            ("missing-input-file-id", without("input_file_id")),
            (
                "input-file-not-found",
                with("input_file_id", json!(missing_id)),
            ),
            (
                "input-file-wrong-purpose",
                with("input_file_id", json!(notes_id)),
            ),
            (
                "metadata-too-many-keys",
                with("metadata", Value::Object(many_keys)),
            ),
            (
                "metadata-key-too-long",
                with("metadata", json!({"k".repeat(65): "v"})),
            ),
            (
                "metadata-value-too-long",
                with("metadata", json!({"k": "v".repeat(513)})),
            ),
            (
                "output-expires-invalid-anchor",
                with(
                    "output_expires_after",
                    json!({"anchor": "last_active_at", "seconds": 3600}),
                ),
            ),
            (
                "output-expires-too-small",
                with(
                    "output_expires_after",
                    json!({"anchor": "created_at", "seconds": 60}),
                ),
            ),
        ];
        for (step, body) in cases {
            ctx.send(Call::post("/v1/batches").json(body).record(step))
                .await?;
        }

        let one_hour = ctx
            .send(
                Call::post("/v1/batches")
                    .json(with("completion_window", json!("1h")))
                    .record("completion-window-one-hour"),
            )
            .await?;
        if let Some(batch_id) = one_hour.str_at("/id") {
            ctx.send(Call::post(format!("/v1/batches/{batch_id}/cancel")))
                .await?;
        }
        Ok(())
    }
}

/// A batch of successful lines runs to completion.
pub struct BatchesHappyPath;

#[async_trait]
impl Scenario for BatchesHappyPath {
    fn name(&self) -> &'static str {
        "batches-happy-path"
    }

    fn summary(&self) -> &'static str {
        "run a batch to completion and compare the output file line by line"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let lines = [
            completion_line("c-zulu", MODEL, Prompt::Alpha),
            completion_line("c-alpha", MODEL, Prompt::Bravo),
            completion_line("c-mike", MODEL, Prompt::Charlie),
            completion_line("c-bravo", MODEL, Prompt::Delta),
            completion_line("c-yankee", MODEL, Prompt::Echo),
            completion_line("c-charlie", MODEL, Prompt::Foxtrot),
        ];
        let mut extra = Map::new();
        extra.insert(
            "metadata".to_owned(),
            json!({"suite": "difftest", "scenario": "happy-path"}),
        );
        extra.insert(
            "output_expires_after".to_owned(),
            json!({"anchor": "created_at", "seconds": 3600}),
        );
        let batch_id = start_batch(ctx, &lines, extra).await?;
        let finished = record_finished(ctx, &batch_id).await?;

        if let Some(output_id) = finished.str_at("/output_file_id").map(str::to_owned) {
            let output = download(ctx, &output_id, Tenant::Primary).await?;
            let key_order: Vec<Value> = output
                .lines()
                .and_then(|lines| {
                    lines
                        .iter()
                        .find(|line| line.get("custom_id") == Some(&json!("c-zulu")))
                })
                .and_then(|line| line.pointer("/response/body")?.as_object())
                .map(|body| body.keys().cloned().map(Value::String).collect())
                .unwrap_or_default();
            ctx.observe(
                "output-response-body-key-order",
                Value::Array(key_order),
                &[],
                &[],
            )?;
        }

        ctx.send(Call::post(format!("/v1/batches/{batch_id}/cancel")).record("cancel-completed"))
            .await?;
        ctx.send(Call::get("/v1/batches").record("list-batches"))
            .await?;
        Ok(())
    }
}

/// A batch mixing successful lines, an unrouted model and an inference-side 400.
pub struct BatchesMixedResults;

#[async_trait]
impl Scenario for BatchesMixedResults {
    fn name(&self) -> &'static str {
        "batches-mixed-results"
    }

    fn summary(&self) -> &'static str {
        "complete a batch with failed lines and compare output and error files"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let invalid_max_tokens = json!({
            "custom_id": "c-invalid-max-tokens",
            "method": "POST",
            "url": ENDPOINT,
            "body": {"model": MODEL, "prompt": Prompt::Bravo.text(), "max_tokens": -1},
        })
        .to_string();
        let lines = [
            completion_line("c-ok-1", MODEL, Prompt::Charlie),
            completion_line("c-unknown-model", UNKNOWN_MODEL, Prompt::Alpha),
            invalid_max_tokens,
            completion_line("c-ok-2", MODEL, Prompt::Delta),
        ];
        let batch_id = start_batch(ctx, &lines, Map::new()).await?;
        record_finished(ctx, &batch_id).await?;
        Ok(())
    }
}

/// Uploads `lines` and creates a batch for them, recording both under `tag`.
async fn start_invalid(
    ctx: &mut SideCtx,
    tag: &str,
    lines: &[String],
) -> Result<String, ScenarioError> {
    let input = ctx
        .send(upload("input.jsonl", "batch", jsonl(lines)).record(&format!("{tag}-upload")))
        .await?;
    let input_id = id_from(&input, &format!("{tag}-upload"))?;
    let created = ctx
        .send(
            Call::post("/v1/batches")
                .json(json!({
                    "input_file_id": input_id,
                    "endpoint": ENDPOINT,
                    "completion_window": COMPLETION_WINDOW,
                }))
                .record(&format!("{tag}-create")),
        )
        .await?;
    id_from(&created, &format!("{tag}-create"))
}

/// Batches whose input files hold invalid lines.
pub struct BatchesInvalidInput;

#[async_trait]
impl Scenario for BatchesInvalidInput {
    fn name(&self) -> &'static str {
        "batches-invalid-input"
    }

    fn summary(&self) -> &'static str {
        "fail batches whose input has a streaming line, malformed JSON, a duplicate custom_id or a mismatched url"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let streaming = json!({
            "custom_id": "c-stream",
            "method": "POST",
            "url": ENDPOINT,
            "body": {"model": MODEL, "prompt": Prompt::Alpha.text(), "stream": true},
        })
        .to_string();
        let stream_batch = start_invalid(
            ctx,
            "stream",
            &[completion_line("c-ok", MODEL, Prompt::Bravo), streaming],
        )
        .await?;
        let mismatched = json!({
            "custom_id": "c-chat",
            "method": "POST",
            "url": "/v1/chat/completions",
            "body": {"model": MODEL, "messages": [{"role": "user", "content": "hi"}]},
        })
        .to_string();
        let mixed_batch = start_invalid(
            ctx,
            "mixed",
            &[
                completion_line("c-ok", MODEL, Prompt::Charlie),
                "{\"custom_id\": \"c-truncated\"".to_owned(),
                completion_line("c-ok", MODEL, Prompt::Delta),
                mismatched,
            ],
        )
        .await?;
        for (tag, batch_id) in [("stream", stream_batch), ("mixed", mixed_batch)] {
            ctx.wait_for_batch(Tenant::Primary, &batch_id, &TERMINAL)
                .await?;
            let finished = ctx
                .send(
                    Call::get(format!("/v1/batches/{batch_id}")).record(&format!("{tag}-finished")),
                )
                .await?;
            for (field, step) in [("/output_file_id", "output"), ("/error_file_id", "errors")] {
                if let Some(file_id) = finished.str_at(field).map(str::to_owned) {
                    record_download(ctx, &format!("{tag}-download-{step}"), &file_id).await?;
                }
            }
        }
        Ok(())
    }
}

/// Cancelling a batch whose lines are in flight.
pub struct BatchesCancelInProgress;

#[async_trait]
impl Scenario for BatchesCancelInProgress {
    fn name(&self) -> &'static str {
        "batches-cancel-in-progress"
    }

    fn summary(&self) -> &'static str {
        "cancel a running batch and account for every line"
    }

    fn masked_metrics(&self) -> &'static [&'static str] {
        &[
            "model_request_execution_duration_seconds",
            "request_errors_by_model_total",
            "batch_request_prompt_tokens_total",
            "batch_request_generation_tokens_total",
        ]
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        const LINES: usize = 40;
        let lines: Vec<String> = (0..LINES)
            .map(|index| completion_line(&format!("slow-{index:02}"), MODEL, Prompt::Slow))
            .collect();
        let batch_id = start_batch(ctx, &lines, Map::new()).await?;

        let mut targets = vec!["in_progress"];
        targets.extend(TERMINAL);
        let running = ctx
            .wait_for_batch(Tenant::Primary, &batch_id, &targets)
            .await?;
        if running.str_at("/status") != Some("in_progress") {
            return Err(ScenarioError::Precondition(format!(
                "batch reached {} before it was seen in progress",
                running.str_at("/status").unwrap_or("<none>")
            )));
        }

        let cancel = ctx
            .send(Call::post(format!("/v1/batches/{batch_id}/cancel")))
            .await?;
        if cancel.status != 200 {
            return Err(ScenarioError::Precondition(format!(
                "cancel answered {} for a batch seen in progress",
                cancel.status
            )));
        }
        ctx.observe("cancel", cancel.to_value(), &[], &COUNT_MASKS)?;

        ctx.wait_for_batch(Tenant::Primary, &batch_id, &TERMINAL)
            .await?;
        let finished = ctx
            .send(Call::get(format!("/v1/batches/{batch_id}")))
            .await?;
        let mut masks = COUNT_MASKS.to_vec();
        masks.extend(["/body/output_file_id", "/body/error_file_id"]);
        ctx.observe("retrieve-finished", finished.to_value(), &[], &masks)?;

        let mut output_lines = Vec::new();
        if let Some(output_id) = finished.str_at("/output_file_id").map(str::to_owned) {
            let output = download(ctx, &output_id, Tenant::Primary).await?;
            output_lines = output.lines().map(<[Value]>::to_vec).unwrap_or_default();
        }
        let mut error_lines = Vec::new();
        if let Some(error_id) = finished.str_at("/error_file_id").map(str::to_owned) {
            let errors = download(ctx, &error_id, Tenant::Primary).await?;
            error_lines = errors.lines().map(<[Value]>::to_vec).unwrap_or_default();
        }
        let custom_ids: BTreeSet<&str> = output_lines
            .iter()
            .chain(&error_lines)
            .filter_map(|line| line.get("custom_id")?.as_str())
            .collect();
        let error_codes: BTreeSet<&str> = error_lines
            .iter()
            .filter_map(|line| line.pointer("/error/code")?.as_str())
            .collect();
        let error_statuses: BTreeSet<u64> = error_lines
            .iter()
            .filter_map(|line| line.pointer("/response/status_code")?.as_u64())
            .collect();
        let outputs_succeeded = output_lines.iter().all(|line| {
            line.pointer("/response/status_code")
                .and_then(Value::as_u64)
                .is_some_and(|status| (200..300).contains(&status))
        });
        let completed = finished
            .json()
            .and_then(|body| body.pointer("/request_counts/completed")?.as_u64());
        let failed = finished
            .json()
            .and_then(|body| body.pointer("/request_counts/failed")?.as_u64());
        let line_total = output_lines.len() + error_lines.len();
        ctx.observe(
            "cancelled-results",
            json!({
                "every_line_accounted_once": custom_ids.len() == LINES && line_total == LINES,
                "error_codes": error_codes,
                "error_response_statuses": error_statuses,
                "output_lines_all_succeeded": outputs_succeeded,
                "counts_match_files": completed == u64::try_from(output_lines.len()).ok()
                    && failed == u64::try_from(error_lines.len()).ok(),
            }),
            &[],
            &[],
        )?;

        let again = ctx
            .send(Call::post(format!("/v1/batches/{batch_id}/cancel")))
            .await?;
        ctx.observe("cancel-again", again.to_value(), &[], &masks)?;
        Ok(())
    }
}

/// Cancelling a batch before any worker picks it up.
pub struct BatchesCancelBeforeStart;

#[async_trait]
impl Scenario for BatchesCancelBeforeStart {
    fn name(&self) -> &'static str {
        "batches-cancel-before-start"
    }

    fn summary(&self) -> &'static str {
        "cancel a batch right after creation, before it starts"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let lines = [completion_line("c-1", MODEL, Prompt::Alpha)];
        let batch_id = start_batch(ctx, &lines, Map::new()).await?;
        let cancel = ctx
            .send(Call::post(format!("/v1/batches/{batch_id}/cancel")))
            .await?;
        ctx.wait_for_batch(Tenant::Primary, &batch_id, &TERMINAL)
            .await?;
        let finished = ctx
            .send(Call::get(format!("/v1/batches/{batch_id}")))
            .await?;
        if finished
            .json()
            .and_then(|body| body.get("in_progress_at"))
            .is_some_and(|started| !started.is_null())
        {
            return Err(ScenarioError::Precondition(
                "the batch started before the cancel arrived".to_owned(),
            ));
        }
        ctx.observe("cancel", cancel.to_value(), &[], &[])?;
        ctx.observe("retrieve-finished", finished.to_value(), &[], &[])?;
        ctx.send(Call::post(format!("/v1/batches/{batch_id}/cancel")).record("cancel-again"))
            .await?;
        Ok(())
    }
}

/// Cursor pagination over three batches and list parameter validation.
pub struct BatchesListPagination;

#[async_trait]
impl Scenario for BatchesListPagination {
    fn name(&self) -> &'static str {
        "batches-list-pagination"
    }

    fn summary(&self) -> &'static str {
        "page through batches with after cursors, reject invalid list parameters, then let the batches finish"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let input = ctx
            .send(
                upload(
                    "input.jsonl",
                    "batch",
                    jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]),
                )
                .record("upload-input"),
            )
            .await?;
        let input_id = id_from(&input, "upload-input")?;
        let mut batch_ids = Vec::with_capacity(3);
        for index in 1..=3 {
            let step = format!("create-{index}");
            let created = ctx.send(create_batch(&input_id).record(&step)).await?;
            batch_ids.push(id_from(&created, &step)?);
        }

        let walk = walk_pages(ctx, "/v1/batches", 2, &[]).await?;
        let last_id = walk
            .get("ids")
            .and_then(Value::as_array)
            .and_then(|ids| ids.last())
            .and_then(Value::as_str)
            .map(str::to_owned);
        ctx.observe("walk", walk, &["/ids"], &[])?;
        let last_id = last_id.ok_or_else(|| ScenarioError::Missing {
            step: "walk".to_owned(),
            what: "listed batches".to_owned(),
        })?;
        ctx.send(
            Call::get("/v1/batches")
                .query("limit", "2")
                .query("after", last_id)
                .record("page-after-last"),
        )
        .await?;

        let invalid = [
            ("limit-zero", "limit", "0"),
            ("limit-too-large", "limit", "101"),
            ("limit-not-a-number", "limit", "abc"),
            ("after-not-an-id", "after", "not-an-id"),
        ];
        for (step, name, value) in invalid {
            ctx.send(Call::get("/v1/batches").query(name, value).record(step))
                .await?;
        }
        for batch_id in &batch_ids {
            ctx.wait_for_batch(Tenant::Primary, batch_id, &TERMINAL)
                .await?;
        }
        Ok(())
    }
}
