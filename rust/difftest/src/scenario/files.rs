//! Files API scenarios.

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::client::{Call, FormField, Tenant};
use crate::context::{ScenarioError, SideCtx};
use crate::scenario::Scenario;
use crate::scenario::support::{
    MODEL, Prompt, completion_line, download, id_from, jsonl, upload, walk_pages,
};

/// Upload, retrieve, list with purpose filters, download and delete.
pub struct FilesCrud;

#[async_trait]
impl Scenario for FilesCrud {
    fn name(&self) -> &'static str {
        "files-crud"
    }

    fn summary(&self) -> &'static str {
        "upload, retrieve, list with purpose filters, download and delete files"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let input = jsonl(&[
            completion_line("c-1", MODEL, Prompt::Alpha),
            completion_line("c-2", MODEL, Prompt::Bravo),
        ]);
        let notes = b"{\"note\": \"user data\"}\n".to_vec();

        let batch_file = ctx
            .send(
                upload("difftest-input.jsonl", "batch", input.clone())
                    .record("upload-batch-purpose"),
            )
            .await?;
        let batch_file_id = id_from(&batch_file, "upload-batch-purpose")?;
        let notes_file = ctx
            .send(upload("notes.jsonl", "user_data", notes).record("upload-user-data-purpose"))
            .await?;
        let notes_file_id = id_from(&notes_file, "upload-user-data-purpose")?;

        ctx.send(Call::get(format!("/v1/files/{batch_file_id}")).record("retrieve-batch-purpose"))
            .await?;
        ctx.send(
            Call::get(format!("/v1/files/{notes_file_id}")).record("retrieve-user-data-purpose"),
        )
        .await?;
        ctx.send(
            Call::get("/v1/files")
                .record("list-all")
                .unordered("/body/data")
                .masked("/body/first_id")
                .masked("/body/last_id"),
        )
        .await?;
        ctx.send(
            Call::get("/v1/files")
                .query("purpose", "batch")
                .record("list-purpose-batch"),
        )
        .await?;
        ctx.send(
            Call::get("/v1/files")
                .query("purpose", "user_data")
                .record("list-purpose-user-data"),
        )
        .await?;

        let content = download(ctx, &batch_file_id, Tenant::Primary).await?;
        let lines = content.lines().map(<[Value]>::to_vec);
        ctx.observe(
            "download-batch-purpose",
            content.with_body(json!({
                "lines": lines,
                "byte_identical_to_upload": content.raw == input,
            })),
            &[],
            &[],
        )?;

        ctx.send(
            Call::delete(format!("/v1/files/{notes_file_id}")).record("delete-user-data-purpose"),
        )
        .await?;
        ctx.send(Call::get(format!("/v1/files/{notes_file_id}")).record("retrieve-deleted"))
            .await?;
        ctx.send(
            Call::get(format!("/v1/files/{notes_file_id}/content"))
                .jsonl()
                .record("download-deleted"),
        )
        .await?;
        ctx.send(Call::delete(format!("/v1/files/{notes_file_id}")).record("delete-deleted"))
            .await?;
        ctx.send(Call::get("/v1/files").record("list-after-delete"))
            .await?;
        Ok(())
    }
}

/// Cursor pagination over five files in both orders, and list parameter validation.
pub struct FilesListPagination;

#[async_trait]
impl Scenario for FilesListPagination {
    fn name(&self) -> &'static str {
        "files-list-pagination"
    }

    fn summary(&self) -> &'static str {
        "page through files with after cursors in both orders and reject invalid list parameters"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let content = jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]);
        for index in 1..=5 {
            let step = format!("upload-{index}");
            ctx.send(
                upload(&format!("page-{index}.jsonl"), "batch", content.clone()).record(&step),
            )
            .await?;
        }

        let desc = walk_pages(ctx, "/v1/files", 2, &[]).await?;
        let last_id = desc
            .get("ids")
            .and_then(Value::as_array)
            .and_then(|ids| ids.last())
            .and_then(Value::as_str)
            .map(str::to_owned);
        ctx.observe("walk-default-order", desc, &["/ids"], &[])?;
        let asc = walk_pages(ctx, "/v1/files", 2, &[("order", "asc")]).await?;
        ctx.observe("walk-asc", asc, &["/ids"], &[])?;
        let by_purpose = walk_pages(ctx, "/v1/files", 3, &[("purpose", "batch")]).await?;
        ctx.observe("walk-purpose-batch", by_purpose, &["/ids"], &[])?;

        let last_id = last_id.ok_or_else(|| ScenarioError::Missing {
            step: "walk-default-order".to_owned(),
            what: "listed files".to_owned(),
        })?;
        ctx.send(
            Call::get("/v1/files")
                .query("limit", "2")
                .query("after", last_id)
                .record("page-after-last"),
        )
        .await?;

        let invalid = [
            ("limit-zero", "limit", "0"),
            ("limit-too-large", "limit", "10001"),
            ("limit-not-a-number", "limit", "abc"),
            ("order-invalid", "order", "sideways"),
            ("purpose-invalid", "purpose", "bogus"),
            ("after-not-an-id", "after", "not-an-id"),
        ];
        for (step, name, value) in invalid {
            ctx.send(Call::get("/v1/files").query(name, value).record(step))
                .await?;
        }
        Ok(())
    }
}

/// Upload validation: missing fields, purposes, expiry parameters, size and line limits.
pub struct FilesUploadValidation;

fn text(name: &str, value: &str) -> FormField {
    FormField::Text {
        name: name.to_owned(),
        value: value.to_owned(),
    }
}

fn file(filename: &str, content: Vec<u8>) -> FormField {
    FormField::File {
        name: "file".to_owned(),
        filename: filename.to_owned(),
        content,
    }
}

fn post_form(fields: Vec<FormField>) -> Call {
    Call::post("/v1/files").multipart(fields)
}

#[async_trait]
impl Scenario for FilesUploadValidation {
    fn name(&self) -> &'static str {
        "files-upload-validation"
    }

    fn summary(&self) -> &'static str {
        "reject malformed uploads and honor expires_after, size and line limits"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let valid = jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]);
        let too_many_lines: Vec<String> = (0..101)
            .map(|index| completion_line(&format!("c-{index}"), MODEL, Prompt::Alpha))
            .collect();
        let padding = "x".repeat(21_000);
        let too_large: Vec<String> = (0..50)
            .map(|index| json!({"custom_id": format!("c-{index}"), "pad": padding}).to_string())
            .collect();

        let cases: Vec<(&str, Vec<FormField>)> = vec![
            ("missing-file", vec![text("purpose", "batch")]),
            ("missing-purpose", vec![file("input.jsonl", valid.clone())]),
            (
                "invalid-purpose",
                vec![text("purpose", "bogus"), file("input.jsonl", valid.clone())],
            ),
            (
                "expires-anchor-only",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "created_at"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "expires-invalid-anchor",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "last_active_at"),
                    text("expires_after[seconds]", "3600"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "expires-seconds-not-a-number",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "created_at"),
                    text("expires_after[seconds]", "soon"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "expires-seconds-too-small",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "created_at"),
                    text("expires_after[seconds]", "60"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "expires-seconds-too-large",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "created_at"),
                    text("expires_after[seconds]", "2592001"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "expires-after-one-hour",
                vec![
                    text("purpose", "batch"),
                    text("expires_after[anchor]", "created_at"),
                    text("expires_after[seconds]", "3600"),
                    file("input.jsonl", valid.clone()),
                ],
            ),
            (
                "too-many-lines",
                vec![
                    text("purpose", "batch"),
                    file("lines.jsonl", jsonl(&too_many_lines)),
                ],
            ),
            (
                "too-large",
                vec![
                    text("purpose", "batch"),
                    file("large.jsonl", jsonl(&too_large)),
                ],
            ),
            (
                "empty-file",
                vec![text("purpose", "batch"), file("empty.jsonl", Vec::new())],
            ),
            (
                "not-jsonl",
                vec![
                    text("purpose", "batch"),
                    file("notes.txt", b"hello world\n".to_vec()),
                ],
            ),
        ];
        for (step, fields) in cases {
            ctx.send(post_form(fields).record(step)).await?;
        }
        Ok(())
    }
}
