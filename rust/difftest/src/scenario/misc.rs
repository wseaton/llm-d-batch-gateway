//! Scenarios that cut across files and batches: unknown ids, tenancy and routing.

use async_trait::async_trait;
use reqwest::Method;

use crate::client::{Call, Tenant};
use crate::context::{ScenarioError, SideCtx};
use crate::scenario::Scenario;
use crate::scenario::support::{
    MODEL, Prompt, TERMINAL, completion_line, create_batch, id_from, jsonl, upload, zeroed_id,
};

const GARBAGE_ID: &str = "does-not-exist";

/// Every id-addressed endpoint answers 404 for ids that were never issued.
pub struct UnknownIds;

#[async_trait]
impl Scenario for UnknownIds {
    fn name(&self) -> &'static str {
        "unknown-ids"
    }

    fn summary(&self) -> &'static str {
        "answer 404 for well-formed and malformed ids that were never issued"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let input = ctx
            .send(
                upload(
                    "input.jsonl",
                    "batch",
                    jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]),
                )
                .record("upload"),
            )
            .await?;
        let input_id = id_from(&input, "upload")?;
        let created = ctx.send(create_batch(&input_id).record("create")).await?;
        let batch_id = id_from(&created, "create")?;
        let file = zeroed_id(&input_id, "upload")?;
        let batch = zeroed_id(&batch_id, "create")?;

        let calls = [
            (
                "retrieve-unknown-file",
                Call::get(format!("/v1/files/{file}")),
            ),
            (
                "download-unknown-file",
                Call::get(format!("/v1/files/{file}/content")).jsonl(),
            ),
            (
                "delete-unknown-file",
                Call::delete(format!("/v1/files/{file}")),
            ),
            (
                "retrieve-garbage-file",
                Call::get(format!("/v1/files/{GARBAGE_ID}")),
            ),
            (
                "download-garbage-file",
                Call::get(format!("/v1/files/{GARBAGE_ID}/content")).jsonl(),
            ),
            (
                "delete-garbage-file",
                Call::delete(format!("/v1/files/{GARBAGE_ID}")),
            ),
            (
                "retrieve-unknown-batch",
                Call::get(format!("/v1/batches/{batch}")),
            ),
            (
                "cancel-unknown-batch",
                Call::post(format!("/v1/batches/{batch}/cancel")),
            ),
            (
                "retrieve-garbage-batch",
                Call::get(format!("/v1/batches/{GARBAGE_ID}")),
            ),
            (
                "cancel-garbage-batch",
                Call::post(format!("/v1/batches/{GARBAGE_ID}/cancel")),
            ),
        ];
        for (step, call) in calls {
            ctx.send(call.record(step)).await?;
        }
        ctx.send(Call::post(format!("/v1/batches/{batch_id}/cancel")))
            .await?;
        Ok(())
    }
}

/// A second tenant can neither see nor change the first tenant's files and batches.
pub struct CrossTenantIsolation;

#[async_trait]
impl Scenario for CrossTenantIsolation {
    fn name(&self) -> &'static str {
        "cross-tenant-isolation"
    }

    fn summary(&self) -> &'static str {
        "hide one tenant's files and batches from another tenant"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let input = ctx
            .send(
                upload(
                    "input.jsonl",
                    "batch",
                    jsonl(&[completion_line("c-1", MODEL, Prompt::Alpha)]),
                )
                .record("owner-upload"),
            )
            .await?;
        let file_id = id_from(&input, "owner-upload")?;
        let created = ctx
            .send(create_batch(&file_id).record("owner-create"))
            .await?;
        let batch_id = id_from(&created, "owner-create")?;

        let other = [
            (
                "other-retrieve-file",
                Call::get(format!("/v1/files/{file_id}")),
            ),
            (
                "other-download-file",
                Call::get(format!("/v1/files/{file_id}/content")).jsonl(),
            ),
            (
                "other-delete-file",
                Call::delete(format!("/v1/files/{file_id}")),
            ),
            ("other-list-files", Call::get("/v1/files")),
            ("other-create-batch", create_batch(&file_id)),
            (
                "other-retrieve-batch",
                Call::get(format!("/v1/batches/{batch_id}")),
            ),
            (
                "other-cancel-batch",
                Call::post(format!("/v1/batches/{batch_id}/cancel")),
            ),
            ("other-list-batches", Call::get("/v1/batches")),
        ];
        for (step, call) in other {
            ctx.send(call.tenant(Tenant::Secondary).record(step))
                .await?;
        }

        ctx.wait_for_batch(Tenant::Primary, &batch_id, &TERMINAL)
            .await?;
        let finished = ctx
            .send(Call::get(format!("/v1/batches/{batch_id}")).record("owner-retrieve-batch"))
            .await?;
        ctx.send(Call::get(format!("/v1/files/{file_id}")).record("owner-retrieve-file"))
            .await?;
        if let Some(output_id) = finished.str_at("/output_file_id") {
            ctx.send(
                Call::get(format!("/v1/files/{output_id}/content"))
                    .jsonl()
                    .tenant(Tenant::Secondary)
                    .record("other-download-output"),
            )
            .await?;
        }
        Ok(())
    }
}

/// Unknown paths and unsupported methods.
pub struct UnknownRoutes;

#[async_trait]
impl Scenario for UnknownRoutes {
    fn name(&self) -> &'static str {
        "unknown-routes"
    }

    fn summary(&self) -> &'static str {
        "answer unknown paths and unsupported methods with an error"
    }

    async fn run(&self, ctx: &mut SideCtx) -> Result<(), ScenarioError> {
        let calls = [
            ("get-unknown-path", Call::get("/v1/nonexistent")),
            ("put-files", Call::new(Method::PUT, "/v1/files")),
            ("delete-batches", Call::delete("/v1/batches")),
            (
                "post-file-by-id",
                Call::post(format!("/v1/files/{GARBAGE_ID}")),
            ),
        ];
        for (step, call) in calls {
            ctx.send(call.record(step)).await?;
        }
        Ok(())
    }
}
