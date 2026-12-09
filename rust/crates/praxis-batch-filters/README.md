# praxis-batch-filters

Praxis filters that serve the OpenAI Files and Batch APIs from the batch
gateway core services:

| Filter | Routes |
|---|---|
| `batch_gateway_files` | `/v1/files`, `/v1/files/{file_id}`, `/v1/files/{file_id}/content` |
| `batch_gateway_batches` | `/v1/batches`, `/v1/batches/{batch_id}`, `/v1/batches/{batch_id}/cancel` |

praxis-ai reserves the name `openai_files` for its own Files filter, and
praxis panics at startup when two filters share a name. That is why these
filters use the `batch_gateway_` prefix.

The filters serve HTTP only. A `batch-gateway` process with the roles
`worker` and `gc` must run alongside them against the same Postgres database,
tables and byte store. That process ingests and dispatches batches, finalizes
them, and removes expired files.

## Building praxis-ai with this crate

praxis-ai finds filter crates at build time: every dependency of its server
crate that carries `[package.metadata.praxis-filters]` gets its
`register_filters` called. To build it with this crate:

1. Copy a praxis-ai checkout into a writable directory.
2. Pin every `https://github.com/praxis-proxy/praxis` dependency in the
   praxis-ai root `Cargo.toml` to the `rev` this workspace uses for
   `praxis-filter`. If both sides do not resolve to the same praxis source,
   cargo builds two copies of `praxis-filter`, and the registry types do not
   match.
3. Add the crate to `[dependencies]` in praxis-ai `server/Cargo.toml`:
   `praxis-batch-filters = { path = "<this directory>" }`.
4. `cargo build -p praxis-ai-proxy --bin praxis-ai`.

`tests/praxis-ai.sh build` runs these steps in `target/praxis-ai`.
`just praxis-e2e` builds the binary and runs `tests/praxis_e2e.rs` against
it, over a Postgres container. `just praxis-serve` serves the filters on
`127.0.0.1:18280`, so `just difftest --right http://127.0.0.1:18280 --no-metrics`
can compare them with the Go gateway. The metrics comparison does not apply:
praxis filters have no metrics registry of their own (see `docs/metrics.md`).

## Configuration

Each filter entry takes the `api` request limits (`request_timeout`,
`max_json_body_bytes`) and the `tenancy`, `postgres`, `store`, `files`,
`batches` and `sealing` sections of the `batch-gateway` configuration file,
with the same keys and defaults: both read them through the
`batch-gateway-config` crate. See `examples/praxis.yaml`. Praxis has no
environment substitution, so `BATCH_GATEWAY_POSTGRES_URL`,
`BATCH_GATEWAY_S3_SECRET_ACCESS_KEY`, `BATCH_GATEWAY_S3_SESSION_TOKEN` and
`BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` (or their `_FILE` forms) replace the
matching settings, as they do in the binary.

The services start on the first request rather than when the configuration
loads, because praxis builds filters before its runtime exists. While Postgres
or the byte store cannot be reached, requests get a 503 `server_error`, and
the next start is attempted after 5 seconds. Filters of one praxis process
whose service settings are equal share one pool, byte store and set of
services. These are the `postgres`, `store`, `files`, `batches` and `sealing`
sections. A configuration reload keeps them when these sections are unchanged.
When the sections change, the reload builds new services.

- Give each filter a `path_prefix` condition (`/v1/files`, `/v1/batches`).
  Otherwise every request on the chain is buffered before the filters run.
- Put the filters in a top-level chain, not a branch chain. Branch chains
  never get a buffered body.
- Put praxis `request_id` before the filters. The filters echo its id in
  `x-request-id`.
- Do not use the praxis-ai `state_owner` filter with these filters. It strips
  its identity headers before they run. The owner comes from the trusted
  tenant header in `tenancy`.
- Raise `body_limits.max_request_bytes` and `body_limits.max_buffer_bytes`
  to `files.max_file_bytes + files.max_form_overhead_bytes`, and raise
  `body_limits.max_response_bytes` to the largest file served. The praxis
  defaults are 10 MiB, 64 MiB and 10 MiB.

## Differences from the standalone server

| | standalone (`batch-gateway`) | embedded (praxis) |
|---|---|---|
| Upload body | streamed to the byte store as it arrives | buffered whole in memory (`StreamBuffer`), then parsed with `multer` and written to the byte store |
| Body over the limit | 413 OpenAI error envelope | praxis 413 `{"error":"request body too large"}`, without `x-request-id` |
| Download | `content-length` | chunked, no `content-length`; cut at `body_limits.max_response_bytes` |
| Unknown route | 404 OpenAI envelope | passed down the chain; the configuration picks the answer |
| Known path, wrong method | 405 with `Allow` | same |
| `x-request-id` | generated or echoed | echoed from praxis `request_id`; absent without it |
| Owner | trusted tenant header | same (no praxis `StateOwner`) |
| `/health` | served | not served; praxis has `/healthy` and `/ready` on its admin address |
