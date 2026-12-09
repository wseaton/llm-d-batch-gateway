# Known gaps

What the Rust batch gateway does not do, has not been shown to do, or does differently from the
Go gateway. Each item says what happens and, where there is one, the workaround.
[upstream-proposals.md](upstream-proposals.md) lists the changes in llm-d-async and praxis that
would close some of them.

## Not supported

- **Redis Sentinel and Redis Cluster.** The Redis producer talks to one standalone server.
  Use a standalone Redis or Valkey, or the `sql` transport.
- **Synchronous dispatch.** Every line goes through llm-d-async; there is no path that calls the
  inference gateway directly, as the Go processor's default `sync` mode does
  ([batch-dispatcher-queue-design.md](../../docs/design/batch-dispatcher-queue-design.md)). An
  llm-d-async processor and its broker are always required.
- **ML-KEM sealing.** `ml-kem-768` and `ml-kem-1024` keys are read and validated, then refused
  at startup, until the `openssl` crate exposes `EVP_PKEY_encapsulate` and
  `EVP_PKEY_decapsulate`. The usable `kem` algorithm is ECDH P-384, which is not post-quantum.
  Use `symmetric` (AES-256-GCM under HKDF-SHA-256) for post-quantum protection at rest.
- **Origin authentication under `kem`.** Anyone who can write the batches table and knows the
  public key can replace sealed headers with ones that open. The worker still forwards only
  allowlisted headers. Use `symmetric` where database writers are not trusted.
- **Schema migrations.** Only files version 1 is upgraded (to 2, filling the usage ledger). Any
  other stored schema version different from the binary's stops startup; a release that changes
  another version needs a manual migration. Writes to the files table from outside the gateway
  leave the usage ledger stale until it is rebuilt (`operations.md`, Storage quota ledger).
- **TLS certificate reload.** Certificates and keys are read at startup; a renewed certificate
  takes a restart.
- **HTTP/2 idle timeout.** An HTTP/2 connection whose client answers keep-alive pings stays
  open indefinitely. `connections.max_connections` bounds how many such connections a listener
  holds.
- **Batch `usage`.** Token usage is not summed onto the Batch object; `usage` is omitted. Token
  totals exist only as `batch_request_prompt_tokens_total` and
  `batch_request_generation_tokens_total` per model.
- **`process_*` metrics, queue depth and alert rules.** The process collector is not enabled,
  the gateway does not export llm-d-async queue depth, and the chart ships dashboards but no
  alert rules. Use container metrics, llm-d-async's own metrics, and the Go chart's rules on the
  identical families ([metrics.md](metrics.md#dashboards-and-alerts)).
- **Readiness of the transport and object store.** `/ready` checks only Postgres and the schema
  versions. A worker that loses Redis or the object store stays ready and retries its steps.

## Not verified

- **GCS.** The GCS store is built and its settings are unit tested, but it has never run
  against a bucket or an emulator.
- **S3 and GCS under praxis.** The praxis end-to-end test and `just praxis-serve` use the
  filesystem store only.
- **A worker alongside the praxis filters.** No test runs the `worker` and `gc` roles against
  tables written by the praxis filters; the praxis difftest runs only scenarios that need no
  worker.
- **Dashboards.** The Grafana dashboards are rendered by `helm unittest` and have not been
  loaded into a running Grafana.
- **Benchmark numbers.** Local results come from containers in one podman VM on a laptop;
  only the Go to Rust ratio under identical conditions means anything
  ([bench README](../difftest/bench/README.md)).

## Behaviour differences from the Go gateway

Every HTTP-visible difference the difftest finds is listed with its reason in
[`allowlist.json`](../difftest/allowlist.json). The ones a client notices:

- **Ids.** `file-<32 hex>`, `batch_<32 hex>` and `batch_req_<32 hex>` instead of UUID-based ids.
- **Line-count validation at ingest.** An upload over `worker.ingest.max_lines` is stored and
  returned as a file; the batch that uses it fails with `too_many_lines` when a worker ingests
  it. Go rejects such an upload with 400.
- **Bodies byte for byte.** Request and response bodies of batch lines are not re-encoded; Go
  sorts their keys.
- **Status codes.** A wrong method on a known path is 405 with `Allow` (Go: 404); cancelling a
  batch that cannot be cancelled is 409 (Go: 400); an `after` cursor naming no object is 404
  (Go: 400 when malformed); an unknown `purpose` filter returns an empty list (Go: 400).
- **Object fields.** `expires_at` is set at creation, `usage` is omitted rather than `null`, an
  uploaded file reports `processed`, `error.param` names the parameter, unknown ids are
  `invalid_request_error`, and `cancelling_at` is kept on a cancelled batch.
- **File deletion.** `DELETE /v1/files/{file_id}` marks the file; the gc role deletes its bytes
  on its next pass. Go deletes the object in the request.

## Operational limits

- **Duplicate inference after a crash.** Requests in flight when a worker dies are submitted
  again under new tokens by the next owner, so they can run twice. The first result recorded for
  a line wins and the output has each line once; the cost is the extra inference.
- **A lost Redis reply can hide a partial rejection.** The submit script sets the enqueue guard
  before it queues the request and Lua does not roll back. If the script fails after the guard
  and its reply is lost, the producer reports `Unknown`, the worker resubmits the same token,
  the guard answers "already enqueued", and the line waits for a result that never comes. The
  batch then ends `expired` at its deadline with that line as `batch_expired`. The `sql`
  transport is transactional and not affected.
- **Lost receive replies delay results.** When the reply of a receive is lost, the results it
  leased are delivered again only after `worker.transport.result_lease_ms` (5 minutes by
  default).
- **Results on `sql` are polled.** The producer checks the result table every
  `worker.transport.poll_interval_ms`; llm-d-async has no notification on insert.
- **Single-tenant upload starts serialize.** Each upload reserves quota in a transaction that
  holds a per-tenant advisory lock with a 1 s lock timeout. Many concurrent uploads from one
  tenant queue on that lock, and one that cannot take it in three attempts answers 500. Other
  tenants are not affected.
- **Store binding.** The files table is bound to the first bucket or directory it is used with.
  Moving to another store needs a new `files.table`.
- **Filesystem store.** Works only with one replica running every role.
- **Startup needs every dependency.** A process exits if Postgres, the byte store or (for a
  worker) the transport is unreachable at startup, and relies on its supervisor to restart it.
- **FIPS.** Crypto, RNG and TLS go through the system OpenSSL, and `cargo deny` bans `ring` and
  `aws-lc-rs`. Pure-Rust hashing still enters through dependencies: `sha2`, `hmac`, `hkdf` and
  `md-5` through `sqlx-postgres` for SCRAM and MD5 password authentication, and `md-5` through
  `object_store`. A strict FIPS boundary needs Postgres authentication that does not use them
  (for example client certificates) and a review of the `object_store` use.

### Embedded in praxis

Details and the configuration that limits each one are in the
[filter README](../crates/praxis-batch-filters/README.md#differences-from-the-standalone-server).

- **Uploads are buffered in memory.** praxis delivers a buffered body only, so each upload is
  held whole (up to `max_buffer_bytes`) before it is parsed. Size the praxis pods for
  concurrent uploads.
- **Downloads lose `Content-Length` and are capped.** praxis strips it from streamed responses
  and sends them chunked; a file larger than `body_limits.max_response_bytes` is cut off after
  the 200 status was sent, so the client sees a truncated body.
- **`http_request_duration_seconds` is a summary.** The praxis Prometheus recorder sets buckets
  only for its own body-size histograms, so the family has quantiles, `_sum` and `_count`, and
  no `_bucket` series.
- **praxis's 413 is not an OpenAI envelope.** A body over the praxis limits gets
  `{"error":"request body too large"}` from praxis, without `x-request-id`, and is not counted in
  the gateway's metrics.
- **No praxis `StateOwner`.** The owner comes from the trusted tenant header; the praxis
  `state_owner` filter cannot be combined with these filters.
