# Operations

How to run the Rust batch gateway. [architecture.md](architecture.md) explains the moving
parts; [`config.example.yaml`](../crates/batch-gateway/config.example.yaml) lists every key
with its default; [`deploy/README.md`](../deploy/README.md) covers the Helm chart.

```sh
batch-gateway --config /etc/batch-gateway/config.yaml          # or BATCH_GATEWAY_CONFIG
batch-gateway --config /etc/batch-gateway/config.yaml --check  # validate, read keys and certs, connect to nothing
```

Unknown keys are rejected. Durations are whole seconds, except in the `worker` section, where
they are milliseconds (`*_ms`).

## Configuration

What each section needs decided. Everything not named here has a usable default.

| Section | Decide |
|---|---|
| `roles` | Which of `api`, `worker`, `gc` this process runs. `worker` requires a `worker` section. |
| `api` | `listen`; `request_timeout` (408 past it, uploads excepted); `max_json_body_bytes`; `shutdown_delay` and `shutdown_timeout` against the orchestrator's grace period; `connections` and `tls` (below). |
| `observability` | `listen` (must differ from `api.listen`); `readiness_timeout`. |
| `tenancy` | `header` (default `X-MaaS-Username`) set by the trusted proxy in front of the gateway, and `proxy_token_header` (default `X-Gateway-Token`) carrying the proxy's shared token, read from `BATCH_GATEWAY_PROXY_TOKEN` or `BATCH_GATEWAY_PROXY_TOKEN_FILE` and required by the api role. Leave `default_tenant` unset unless every request without the header may share one tenant; setting it turns the token check off. |
| `postgres` | `url`, `ssl_mode` (default `verify-full`), `ssl_root_cert`, `max_connections`. |
| `store` | Exactly one of `filesystem`, `s3`, `gcs`, and its bucket or root; `s3` and `gcs` take a key `prefix`. |
| `files` | `max_file_bytes`, `tenant_quota_bytes`, `upload_timeout`, `default_expires_after` (default 90 days; 0 or less never expires). The abandon and cleanup settings rarely need changing. |
| `batches` | `extra_endpoints`, the completion window range, `pass_through_headers`. |
| `gc` | `interval`, `orphaned_output_grace` (see [Garbage collection](#garbage-collection)). |
| `worker` | `routing` (a queue for every model served), `transport` (kind, URL, `result_queue`), `max_concurrent_batches`, `ingest.max_lines`, `results.spill_threshold_bytes`, `output.default_expires_after_seconds` (default 90 days; 0 or less never expires). `batch_notifications` (default on) and, on `sql`, `transport.result_notifications` (default off) add Postgres `LISTEN` sessions that cut claim, cancel and result latency below the poll intervals. |
| `logging`, `tracing` | `format` (`json` or `text`), `level` (`RUST_LOG` replaces it); `otlp_endpoint`, `service_name`, `sampler` (see [Tracing](#tracing)). |
| `sealing` | Scheme and keys (see [Sealing keys](#sealing-keys)). |

## Secrets

Each variable replaces one setting; `VARIABLE_FILE` names a file holding the value instead (one
trailing newline removed). Setting both forms is an error, and a store or transport secret needs
the matching kind in the file.

| Variable | Setting |
|---|---|
| `BATCH_GATEWAY_POSTGRES_URL` | `postgres.url` |
| `BATCH_GATEWAY_S3_SECRET_ACCESS_KEY` | `store.s3.secret_access_key` |
| `BATCH_GATEWAY_S3_SESSION_TOKEN` | `store.s3.session_token` |
| `BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` | `store.gcs.service_account_key` |
| `BATCH_GATEWAY_WORKER_REDIS_URL` | `worker.transport.url` (kind `redis`) |
| `BATCH_GATEWAY_WORKER_SQL_URL` | `worker.transport.url` (kind `sql`) |

S3 and GCS also read the provider's standard variables (`AWS_*`, `GOOGLE_*`); S3 falls back to
the AWS credential chain when `access_key_id` is unset. Connection errors never print the
Postgres URL or its credentials.

## Sealing keys

Pass-through headers are sealed at rest by default. With `sealing.enabled: true` and no key, the
process refuses to start. Key formats, the envelope and the security properties of each scheme
are in the rustdoc of [`batch_gateway_core::sealing`](../crates/batch-gateway-core/src/sealing.rs).

- **`symmetric`** (default): a keyring of 256-bit keys, each read from `file` or `env`, never
  from the configuration file. Generate one with `openssl rand -hex 32 > k1.key && chmod 600
  k1.key`. Every key opens; `active_key` seals. This scheme authenticates origin.
- **`kem`**: sealing needs only `public_key_file`, opening needs the private key. The only usable
  algorithm is `ecdh-p384`; `ml-kem-768` and `ml-kem-1024` keys are read and validated, then
  refused at startup. `kem` does not authenticate origin, so anyone who can write the batches
  table and knows the public key can plant headers that open (the worker still applies the
  allowlist).

Which process needs what: the `api` role seals, the `worker` role opens, `gc` needs no key.

Rotate in this order:

1. Add the new key to every opener (worker processes) and roll them out.
2. Make it `active_key` on the API processes and roll them out.
3. Remove the old key only when no stored envelope names it. Headers are cleared at terminal
   status, so wait for every batch created before step 2 to finish (at most
   `batches.max_completion_window` plus finalization).

What failure looks like: an envelope naming a key the worker does not hold, or one that fails
authentication, is not retried. A `validating` batch fails with error code
`pass_through_headers_unavailable`; in a batch already running (after a takeover), every line
not yet submitted ends with that code in the error file. Activating a key on the API before the
workers hold it fails every batch created in between. A transient OpenSSL failure is retried. Turning sealing on after running with it off
fails batches whose headers were stored in plaintext unless `accept_plaintext: true` is set
until they are gone; the process logs a warning while it is set.

## Listeners and TLS

Both listeners take the same `connections` and `tls` keys.

- `connections.max_connections` (1024): connections served at once; more wait in the kernel
  accept backlog.
- `connections.header_read_timeout` (30 s): time to send a complete request head, also the
  HTTP/1.1 idle timeout.
- `connections.http2_keep_alive_interval` and `_timeout` (20 s each): HTTP/2 pings. With the
  interval at 0, an idle HTTP/2 connection stays open until the client closes it; a client that
  answers pings keeps it open either way.
- `tls`: `cert_file`, `key_file`, `min_version` (`"1.2"` or `"1.3"`), `client_ca_file` for
  mutual TLS, `handshake_timeout`. TLS is OpenSSL; ALPN offers `h2` and `http/1.1`. Files are
  read at startup: restart to use a renewed certificate.

Request limits: JSON bodies over `api.max_json_body_bytes` get 413; an upload whose
`Content-Length` exceeds `files.max_file_bytes + files.max_form_overhead_bytes` gets 413 before
it is read, and a file part that crosses `files.max_file_bytes` gets 400 (`param: file`) as soon
as it does. Uploads are bounded by `files.upload_timeout`, other requests by
`api.request_timeout`.

## Readiness and shutdown

The observability listener serves `GET /health` (liveness), `GET /ready` and `GET /metrics`. The
API listener also answers `GET /health`. `/ready` returns 200 when Postgres answers within
`observability.readiness_timeout` and every schema the process uses has its version row; it
does not check Redis, the llm-d-async schema or the object store.

Startup connects to Postgres, opens the byte store and applies the schema; a worker also opens
its transport. Any failure exits the process, so it restarts until its dependencies are up.

On SIGTERM or SIGINT:

1. `/ready` returns 503 at once; both listeners keep accepting for `api.shutdown_delay`.
2. The roles stop. Listeners stop accepting and drain in-flight requests, the worker releases
   every batch it owns so another replica claims it at once, and a gc pass in progress is
   abandoned. All of this, and uploads whose client went away, get `api.shutdown_timeout`.
3. The observability listener stops and the process exits, non-zero if anything did not drain.

Set the orchestrator's grace period above `shutdown_delay + shutdown_timeout`.

## Scaling

- **api** is stateless. Scale freely behind a load balancer.
- **worker** replicas share batches through Postgres leases. Each works on up to
  `worker.max_concurrent_batches` batches and runs `worker.results.collectors` receive loops on
  the shared result route. Inference concurrency is set by llm-d-async (`--concurrency`), not by
  the gateway.
- **gc** needs one replica. Cleanup of a file row is leased (`files.cleanup_lease`), so a second
  replica does no harm.
- The filesystem store works only with every role in one process on one replica and a
  persistent volume.

Leases: `worker.lease_ttl_ms` (60 s) is how long a dead worker holds its batches;
`lease_renew_interval_ms` must be under half of it. A lower TTL means faster takeover, and the
shorter renew interval it needs means more Postgres writes.

## What to monitor

Every family is defined in [metrics.md](metrics.md). Signals that mean something is wrong:

| Metric | Bad value | Likely cause |
|---|---|---|
| `jobs_processed_total{result="failed"}` | rising | Permanent step failures; look for `batch step failed for good` in logs |
| `jobs_processed_total{result="lost_ownership"}` | non-zero | Lease renewals failing: Postgres slow or the worker stalled past `lease_ttl_ms` |
| `job_queue_wait_duration_seconds` | growing with `active_workers` equal to `total_workers` | Workers saturated; add replicas or raise `max_concurrent_batches` |
| `batch_job_e2e_latency_seconds_count{status="expired"}` | rising | Batches not finishing in their window: llm-d-async or the model servers too slow |
| `batch_gateway_worker_submits_unknown_total` | rising | Transport unreachable or timing out |
| `batch_gateway_worker_submits_rejected_total` | non-zero | The transport refuses requests; lines fail with `dispatch_failed` once attempts are used up |
| `batch_gateway_worker_lines_failed_unrouted_total` | non-zero | Clients name a model missing from `worker.routing` |
| `batch_gateway_worker_results_unparsable_total` | non-zero | llm-d-async writing results the producer cannot read (version skew) |
| `batch_gateway_worker_results_discarded_total` | steady rate | Duplicate deliveries or results of replaced tokens, usually after takeovers |
| `batch_gateway_worker_pass_through_headers_dropped_total` | non-zero | Stored headers no longer on `batches.pass_through_headers` |
| `batch_gateway_worker_listener_connected` | 0 for more than a few seconds | The worker cannot hold its `LISTEN` session; it polls, so claims, cancellations and (with `result_notifications`) results wait for their poll intervals |
| `request_errors_by_model_total` | rising for one model | That model's server failing |
| `batch_gateway_gc_runs_total{result="error"}` | non-zero | A sweep failing; it retries next pass |
| `batch_gateway_gc_items_total{outcome="deferred"}` | rising | File byte deletion failing in the object store |
| `file_storage_operations_total{status="exhausted"}` | non-zero | Object store transient failures left after the client's retries |
| `http_requests_total{status="503"}` | non-zero | Postgres pool exhausted or unreachable |

The gateway does not export llm-d-async queue depth or `process_*` metrics; use llm-d-async's
own metrics and container metrics.

## Tracing

With `tracing.otlp_endpoint` set (plaintext OTLP gRPC), the process exports spans under
`tracing.service_name`; the chart names them `batch-gateway-api`, `batch-gateway-worker` and
`batch-gateway-gc`. `tracing.sampler.kind` is `always_on` (default), `parent_based_ratio` (follow
a sampled parent, otherwise keep `ratio` of new traces) or `ratio` (keep `ratio` of traces,
ignoring the parent). How the context travels is in
[architecture.md](architecture.md#trace-context).

- The context is stored on every batch whether or not spans are exported, so a gateway without
  an endpoint still passes the client's trace id to llm-d-async and the model servers.
- Spans are created at `info`. A `level` or `RUST_LOG` that turns `info` off for the gateway
  crates turns the API and worker spans off too; propagation then falls back to the stored
  client context.
- Each hop samples on its own. The endpoint picker defaults to `parentbased_traceidratio` at 0.1
  and vLLM and llm-d-async to the OTel SDK defaults (`parentbased_always_on`); a parent-based hop
  keeps a trace only when the gateway marked it sampled. `always_on` and `ratio` ignore the
  client's sampled flag; with export on, the hops after the gateway follow the gateway's
  decision, and with it off, the client's.
- Per hop, to see the whole trace: llm-d-async needs `OTEL_EXPORTER_OTLP_ENDPOINT` (without it,
  it neither exports nor extracts, and forwards our header unchanged); the endpoint picker needs
  `--tracing=true` (chart `router.tracing.enabled`); vLLM needs `--otlp-traces-endpoint` and
  records one `llm_request` span per request. Working settings:
  [`deploy/e2e`](../deploy/e2e) (gateway variant).
- Batches created before the upgrade to batches schema 2 have no stored context; their worker
  spans start new traces.

## Flow control through the endpoint picker

The worker leaves admission and fairness to the llm-d-router endpoint picker in front of the
model servers. Per route (`worker.routing.models.*` or `default_route`), `inference_objective`
names an InferenceObjective; the worker sends it as `x-llm-d-inference-objective` and, with
`fairness_id_from_tenant` (default), the batch tenant as `x-llm-d-inference-fairness-id`. These
are set after the pass-through headers, and the allowlist refuses both names, so a client cannot
change its band or flow.

What the endpoint picker needs for batch traffic:

- The `flowControl` feature gate, a priority band for the batch objective (for example -10)
  with `round-robin-fairness-policy` so tenants share it, and a queue TTL under llm-d-async's
  `--request-timeout` (default 5m). The default fairness policy is `global-strict`, which serves
  flows in arrival order and lets one tenant's large batch hold everyone else back.
- llm-d-async `--concurrency` well above the pool's dispatch capacity. llm-d-async drains its
  queue earliest deadline first, so tenants interleave only among requests waiting in the
  endpoint picker at the same time.
- InferencePool `failureMode: FailClose` if fairness must hold: under `FailOpen` an unreachable
  endpoint picker lets requests through unqueued.

What shedding looks like: a request rejected for capacity or a per-flow limit gets 429
`rejected-saturated` or `rejected-flow-limit`, one whose queue TTL ran out 429
`rejected-ttl-expired`, and one with no endpoints 503 `rejected-no-endpoints` (header
`x-llm-d-request-dropped-reason`). llm-d-async retries 429 and 5xx with backoff until the
request's deadline, which is the batch's `expires_at`, so shedding delays lines rather than
failing them. A line still refused when the batch expires ends in the error or output file with
`batch_expired` or the last 429 or 503 response. Watch
`llm_d_epp_flow_control_requests_total{outcome=~"Rejected.*|Evicted.*"}`, the queue size and
wait per `fairness_id`, and llm-d-async's retry counters; a steady rejection rate means every
retry costs an llm-d-async round trip and an admission. The worker does not send
`x-llm-d-slo-ttft-ms` ([known-gaps.md](known-gaps.md)).

## Garbage collection

The `gc` role runs every `gc.interval` seconds:

- `files`: marks expired files for deletion, fails uploads pending longer than
  `files.abandon_after`, then leases cleanup rows (`files.cleanup_lease`), deletes their bytes
  and purges them, `files.reap_batch_size` rows per step. A deleted file's bytes go here, not in
  the `DELETE` request. Quota is released at purge.
- `stranded_ledgers` (needs a `worker` section): deletes ledger rows and spilled bodies of
  terminal batches whose owner did not, `gc.worker_sweep_limit` batches per pass.
- `orphaned_outputs` (needs a `worker` section): for finalization attempts older than
  `gc.orphaned_output_grace`, deletes output and error files the batch does not reference.

Grace constraints, checked at startup: `gc.orphaned_output_grace` greater than
`files.system_write_timeout`; `files.abandon_after` at least `upload_timeout +
reconciliation_timeout + abandon_margin` and at least `system_write_timeout + abandon_margin`.

## llm-d-async

The producer is wire-compatible with llm-d-async v1.1.0 and is tested against the
`ghcr.io/llm-d/llm-d-async:v1.1.0` image. Run the processor with:

- `--transport=redis-sortedset` or `--transport=sql`, matching `worker.transport.kind`, and a
  `--transport-config-file` whose queues include every queue named in `worker.routing`
  (`models.*.queue`, `default_route.queue`), each with `igw_base_url` pointing at the inference
  gateway or model server. The gateway sets each request's path from the batch endpoint.
- No `result_queue_name` on any queue entry: it overrides the result route the gateway stamps on
  each request, and results then go where the gateway does not read. The top-level
  `result_queue_name` is only a fallback and may equal `worker.transport.result_queue`.
- `--request-timeout` (default 5m) bounds one inference request; raise it for long generations.
- `--concurrency` (default 64 per pool) is the dispatch concurrency.
- Kubernetes client configuration (in-cluster service account or a kubeconfig) even with
  `--metrics-endpoint-auth=false`: the processor exits at startup without one. No RBAC is needed
  with auth off.

Working manifests: [`deploy/e2e/manifests`](../deploy/e2e/manifests).

Transport requirements:

- **redis**: standalone Redis or Valkey; Sentinel and Cluster are not supported. Use
  `maxmemory-policy noeviction`, since evicting queue, guard or result keys loses requests or
  results. `rediss://` for TLS.
- **sql**: the processor owns the schema and migrates it at startup, so start and upgrade
  llm-d-async before the gateway worker; the producer refuses a schema older than version 2. It
  may share the gateway's Postgres server; use a separate database.

## Postgres

- Version 13 or newer; older servers are refused at schema initialization.
- Connections per process: `postgres.max_connections` (default 10), one pool shared by every
  role in the process. A worker on the `sql` transport adds one pool per distinct request queue
  in `worker.routing`, each up to `worker.transport.max_connections` (default 8). A worker
  process holds one more connection to the gateway database for `worker.batch_notifications`
  (`application_name` `batch-gateway-batch-listener`) and, with
  `worker.transport.result_notifications`, one more to the transport database. Budget the
  server's `max_connections` for every replica plus the llm-d-async processor.
- Batch create and cancel run `pg_notify` in their transactions, whether or not a worker
  listens. Postgres takes a database-wide lock on its notification queue while such a
  transaction commits, so their commits are serialized with each other (not with other
  transactions). A connection pooler in transaction mode must not sit
  between the worker and Postgres, since `LISTEN` needs a session.
- Timeouts are set per transaction: API statements run with `statement_timeout` 30 s and
  `lock_timeout` 1 s, worker statements with 60 s and 5 s, schema initialization with a 30 s
  lock timeout. Retryable failures (serialization, lock timeouts, cancelled statements,
  failover) get up to three attempts on the API path; the worker retries with backoff
  within `step_retry_budget_ms`.
- `ssl_mode` defaults to `verify-full`: give `ssl_root_cert` for a private CA, or lower the mode.

### Storage quota ledger

A tenant's usage is `sum(bytes)` over its rows of the files table (`files.table`, default
`batch_gateway_files`) in every state, and is kept in the ledger table `<files.table>_usage`:
every gateway statement that changes a row's bytes appends the change there, and a reservation
reads the ledger, not the rows. A write to the files table from outside the gateway (a manual
`UPDATE` or `DELETE`, a restore of the files table alone, a process of an older release still
running) does not touch the ledger, and the tenant's quota is off by the difference until the
ledger is rebuilt. Rebuild one tenant's ledger, with the gateway running, under the tenant's
quota lock:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('batch-gateway-files-quota'),
       hashtext(('batch_gateway_files'::regclass::oid)::text || ':' || 'TENANT'));
WITH cleared AS (DELETE FROM batch_gateway_files_usage WHERE tenant_id = 'TENANT')
INSERT INTO batch_gateway_files_usage (tenant_id, bytes)
SELECT 'TENANT', sum(bytes)::bigint FROM batch_gateway_files
WHERE tenant_id = 'TENANT' HAVING sum(bytes) <> 0;
COMMIT;
```

To rebuild every tenant, stop every process using the files table (`api` and `gc` roles, praxis
filters, `worker` roles), then run `DELETE FROM batch_gateway_files_usage` and
`INSERT INTO batch_gateway_files_usage (tenant_id, bytes) SELECT tenant_id, sum(bytes)::bigint
FROM batch_gateway_files GROUP BY tenant_id HAVING sum(bytes) <> 0` in one transaction.

## Object store

- One bucket (or directory) holds input files, output and error files, and, under
  `worker.results.spill_prefix`, a copy of each running batch's input file and spilled bodies.
  Every role and the praxis filters must use the same one. Size the bucket for one extra copy of
  every running batch's input; it is deleted when the batch ends.
- File objects are stored under Go's layout, `[<prefix>/]t-<61 hex digits>/<file id><ext>`.
  `store.s3.prefix` and `store.gcs.prefix` put every object of the gateway under one key prefix.
- The files table is bound to the first store it is used with (`s3://bucket[/prefix]`,
  `gs://bucket[/prefix]` or `file://<root>`); a process configured with another store or prefix
  refuses to start. To move stores, use a new `files.table`.
- Buckets must be unversioned, or deleted files keep their bytes. Add a lifecycle rule that
  aborts incomplete multipart uploads; a crash mid-write leaves parts behind.
- Client timeouts and retries are under `store.s3.client` and `store.gcs.client`.

## Upgrades and schema versions

Each table group carries a version: files 2, batches 3, worker tables 2. Startup creates
missing tables and indexes (`CREATE ... IF NOT EXISTS`), checks every existing table against
its expected columns and keys, and stamps the version on first use. Files version 1 (no usage
ledger) is upgraded at startup in the same transaction: the ledger is created and filled with
each tenant's `sum(bytes)`, then the version is set to 2. Stop every process of the older
release before the first process of the new one starts; one still running after the upgrade
changes rows without the ledger (see [Storage quota ledger](#storage-quota-ledger)). Batches
version 1 is upgraded the same way: the nullable `traceparent` and `tracestate` columns and
their check are added, existing rows keep no trace context, and the version is set to 2. A
process of the older release that is already running keeps working against the upgraded table
(the batches it creates carry no trace context) but cannot start again. Batches version 1 or 2
gets the `takeovers` column (0 for existing rows) and moves to 3. Worker tables version 1 gets
the ledger's `prefix_hash`, `line_offset` and `line_length` columns and the dispatch order index,
and moves to 2; lines ingested before the upgrade keep no prompt hash and are read from the
input file itself, so a batch in flight across the upgrade finishes in ordinal order. A worker
of the older release still running after the upgrade keeps working, but its claims count no
takeovers and the lines it ingests carry no prompt hash; it cannot start again. Any other
stored version different from the one the binary writes stops startup with `schema version
mismatch`; an existing table missing a column or key stops it with a table contract error.
Concurrent starts serialize on a schema lock, so the upgrade runs once and rolling restarts
within one version are safe.

## Embedded in praxis

The `batch_gateway_files` and `batch_gateway_batches` filters serve the HTTP API inside
praxis-ai; [the filter README](../crates/praxis-batch-filters/README.md) covers building,
configuration and every behaviour difference. What runs where:

- praxis-ai: the two filters, each with the `api` limits and the shared sections (`tenancy`,
  `postgres`, `store`, `files`, `batches`, `sealing`), plus praxis `request_id` and
  `trace_context` before them.
- `batch-gateway` with roles `worker` and `gc` (chart: `deployments.api.enabled: false`) against
  the same Postgres database and tables, the same store, and keys that open what the filters
  seal.
- llm-d-async and its broker, as above.

Raise praxis `body_limits.max_request_bytes` and `max_buffer_bytes` to at least
`files.max_file_bytes + files.max_form_overhead_bytes`, and `max_response_bytes` to the largest
file served. Uploads are buffered whole in memory, so size the praxis pods for concurrent
uploads at `max_file_bytes` each. Services start on the first request; while Postgres or the
store is unreachable requests get 503 and the next start is tried after 5 seconds. API metrics
appear on the praxis admin `/metrics`; worker and gc metrics on the `batch-gateway` process.
