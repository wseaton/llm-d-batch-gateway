# Architecture

The Rust batch gateway serves the OpenAI Files (`/v1/files`) and Batch (`/v1/batches`) APIs and
runs every batch line through llm-d-async. It never calls an inference server itself. Postgres
holds all coordination state, an object store holds all file bytes, and llm-d-async carries
requests to the model servers and results back.

One code base has two HTTP front ends: the `batch-gateway` binary, and praxis filters
embedded in praxis-ai. The worker and gc roles always run in the binary.

## Components

```text
  clients (OpenAI SDK), behind a proxy that sets the trusted tenant header
        │
        ├──────────────────────────────────────────┐ (embedded deployments)
        ▼                                          ▼
  ┌──────── batch-gateway process ────────┐   ┌──── praxis-ai ───────────┐
  │ api     axum adapter over core::api   │   │ batch_gateway_files      │
  │ worker  claim, ingest, dispatch,      │   │ batch_gateway_batches    │
  │         collect, finalize             │   │ (HTTP API only)          │
  │ gc      files, stranded ledgers,      │   └────────────┬─────────────┘
  │         orphaned outputs              │                │ same tables,
  └───┬───────────────┬───────────────┬───┘                │ same store
      │               │               │                    │
      ▼               ▼               │                    │
  ┌────────┐   ┌──────────────┐       │                    │
  │Postgres│   │ object store │◀──────┼────────────────────┤
  └────────┘   └──────────────┘       │                    │
      ▲                               │                    │
      └───────────────────────────────┼────────────────────┘
                                      ▼
                        llm-d-async transport (Redis or SQL)
                              │ requests        ▲ results
                              ▼                 │
                        llm-d-async processor ──┘
                              │
                              ▼
                        inference gateway, model servers
```

## Crates

| Crate | Depends on (workspace) | Role |
|---|---|---|
| [`batch-gateway-core`](../crates/batch-gateway-core/src/lib.rs) | none | Wire contracts, domain models, `FileService` and `BatchService`, catalog, ledger, ownership and byte store traits, the transport-neutral API (`api`), object store byte stores, sealing |
| [`batch-gateway-postgres`](../crates/batch-gateway-postgres/src/lib.rs) | core | sqlx implementations of the catalogs, ledger and ownership, schema |
| [`batch-gateway-config`](../crates/batch-gateway-config/src/lib.rs) | core, postgres | Shared configuration sections, secret overrides, service construction |
| [`llm-d-async-producer`](../crates/llm-d-async-producer/src/lib.rs) | none | `Producer` trait, Redis sorted-set and SQL producers, wire types |
| [`batch-gateway-worker`](../crates/batch-gateway-worker/src/lib.rs) | core, producer | Worker and its gc sweeps, written against core traits |
| [`batch-gateway`](../crates/batch-gateway/src/lib.rs) | config, core, postgres, worker | Binary: axum adapter, listeners, roles, metrics, tracing |
| [`praxis-batch-filters`](../crates/praxis-batch-filters/src/lib.rs) | config, core | praxis adapter of the same API |

Dependencies point inward. Core has no web framework and no database driver: it defines the
traits, and the Postgres crate implements them. HTTP semantics live in core
([`api`](../crates/batch-gateway-core/src/api.rs)): route matching, owner resolution and one
method per operation returning a neutral response. The binary and the praxis filters only
translate request and response types. Both read the shared sections through
`batch-gateway-config`, so a filter entry and the binary's file use the same keys and defaults.
The worker crate does not depend on Postgres; the binary passes it the Postgres catalog behind
`BatchOwnership` and `BatchLedger`.

## Roles

`roles` in the configuration file picks any combination of `api`, `worker` and `gc` for one
process ([`app.rs`](../crates/batch-gateway/src/app.rs)). Every role in a process shares one
Postgres pool, one byte store and one metrics registry. Every process serves `/health`,
`/ready` and `/metrics` on the observability listener.

- `api` validates and records files and batches. It never processes a batch.
- `worker` claims batches and drives each to a terminal status, and runs the result collectors.
- `gc` deletes expired, deleted and abandoned files, and, when the process also has a `worker`
  section, sweeps what crashed workers left behind.

## Storage

Postgres is the only coordination store; there is no Kubernetes API dependency and no other
lock service. Table names derive from `files.table` and `batches.table`:

| Table | Holds |
|---|---|
| files (`batch_gateway_files`) | One row per file with its lifecycle state, storage key and cleanup lease; a usage ledger (`_usage`) for tenant quota; a store binding (`_store_binding`) |
| batches (`batch_gateway_batches`) | One row per batch: status, timestamps, counts, file ids, sealed pass-through headers, the trace context (`traceparent`, `tracestate`, unsealed), the lease (`worker_id`, `lease_expires_at`, `epoch`) and the count of `takeovers` |
| ledger (`<batches>_req`) | One row per input line: ordinal, byte offset and length in the input copy, `custom_id`, request id, model, system prompt hash, state, token, attempts, and the outcome (status code, inline body or spill key, error) |
| attempts (`<batches>_fin`) | One row per finalization attempt, keyed by batch and epoch |

`batch-gateway migrate` creates and changes these tables through numbered migrations, recorded
per pair of files and batches tables in `batch_gateway_migrations`
([`migrations.rs`](../crates/batch-gateway-postgres/src/migrations.rs)); serving processes only
read the latest number and refuse a schema they cannot serve. The store binding records
which bucket or directory the file catalog belongs to, so a catalog never serves rows whose
bytes live in another store, including its key `prefix`.

The object store holds uploaded input files and the output and error files the worker writes,
under Go's layout `[<prefix>/]t-<first 61 hex digits of SHA-256 of the tenant>/<file id><ext>`
(the extension of the uploaded filename, `.jsonl` when it has none). The worker adds a copy of
each batch's input file under `<spill_prefix>/<batch id>/input` and response bodies over
`worker.results.spill_threshold_bytes` (default 256 KiB) under
`<spill_prefix>/<batch id>/<request id>/<random>`
([`spill.rs`](../crates/batch-gateway-worker/src/spill.rs)).

## How a batch flows

1. **Create.** `POST /v1/files` reserves the upload's size in the tenant's quota with a pending
   row, streams the upload into the byte store and commits the file row with its actual size
   (see [operations.md](operations.md#storage-quota-ledger)).
   `POST /v1/batches` checks the input file, endpoint and completion window, seals the
   pass-through headers, records the trace context (see [Trace context](#trace-context)), and
   inserts the batch as `validating` with `expires_at = created_at + completion_window`.
2. **Claim.** A worker claims claimable batches, earliest `expires_at` first, with
   `FOR UPDATE SKIP LOCKED`. A batch is claimable when it is not terminal and has no live lease.
   A claim sets `worker_id`, a lease of `worker.lease_ttl_ms` on the database clock, and
   increments `epoch`. The worker renews every `worker.lease_renew_interval_ms`
   ([`worker.rs`](../crates/batch-gateway-worker/src/worker.rs),
   [`ownership.rs`](../crates/batch-gateway-core/src/batches/ownership.rs)). The worker tries a
   claim every `worker.claim_interval_ms`, and at once when a batch is created (see
   [Notifications](#notifications)).
3. **Ingest.** The worker copies the input file into the byte store under
   `worker.results.spill_prefix`, so deleting or expiring the file mid-run does not affect the
   batch, then reads the copy, validates every line (line count and size, JSON object, unique
   `custom_id`, `POST` to the batch endpoint, object `body`, no `stream: true`) and records the
   lines in the ledger as `pending`, each with the FNV-32a hash of its first non-empty system
   message.
   Line request ids are `batch_req_<32 hex>` derived from the batch id and `custom_id`, so a
   repeated ingest after a crash writes the same rows. A valid file moves the batch to
   `in_progress`; an invalid one to `failed` with the errors.
4. **Dispatch.** Lines go out in chunks ordered by model, then system prompt hash, then
   ordinal, so requests sharing a prompt prefix reach the model servers together, as in Go
   ([`dispatch.rs`](../crates/batch-gateway-worker/src/dispatch.rs)). Each line gets a fresh
   request token, persisted (`assigned`) before the request is submitted under it; a confirmed
   submit moves the line to `enqueued`. The request queue comes from `worker.routing` by the
   `model` in the line body; a line with no route fails with `model_not_found`. Every request
   carries the batch deadline, the opened pass-through headers, the
   `x-llm-d-inference-objective` header of its route, by default the tenant as
   `x-llm-d-inference-fairness-id`, and the trace context. Bodies are carried byte for byte.
5. **Collect.** Every worker replica runs collectors on the one result route of the deployment
   (`worker.transport.result_queue`), independent of which replica owns the batch
   ([`collector.rs`](../crates/batch-gateway-worker/src/collector.rs)). A receive leases results;
   the collector writes them to the ledger in one transaction and acknowledges them after the
   commit, renewing the leases while it writes. A result lands only on a line that still holds
   its token and is not `done`, so duplicates and results of replaced tokens are discarded.
6. **Finalize.** When no line is unfinished the owner moves the batch to `finalizing`, records a
   finalization attempt, writes the output file (every line the model server answered,
   whatever the status code) and error file (every line without a response) in input order, and finishes as `completed`
   ([`finalize.rs`](../crates/batch-gateway-worker/src/finalize.rs)). It then deletes the
   spilled bodies and ledger rows.

The ledger states are drawn in [`ledger.rs`](../crates/batch-gateway-core/src/batches/ledger.rs).

## Dispatch through llm-d-async

The producer ([`llm-d-async-producer`](../crates/llm-d-async-producer/src/producer.rs)) speaks
the llm-d-async v1.1.0 wire protocol on two transports:

- `redis`: each request queue is a sorted set scored by deadline; results arrive on a list per
  result route and are received under a lease held in keys next to it. Submit and receive are
  pipelined. Standalone Redis or Valkey only.
- `sql`: requests are rows in the llm-d-async Postgres schema, which the llm-d-async processor
  owns and migrates; results are leased through its `async_claim_results` and
  `async_ack_result` functions.

The worker opens one producer per distinct queue in `worker.routing` and stamps every request
with the deployment's result route. A request is identified by `(request id, token)`:
resubmitting the same pair is idempotent while the transport remembers it, and a new token
starts an independent generation. Results are leased, renewed and acknowledged; one left
unacknowledged past `result_lease_ms` is delivered again.

## Batch states

```text
  ═══▶ API write      ───▶ worker write, fenced on batch id, worker, epoch and source status

  POST /v1/batches
        ║
        ▼
   validating ──Start──▶ in_progress ──Finalize──▶ finalizing ──Finish──▶ completed or expired
    │ │ ║ ║                ║                        │
    │ │ ║ ╚═══cancel═══╗   ║ cancel                 └──Abort──▶ failed
    │ │ ║              ▼   ▼
    │ │ ║             cancelling ──Cancel──▶ cancelled
    │ │ ║                  │
    │ │ ║                  └──Abort──▶ failed
    │ │ ╚══cancel, never claimed══▶ cancelled
    │ └──ExpireUnstarted──▶ expired
    └──Fail──▶ failed
```

API writes ([`catalog.rs`](../crates/batch-gateway-core/src/batches/catalog.rs)) are single
conditional statements scoped to the tenant. Cancel of a batch that was never claimed moves it
to `cancelled` at once; any other `validating` or `in_progress` batch moves to `cancelling` for
its owner to finish. `finalizing` and terminal batches answer 409.

Worker writes go through `BatchOwnership::transition`. Each is one statement matching the batch
id, the worker id, the epoch and the expected source status; when no row matches the catalog
reports whether ownership was lost or the status moved, and the worker stops or follows the new
status. Every terminal write also releases the lease and clears the sealed headers.

- **Deadline.** The worker compares the catalog clock from its last renewal with `expires_at`. A
  `validating` batch past it becomes `expired`. An `in_progress` batch has its unfinished lines
  finished with `batch_expired`, their queued requests cancelled at the transport, and is
  finalized; it ends `expired` with output and error files.
- **Cancel.** The owner sees `cancelling` on its next renewal or progress check, finishes
  unfinished lines with `batch_cancelled`, cancels them at the transport, writes the files and
  ends `cancelled`. A batch that never started ends `cancelled` without files.
- **Failure.** Transient step failures are retried with backoff for up to
  `worker.step_retry_budget_ms`. A permanent failure, or the budget running out, finishes the
  remaining lines with `batch_failed` and ends the batch `failed`, with files when they can be
  written ([`batch.rs`](../crates/batch-gateway-worker/src/batch.rs)).

## Crashes and takeover

A worker that cannot renew for a full lease TTL stops working on the batch. Once the lease
lapses another worker claims it with a higher epoch, so every write of the old owner fails its
fence. The new owner resumes from the stored status and the ledger: `done` lines are never run
again. Lines left `assigned` get new tokens before they are resubmitted, because a new owner
cannot tell whether a previous submission under the old token was queued. A request that was
in flight at the crash can therefore run twice; the second result is discarded because the line
no longer holds that token, so the output has each line once.

On shutdown the worker releases its leases (bumping the epoch) so another replica claims the
batches at once instead of waiting for the TTL.

Each claim of a batch whose previous owner's lease lapsed counts a takeover in the `takeovers`
column; a release on shutdown does not. As in Go (`maxRecoveryAttempts`), the claim that would
be the fourth recovery fails the batch instead of resuming it: unfinished lines end with
`batch_failed`, the files are written, and the batch ends `failed` with the error
`processing_failed`, "recovery attempts exhausted after 3".

Finalization records an attempt before it creates files and checks its lease after each file;
an owner that lost the batch deletes the file it just wrote. If a process dies between writing
a file and the terminal write, the gc role finds the attempt after `gc.orphaned_output_grace`
and deletes the files the batch does not reference
([`gc.rs`](../crates/batch-gateway-worker/src/gc.rs)). Ledger rows and spilled bodies of
terminal batches that a crashed owner did not delete are swept by the gc role as well.

## Notifications

Polling stays the source of truth; Postgres `LISTEN`/`NOTIFY` only shortens the waits.

```text
  POST /v1/batches ── INSERT, then pg_notify(batch_gateway_batch_created, id) ──┐  after commit
  POST /v1/batches/{id}/cancel ── UPDATE, then pg_notify(batch_gateway_batch_cancelled, id) ──┐
                                                                            │      │
  worker process: one LISTEN session (BatchListener) ◀──────────────────────┴──────┘
        │ created hint ──▶ claim loop claims now
        └ cancelled hint ─▶ the run owning that batch renews now and sees cancelling
```

- The API sends the notification in a statement of its own once the insert, or the move to
  `cancelling`, has committed, so a change that does not commit is never announced. A retried
  create that inserts nothing, or a cancel of a never-claimed batch, sends none, and a failed
  notification is logged and leaves the change to the poll.
- Each worker process holds one session on its own connection (`application_name`
  `batch-gateway-batch-listener`) and fans hints out to the claim loop and to every running
  batch. Payloads are batch ids and only hints; an unreadable payload wakes every waiter.
- Waiters subscribe before they read state, so a notification that arrives while a claim or a
  renewal is in progress is not lost.
- When the session drops, the worker keeps polling, reconnects with backoff from 100 ms to 10 s,
  and wakes every waiter once the new session listens, since notifications sent in between
  were lost. Shutdown closes the session.
- `worker.batch_notifications: false` turns the listener off. Without it the claim waits for
  `worker.claim_interval_ms` and a cancellation for `worker.lease_renew_interval_ms`.
- With `worker.transport.result_notifications` on the `sql` transport, the result producer
  listens on `async_results_` followed by the first 32 hex digits of the SHA-256 of the result
  route, which an llm-d-async worker with `notify_results` notifies after writing results. It
  is off by default.

`batch_gateway_worker_listener_connected{listener="batches"|"results"}` is 1 while a session
delivers notifications ([metrics.md](metrics.md)).

## Pass-through headers and sealing

Headers named in `batches.pass_through_headers` are captured at batch creation and sent on
every request dispatched for the batch. The API seals them with
[`batch_gateway_core::sealing`](../crates/batch-gateway-core/src/sealing.rs) before the insert,
with associated data binding the ciphertext to the tenant and batch id, so a copied ciphertext
does not open elsewhere. The catalog stores opaque bytes. The worker opens them once per
claimed batch, drops any header no longer on the allowlist, and never forwards hop-by-hop or
framing headers. When the headers cannot be opened, a `validating` batch fails and the lines
of a running batch end with `pass_through_headers_unavailable`. The sealed bytes are cleared when the batch becomes terminal.
`traceparent`, `tracestate`, `baggage` and the endpoint picker's control headers (`x-llm-d-*`,
`x-gateway-*`, `x-slo-*`) are reserved: a configuration that allows one fails to load, and the
worker drops any it finds among stored headers, because it sets them itself.
Schemes, the envelope format and key handling are in the module rustdoc; operating keys is in
[operations.md](operations.md#sealing-keys).

## Trace context

One trace per batch, from the client's request to every model server call:

```text
  client traceparent (optional)
    └─ POST /v1/batches            api; its context is stored on the batch row
         └─ process-batch          worker, once per claim, parented on the stored context
              └─ dispatch          one per chunk of lines
                   └─ process-request, http-request    llm-d-async, parent from metadata
                        └─ request ...                 endpoint picker
                             └─ llm_request            vLLM
```

The API takes the context of its request span (whose parent is the client's valid
`traceparent`) and passes it to `BatchService::create` as a validated
[`TraceContext`](../crates/batch-gateway-core/src/trace_context.rs). With span export off there
is no span context, and the client's own valid `traceparent` and `tracestate` are stored
instead; a create without either stores none. The praxis filter stores the context a praxis
`trace_context` filter queued for the hop, else the client's.

The worker sets the stored context as the remote parent of its `process-batch` span
([`trace.rs`](../crates/batch-gateway-worker/src/trace.rs)); a batch without one starts a new
root. Each dispatched request carries the context of its chunk's `dispatch` span, or the stored
one when spans are not exported, as `traceparent` and `tracestate` in both the llm-d-async
message `metadata` and its `headers`. llm-d-async with tracing on extracts the parent from
`metadata` and overwrites the header with its own span; with tracing off it forwards the header
as given, so the trace id still reaches the endpoint picker and vLLM. Baggage is never sent.
The context is not secret (two random ids and vendor state), so it is stored unsealed and kept
after the batch ends.

## Tenancy

The owner of a request is resolved from one trusted header (`tenancy.header`, default
`X-MaaS-Username`), set by the proxy in front of the gateway; of a repeated header the last
value counts. Requests without it get 401 unless `tenancy.default_tenant` is set. Without a
default tenant, the proxy must also send the shared token in `tenancy.proxy_token_header`
(default `X-Gateway-Token`), compared in constant time before the tenant is read; a missing or
different token is a 401 `authentication_error` "Missing or mismatched proxy token". The token
comes only from `BATCH_GATEWAY_PROXY_TOKEN` or its `_FILE` form.
Every catalog read and write is scoped to the tenant; another tenant's file or batch is a 404
indistinguishable from a missing one.
