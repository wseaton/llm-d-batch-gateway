# Metrics

The Rust gateway runs the API server, the worker and the garbage collector in one process and
exposes every metric on the observability listener (`GET /metrics`, default port 9090). The Go
gateway splits the same work over three processes: the apiserver (`:8081/metrics`), the
batch-processor (`:9090/metrics`) and batch-gc (`metrics_addr`, `:9091` in the difftest).

The registry is a `prometheus::Registry` created in `Metrics::new` and passed to each role
(`WorkerMetrics::new(metrics.registry())`); there is no global registry. Families are registered
once, at startup.

## Policy

1. **Same concept, same metric.** Where Go and Rust count the same fact, Rust exports the Go
   family with an identical name, type, label names, label values, buckets and semantics. No
   `batch_gateway_` prefix: Go's families have none, and its dashboards, alerts
   (`charts/batch-gateway/templates/prometheus-rule.yaml`) and guide (`docs/guides/metrics.md`)
   query the bare names.
2. **No such concept, not applicable.** Go families that describe machinery the Rust gateway does
   not have (llm-d-async owns dispatch concurrency, there is no reconciler and no local work dir)
   are not exported. The mapping table names the reason and the nearest Rust metric.
3. **Rust-only facts keep `batch_gateway_*` names.** They never duplicate a Go family: one fact
   is exported once. The worker's `batches_completed/failed/expired/cancelled`,
   `leases_lost` and `active_batches` series were removed for that reason; their facts are
   `batch_job_e2e_latency_seconds_count{status}`, `jobs_processed_total{result}` and
   `active_workers`.
4. **No tenant label.** Paths are route templates (`/v1/batches/{batch_id}`), never raw paths.
   The `model` label carries the model named in the request body, like Go's: it is bounded by the
   routing table for routed lines and unbounded for lines naming an unknown model (they are
   counted in `request_errors_by_model_total{model}` exactly as Go counts them). This matches Go
   on purpose.

## Mapping

Go metric (process) to Rust status. "Identical" means name, type, labels, label values,
buckets and the moment it moves are the same; deviations in what can happen are listed under
[Semantics](#semantics).

| Go metric | Type | Labels | Buckets | Rust status |
| --- | --- | --- | --- | --- |
| `http_requests_total` (apiserver) | counter | `method`, `path`, `status` | | Identical |
| `http_request_duration_seconds` (apiserver) | histogram | `method`, `path`, `status` | default (0.005 to 10) | Identical |
| `http_requests_in_flight` (apiserver) | gauge | `method`, `path` | | Identical |
| `jobs_processed_total` (processor) | counter | `result`, `reason` | | Identical |
| `job_processing_duration_seconds` (processor) | histogram | `size_bucket` | exp(0.1, 2, 15) | Identical |
| `job_queue_wait_duration_seconds` (processor) | histogram | none | exp(0.1, 2, 10) | Identical |
| `total_workers` (processor) | gauge | none | | Identical: `worker.max_concurrent_batches` |
| `active_workers` (processor) | gauge | none | | Identical: batches the worker is running |
| `request_errors_by_model_total` (processor) | counter | `model` | | Identical |
| `model_request_execution_duration_seconds` (processor) | histogram | `model` | exp(0.1, 2, 15) | Identical |
| `batch_request_prompt_tokens_total` (processor) | counter | `model` | | Identical |
| `batch_request_generation_tokens_total` (processor) | counter | `model` | | Identical |
| `batch_job_e2e_latency_seconds` (processor) | histogram | `status` | exp(1, 3, 12) | Identical |
| `batch_cancellation_total` (processor) | counter | `phase` | | Identical (`finalizing` never occurs) |
| `file_storage_operations_total` (all) | counter | `operation`, `component`, `status` | | Identical (`retry`, `delete_prefix` never occur) |
| `processor_inflight_requests` (processor) | gauge | none | | Not applicable: llm-d-async owns request concurrency; nearest `batch_gateway_worker_requests_enqueued_total`, `batch_gateway_worker_results_recorded_total` |
| `processor_max_inflight_concurrency` (processor) | gauge | none | | Not applicable: the limit is llm-d-async's `--concurrency` |
| `model_inflight_requests` (processor) | gauge | `model` | | Not applicable: llm-d-async owns per-model concurrency; nearest `model_request_execution_duration_seconds` |
| `plan_build_duration_seconds` (processor) | histogram | `size_bucket` | exp(0.1, 2, 15) | Not applicable: input goes into the Postgres dispatch ledger, there is no plan; nearest `batch_gateway_worker_lines_ingested_total` |
| `batch_startup_recovery_total` (processor) | counter | `status`, `action` | | Not applicable: no local work dir to recover; a restarted worker resumes from the ledger after a lease claim (`batch_gateway_worker_batches_claimed_total`) |
| `batch_processor_aimd_concurrency_limit` (processor) | gauge | `endpoint` | | Not applicable: no AIMD controller, llm-d-async owns dispatch concurrency |
| `batch_processor_aimd_decreases_total` (processor) | counter | `endpoint`, `signal` | | Not applicable: as above |
| `batch_processor_aimd_increases_total` (processor) | counter | `endpoint` | | Not applicable: as above |
| `batch_reconciler_orphans_recovered_total` (gc) | counter | `action` | | Not applicable: lease expiry plus claims recover orphans; nearest `batch_gateway_worker_batches_claimed_total` |
| `batch_reconciler_cycle_duration_seconds` (gc) | histogram | none | exp(0.1, 3, 10) | Not applicable: no reconciler; nearest `batch_gateway_gc_runs_total` |
| `batch_reconciler_cas_conflicts_total` (gc) | counter | none | | Not applicable: lease fencing replaces the compare-and-swap |
| `batch_reconciler_stale_cleanup_total` (gc) | counter | none | | Not applicable (Go never increments it either) |
| `batch_reconciler_errors_total` (gc) | counter | none | | Not applicable: gc sweep failures are `batch_gateway_gc_runs_total{result="error"}` |
| `go_*`, `process_*`, `promhttp_*` (all) | | | | Not exported: client_golang's runtime, process and handler collectors. The `prometheus` crate's `process` feature could add `process_*` (it pulls in `procfs`); not enabled |

### Go label values and when each family moves

- `http_*`: recorded by the apiserver request middleware around every route of the API mux,
  `path` = the route pattern. The catch-all not-found route has pattern `/`, so an unknown path
  and a wrong method on a known path are both `path="/"`, `status="404"`. The observability mux
  is not instrumented. The request finishes when the handler returns.
- `jobs_processed_total{result,reason}`: `result` is one of `success`, `failed`, `skipped`,
  `re_enqueued`, `expired`, `lost_ownership`; `reason` is one of `none`, `system_error`,
  `guard_shutdown`, `db_transient`, `db_inconsistency`, `not_runnable_state`,
  `expired_dequeue`, `expired_execution`. Completed and cancelled jobs are `success/none`.
- `job_processing_duration_seconds{size_bucket}`: from the start of `runJob` to its end for jobs
  that ran (not for jobs expired or cancelled at dequeue, nor for preprocessing failures).
  `size_bucket` is `100`, `1000`, `10000`, `30000` or `large` (line count below each bound).
- `job_queue_wait_duration_seconds`: at every dequeue, time since the batch's `created_at`.
- `request_errors_by_model_total{model}`: at preprocessing for a line naming an unregistered
  model, and in the result checkpointer for every committed result that is not a success
  (status outside 200 to 299, or an error).
- `model_request_execution_duration_seconds{model}`: for every drained result of a request the
  process submitted, time since submission.
- `batch_request_*_tokens_total{model}`: for successful results only, from
  `usage.prompt_tokens` and `usage.completion_tokens`; skipped when neither is a number or either
  is negative, a missing one counts as zero.
- `batch_job_e2e_latency_seconds{status}`: at the terminal transition, time since `created_at`;
  `status` is `completed`, `cancelled`, `expired` or `failed`.
- `batch_cancellation_total{phase}`: `queued`, `in_progress` or `finalizing`, recorded by the
  processor when it handles a cancel. A queued batch the apiserver cancels directly records
  nothing.
- `file_storage_operations_total{operation,component,status}`: only when
  `file_client.retry.max_retries > 0`. `operation` is `store`, `retrieve`, `delete`,
  `delete_prefix`; `component` is `apiserver`, `processor`, `garbage-collector`; `status` is
  `success`, `retry` (each retried attempt) or `exhausted` (retries used up). Permanent errors
  (not found) and streamed reads record nothing.

### Rust-only metrics

| Metric | Type | Labels | Moves when |
| --- | --- | --- | --- |
| `batch_gateway_file_upload_bytes_total` | counter | | upload bytes are received |
| `batch_gateway_file_download_bytes_total` | counter | | download bytes are sent |
| `batch_gateway_default_tenant_requests_total` | counter | | a request without the tenant header is served as the default tenant |
| `batch_gateway_gc_runs_total` | counter | `sweep` (`files`, `stranded_ledgers`, `orphaned_outputs`), `result` (`ok`, `error`) | a gc sweep pass ends |
| `batch_gateway_gc_items_total` | counter | `sweep`, `outcome` (`expired`, `abandoned`, `claimed`, `purged`, `superseded`, `deferred`, `swept`, `attempts`, `deleted`) | a gc sweep pass handled items |
| `batch_gateway_worker_batches_claimed_total` | counter | | the worker claims a batch lease |
| `batch_gateway_worker_lines_ingested_total` | counter | | input lines are written to the dispatch ledger |
| `batch_gateway_worker_requests_enqueued_total` | counter | | requests are submitted to llm-d-async |
| `batch_gateway_worker_submits_unknown_total` | counter | | a submit's outcome is unknown |
| `batch_gateway_worker_submits_rejected_total` | counter | | the transport rejects a submit |
| `batch_gateway_worker_lines_failed_unrouted_total` | counter | | a line names a model no queue routes |
| `batch_gateway_worker_results_received_total` | counter | | a result delivery is read |
| `batch_gateway_worker_results_recorded_total` | counter | | a result is checkpointed |
| `batch_gateway_worker_results_discarded_total` | counter | | a duplicate, stale or unknown result is dropped |
| `batch_gateway_worker_results_unparsable_total` | counter | | a result delivery cannot be parsed |
| `batch_gateway_worker_bodies_spilled_total` | counter | | a response body is spilled to the object store |
| `batch_gateway_worker_output_files_created_total` | counter | | an output or error file is created |
| `batch_gateway_worker_pass_through_headers_dropped_total` | counter | | an opened pass-through header is not on the allowlist |

## Semantics

Where the Rust machinery differs, the Go family keeps its meaning as follows.

- **HTTP.** A wrong method on a known path is `405` under the route template, where Go counts a
  `404` under `/` (the status difference is an intended API difference). `GET /health` on the API
  listener is labeled `/health`; Go has no health route on its API port. A streamed response
  (file content) counts as finished when its body ends or the client goes away, which is when Go's
  handler returns.
- **Jobs.** One batch run of the worker is one job. `success/none` for completed and cancelled,
  `failed/system_error` for failed, `expired/expired_execution` or `expired/expired_dequeue`
  depending on whether the batch had started, `lost_ownership/none` when a lease renewal fails,
  `re_enqueued/guard_shutdown` when the worker stops with the batch unfinished (the lease is
  released for another worker), `skipped/not_runnable_state` when the claimed batch was already
  terminal. `db_transient` and `db_inconsistency` do not occur: the worker retries retryable
  backend failures with backoff within the run and fails the batch (`failed/system_error`) once
  the retry budget is spent. Processing time runs from the claim to the end of the run for batches that
  started; queue wait is observed at every claim.
- **Execution time.** Measured from the submit to llm-d-async to the result delivery, once per
  submission. A request without a result when its batch run ends (cancelled, expired, lost) is
  observed as cut off at that moment, as Go drains its in-flight requests. Time spent queued in
  llm-d-async is included; in Go's async mode the same holds.
- **Request errors.** Counted per model when a non-success result is recorded and when a line
  fails before dispatch (unrouted model, unreadable input, unopenable headers, submit attempts
  used up).
- **Cancellation.** `finalizing` never occurs: the API does not accept a cancel of a finalizing
  batch. A queued batch is cancelled by the API directly and records nothing, as in Go.
- **File storage.** Every byte store operation of a role is counted through an
  `ObservedFileStore` with that role's component: `apiserver` for the API, `processor` for the
  worker, `garbage-collector` for the gc role. `store` counts a committed write, `retrieve` an
  opened read, `delete` a deletion. The object store client retries transient failures itself
  and does not report attempts, so `retry` never occurs and `exhausted` counts the transient
  failures left after its retries. `delete_prefix` never occurs. Two mechanics differ from Go and
  show in the counts: the API marks a deleted file and the gc role deletes its bytes (Go's
  apiserver deletes them in the request), and the worker writes each output and error file once
  (Go's processor stores and reads back one object per result and deletes them by prefix).

## Dashboards and alerts

`deploy/chart/batch-gateway` ships Grafana dashboards when `grafana.dashboards.enabled` is set
(off by default): one ConfigMap labeled for the Grafana sidecar with the Go chart's three
dashboards under `batch-gateway-rust-*` uids. Panels on identical families are unchanged. Panels
on not-applicable families are replaced with the nearest Rust metrics:

| Go panel | Rust panel |
| --- | --- |
| Inflight Concurrency Utilization | Dispatch Throughput (enqueued / recorded) |
| Per-Model Inflight Requests | Submit Failures (unknown / rejected / unrouted) |
| Plan Build Duration | Lines Ingested (rate) |
| File storage operations (retry) | File storage operations (exhausted) |
| Startup Recovery | Batch Claims (claimed, lost ownership) |
| AIMD Concurrency Limit per Endpoint | Result Deliveries (received / discarded / unparsable) |
| AIMD Signals | Output Files and Spilled Bodies (rate) |
| GC: Orphans Recovered (rate, cumulative) | Items Handled (rate, cumulative) by sweep and outcome |
| GC: Cycle Duration | Sweep Passes (rate) by sweep and result |
| GC: Errors & CAS Conflicts | Sweep Errors (rate) |
| GC: Stale In-Flight Cleanup | File Deletions (rate) |

The Go chart's alert rules on `job_queue_wait_duration_seconds`, `jobs_processed_total`,
`total_workers` and `active_workers` apply unchanged. Its `batch_reconciler_errors_total` rule
has no Rust counterpart; the equivalent signal is `batch_gateway_gc_runs_total{result="error"}`.
The Rust chart does not ship alert rules.

## Praxis

`praxis-batch-filters` runs the API inside praxis. Praxis exposes metrics through the `metrics`
facade with a process-wide recorder installed by `install_prometheus_recorder` (a static
`OnceLock`), served on the admin `metrics_address`; a filter can only emit through the
`metrics::counter!` family of macros into that global recorder. Registering the HTTP families
there would need the `metrics` crate (not an approved dependency) and global state, so the
filters do not register them. Praxis itself exports `praxis_http_requests_total{method,route,status_class}`,
which covers request counts per route. The difftest compares praxis with `--no-metrics`: none
of its families match Go's, and `praxis-ai.sh serve` binds the admin address to host loopback,
outside the stack's network.

## Verification

- Unit tests in `crates/batch-gateway/src/metrics.rs`, `crates/batch-gateway-worker/src/metrics.rs`
  check names, types, labels and buckets.
- `crates/batch-gateway/tests/server.rs` checks HTTP labels, `405` and `/` labels, streamed
  downloads and `file_storage_operations_total` per role against a running gateway.
- `crates/batch-gateway-worker/tests/end_to_end.rs` checks jobs, queue wait, processing, e2e
  latency, cancellations, request errors, execution time and token totals against real vllm-vcr
  responses on both transports.
- The difftest (`difftest/README.md`) records both gateways with Vector and compares families,
  per-scenario deltas and gauges on every run.
