# bench

Go vs Rust batch gateway benchmark: image and binary size, memory, startup time, API load per
endpoint and end-to-end batch throughput, under the same container limits, plus a report generator
that turns the results into one self-contained HTML page and a Markdown summary.

Three sides run: Go (`go`), Rust (`rust`) and Rust with `compat: go` (`rust_go`), the same Rust
image with every option that changes work per request or batch set to Go's behaviour
([operations.md](../../docs/operations.md#go-compatibility)). `rust_go` runs in the api and batch
phases only: size and startup measure images, and it shares Rust's. The difference between `rust`
and `rust_go` is the cost of those options together; to measure one option alone, set it back to
its native value in `config/rust-go/*.yaml` (or `k8s/values/rust-go.yaml`).

```sh
difftest/bench/run.sh all --quick      # smoke test, about 10 minutes
difftest/bench/run.sh all              # full plan, about 110 minutes (cluster: about 3 hours)
difftest/bench/run.sh api              # one phase: size | startup | api | batch
difftest/bench/run.sh report rust/target/bench/<run>/results.json
```

Each run writes `rust/target/bench/<UTC timestamp>/`: `results.json`, `raw/` (one k6 summary per
API run, `raw/batch/runs.json`), `report.html` and `report.md`. Options: `--out DIR`,
`--rust-log LEVEL` (RUST_LOG of the Rust containers, default `info`), `--keep-stack` (leave the
stack up), `--reuse-stack` (use a running bench stack).

Requirements: `uv`, the docker CLI and `docker-compose` (podman behind them is fine), `file`, the
difftest images `localhost/batch-gateway-difftest-{go,rust}:latest` (`just diff-up-rust` builds
them; the bench builds nothing and tags them as `localhost/batch-gateway-bench-{go,rust}:pinned` at
the start of a run), `docker.io/grafana/k6:2.4.0` and `docker.io/library/rust:1-bookworm` (for
`strip`). The run stops when free disk falls under 12 GiB.

## Stack

Compose project `difftest-bench` from `../compose.yaml` plus `../compose.bench.yaml`, published on
28xxx so it runs next to the difftest stack: Go API 28080 (observability 28081, processor 28090),
Rust API 28180 (observability 28181, worker 28191), Rust `compat: go` API 28280 (observability
28281, worker 28291), vcr 28000. Each side runs one container per role with the same limits per
role. `config/` holds the bench configs: limits raised to 4 MiB files and 10000-line batches on
every side, Go dispatch concurrency at Go's shipped defaults, the Rust roles split over three files,
and an llm-d-async transport that polls every 20 ms. `config/rust-go/` is `config/rust/` with
`compat: go`, the Go processor's `num_workers` (4) and `poll_interval` (2 s) as
`max_concurrent_batches` and `claim_interval_ms`, and its own database (`rust_go_gateway`, created
by `config/postgres-init.sql`), bucket and queues. vcr answers with zero latency.

Phases:

- `size`: image size from the runtime, compressed size as the gzip -6 sum of the `docker save`
  layers, binaries copied out of the image, with and without `strip --strip-all`.
- `startup`: workers and gc stopped; the API container is started N times cold (database dropped)
  and warm; a k6 poller on the stack network records the first 200 of /health and /ready; the time
  is measured from the container's `State.StartedAt`.
- `api`: workers and gc stopped; idle memory of the API containers, then `k6/api.js` per side,
  operation, concurrency and repetition, sides taking first position in turn.
- `batch`: databases, buckets and Redis emptied and every gateway container restarted; idle memory
  of every role; then batches of each size through the shared llm-d-async worker.

## Cluster target

`--target k8s --context C --namespace N` runs the same phases on a Kubernetes cluster (built for
CoreWeave, linux/amd64). Every kubectl and helm call that
changes the cluster is printed before it runs; reads and `kubectl exec` of the load generator are
the only other cluster traffic. `--dry-run` renders every manifest into `<out>/k8s/rendered/`
(Secrets with placeholder values) and validates each file with `kubectl apply --dry-run=client`;
the startup pods are also validated with `--dry-run=server` when the releases' service accounts
exist, and `deploy` runs that server check right after installing the releases.

```sh
R=quay.io/wseaton/batch-gateway-rs@sha256:...
O=rust/target/bench/k8s-full
difftest/bench/run.sh deploy --target k8s --context coreweave --namespace NS --rust-image "$R" --dry-run
difftest/bench/run.sh deploy --target k8s --context coreweave --namespace NS --rust-image "$R"   # changes the cluster
difftest/bench/run.sh real-model --target k8s --context coreweave --namespace NS --out "$O"       # needs deployment/vllm ready
difftest/bench/run.sh all --target k8s --context coreweave --namespace NS --out "$O"              # changes the cluster
difftest/bench/run.sh teardown --target k8s --context coreweave --namespace NS                    # changes the cluster
difftest/bench/run.sh report rust/target/bench/<local run>/results.json --cluster rust/target/bench/k8s-<run>/results.json
```

What `deploy` creates, all labeled `app.kubernetes.io/part-of=batch-gateway-bench` or in the Helm
releases `bench-go`, `bench-rs` and `bench-rs-go` (teardown removes exactly those):

- Secrets with random credentials (`bench-deps`, `bench-go`, `bench-go-startup`, `bench-rs`,
  `bench-rs-startup`, `bench-rs-go`, `bench-rs-sealing`), created once.
- `k8s/manifests/deps.yaml`: one Postgres (databases `bench_go`, `bench_rs`, `bench_rs_go` and the
  `_startup` twins of the first two), Valkey, SeaweedFS (buckets `bench-go`, `bench-rs`,
  `bench-rs-go`), vllm-vcr 0.2.5 replaying the difftest dataset, llm-d-async v1.1.0
  (`k8s/llm-d-async-transport.json`: queues `bench-{go,rs,rs-go}.vcr` to vcr,
  `bench-{go,rs,rs-go}.vllm` to the namespace's `vllm` Service). Fixed limits, kept off the gateway
  and load generator nodes. A bench deployed before `bench-rs-go` existed lacks its database and
  bucket: run teardown, then deploy.
- Go v1.1.0 from `charts/batch-gateway` at the `v1.1.0` tag (`git archive`) with `k8s/values/go.yaml`,
  Rust from `rust/deploy/chart/batch-gateway` with `k8s/values/rust.yaml`, and Rust `compat: go`
  from the same chart with `k8s/values/rust.yaml` plus `k8s/values/rust-go.yaml`: api x2, worker
  x2, gc x1 each, requests equal to limits, every pod of every side pinned to one node and
  tolerating the soft `is_gpu=true:PreferNoSchedule` taint. Images and placement go in a generated
  overlay. The gateway node needs room for all three releases.
- `k8s/manifests/loadgen.yaml`: `bench-loadgen` (k6, 8 CPUs, pinned to the load generator node,
  with required anti-affinity from gateway pods) and `bench-registry` (skopeo with the pull secret
  `quay-wseaton-pull`, which must already exist in the namespace).

Placement. `deploy` (and `--dry-run`) picks the gateway node and then the load generator node as
the schedulable nodes with the most CPU not requested by other pods, unless `--gateway-node` and
`--loadgen-node` name them. Any node class works, GPU nodes included (the gateways request no
GPU). Before installing anything, `deploy` compares each node's allocatable CPU, memory and pods
minus what non-bench pods request against what both releases plus a startup pod need (from
`helm template`), and against the load generator's requests, and stops with both numbers if
either node is short. Later phases read the placement back from the deployed bench. The report
records each node's instance type, GPU class and CPU model, and says when the gateways ran on a
GPU node's CPUs. Other tenants share every node, so expect noise: before each phase the bench
reads what other pods request on the gateway and load generator nodes (CPU, GPUs, pod count) into
`tenants` in results.json, and the report gives the range. Requests are not usage.

Every measurement phase adds to `<out>/results.json` when it exists (same `--out`, same mode), so
`real-model` and `all` can run as separate commands and still produce one file;
`run.invocations` lists each command with its phases, wall time and any abort reason.

Phases on the cluster: `size` reads linux/amd64 manifests from the registry; `startup` creates
pods from the live API pod template with a native sidecar (`k8s/prober.py`) sharing the process
namespace, which times process appearance to first `/health` and `/ready` 200, and also records
the kubelet view of `kubectl rollout restart`; `api` and `batch` exec `k6/api.js` and
`k6/batch.js` in the load generator against the Services; CPU and memory come from cAdvisor via
`nodes/proxy`. `real-model` runs `--real-model-lines` chat completions (default 200, max_tokens
256) per side (Go and Rust) against the real model and reports completion tokens per second.

## results.json (schema_version 1)

Durations are milliseconds unless the key ends in `_s`; sizes and memory are bytes. A "summary"
object is `{n, median, p90, min, max, mean, values}` (`values` in collection order; `{n: 0,
values: []}` when empty).

```text
schema_version        1
run                   id, mode (quick|full), phases[], started_at, finished_at, wall_s,
                      compose_project, rust_log, plan{...every knob...}, estimated_full_api_phase_s
environment           caveat, host{cpu_model, cpu_cores, performance_cores, efficiency_cores,
                      memory_bytes, os}, runtime{description, client_version, server_version,
                      server_components[], compose_version, vm_cpus, vm_memory_bytes, vm_os,
                      vm_kernel, cgroup_version}, source{git_commit, git_commit_time, dirty_paths,
                      note}, load_generator{image, version}, python,
                      sides{go|rust|rust_go: {label, image{ref, id, repo_digests[], created, platform,
                      uncompressed_bytes}, services{api, worker, gc}}}
limits                api|worker|gc: {cpus, memory_bytes}; loadgen: {cpus, memory}
asymmetries[]         {topic, detail, removed_for[]? (sides on which compat: go removes it)}
memory_method         how container memory and CPU are sampled
aborted               present only when a phase stopped the run: the error
size                  method; go|rust: {platform, image_uncompressed_bytes, image_compressed_bytes,
                      layers[{layer, uncompressed_bytes, compressed_bytes}],
                      binaries[{name, path, kind (executable|shared_library), bytes, stripped_bytes,
                      file, shipped_stripped, statically_linked}], executables_total_bytes,
                      executables_total_stripped_bytes}
startup               method, starts_per_side_and_mode,
                      results{go|rust: {cold|warm: {health_ms: summary, ready_ms: summary}}},
                      samples[{side, mode, rep, health_ms, ready_ms, polls, started_at}]
api                   method,
                      idle_memory{go|rust|rust_go: {roles{api: summary}, total_median_bytes}},
                      runs[{side, op, concurrency, rep, tenant, raw, error? | requests, errors,
                      window_s, throughput_rps, latency_ms{min, p50, p90, p99, max, mean},
                      status_counts{"200": n, ...}, histogram{edges_ms[], counts[], overflow},
                      peak_memory_bytes, peak_cpu_percent, stats_samples,
                      loadgen_peak_cpu_percent}],
                      summary[{op, concurrency, side, reps, throughput_rps: summary,
                      latency_ms{p50|p90|p99|max: summary over repetitions}, requests, errors,
                      status_counts, histogram (summed), peak_memory_bytes}]
batch                 method,
                      idle_memory{go|rust|rust_go: {roles{api|worker|gc: summary}, total_median_bytes}},
                      runs[{side, lines, rep, tenant, batch_id, status, valid, wall_s, lines_per_s,
                      create_ms, polls, request_counts{}, output_lines, error_lines,
                      server_timestamps{created_at, ...}, peak_memory_bytes{role: n},
                      peak_cpu_percent{role: n}, stats_samples{role: n}, error}],
                      summary[{lines, side, runs, valid_runs, wall_s: summary, lines_per_s: summary,
                      peak_memory_bytes{api, worker, gc}}]
```

`side` in runs and summaries is `go`, `rust` or `rust_go`; `size` and `startup` have `go` and
`rust` only. `op` is one of `upload_small`, `upload_large`, `file_retrieve`, `file_list`, `file_content`,
`batch_create`, `batch_retrieve`, `batch_list`, `batch_cancel`. A histogram bucket `i` counts
requests with latency at most `edges_ms[i]` and above `edges_ms[i-1]`; `overflow` counts the rest.
Errors are responses outside 2xx; status `0` is a transport error.

A cluster run (`run.target` = `k8s`) writes the same file with these differences: `run` has
`target`, `context` (internal suffixes dropped) and `namespace` instead of `compose_project` and
`rust_log`; `environment` is `{target, caveat, context, namespace, kubernetes_version,
nodes{name: {instance_type, cpu_model, cpu_capacity, memory_capacity, architecture, kernel,
os_image, container_runtime, kubelet}}, placement{gateway, loadgen, deps{}}, images{go{},
go_release{tag, commit, chart}, rust, rust_chart, load_generator, prober}, source,
resource_method}` (`images.rust_go` describes the third side); `limits` is
`go|rust|rust_go: {api|worker|gc: {replicas, resources}}, loadgen`;
`size` is `{method, registry{go|rust: {images{name: {ref, amd64_manifest, compressed_bytes,
layers[{digest, bytes}]}}, pull_bytes_all_roles}}}`; `startup.results.<side>` adds
`rollout{started_to_ready_s, created_to_ready_s}` and `startup.rollouts[]` lists every restarted
pod; idle memory summaries add `pods`; API runs and summaries add `resources{cpu_cores,
bracket_s, memory_max_usage_bytes, working_set_bytes, pods, loadgen_cpu_cores}` (summaries per
key) and leave the local `peak_*` fields null; batch runs add `tokens{prompt_tokens,
completion_tokens}` and `resources{role: {...}}`, batch summaries add `completion_tokens_per_s`;
`real_model` has `method, model, lines, max_tokens, runs[], summary[]` shaped like `batch`.

## Report

`python -m report RESULTS_JSON` (or `run.sh report`) writes `report.html` and `report.md` next to
the results. It also folds in, when present: the differential test report
(`rust/target/difftest/report.json`, written by `just difftest`) and `rust/difftest/allowlist.json`,
the metrics mapping (`rust/docs/metrics.md`) and the real-hardware acceptance report
(`rust/target/e2e/report.json`); override the paths with `--difftest`, `--allowlist`,
`--metrics-doc` and `--e2e`. Missing inputs show as a placeholder saying how to produce them.
`--e2e` repeats as `LABEL=PATH`, one subsection per run, for example
`--e2e "Redis transport, image 859f6f5f=deploy/e2e/acceptance/target/e2e/report-redis.json"`.
`--cluster K8S_RESULTS_JSON` adds the cluster run as its own part; no chart or table mixes the two.
`--real-model K8S_RESULTS_JSON` reports the real-model measurement of an earlier cluster run when the
`--cluster` run skipped that phase; the section names the run and Rust image it came from, and
`{{cluster.real_model...}}` references resolve to it.
`--before K8S_RESULTS_JSON` adds a Rust before and after chart for `upload_small` and `batch_create`
against an earlier cluster run. A run stopped in the api phase works too: its summary is rebuilt
from the finished per-run records in `raw/api/`.

The page leads with headline tiles (Go and Rust, plus the ratio) and two charts, then the
conclusions, then one chart per topic. API charts switch between concurrency levels; p99 is one
small chart per operation on its own scale. Each series has its own fill (solid Go, striped Rust,
dotted Rust with `compat: go`) and a direct value label, and hovering a bar shows the range and n.
Every full table, the methodology, environment and per-run data sit in collapsed sections under
their chart. End-to-end runs show as a pass/fail grid: the first image given to `--e2e` is
expanded, each older image collapses to one line.

### Conclusions

`rust/docs/conclusions.md` (override with `--conclusions PATH`) becomes the Conclusions section,
after the summary and before the methodology, in both outputs; the section is left out when the
file does not exist. It takes the Markdown subset the report renders: `##` headings, paragraphs,
`-` lists, `**bold**`, `` `code` ``, and links, including anchors of report sections such as
`[API load](#api)` or `[cluster startup](#cluster-startup)`. References cite measured values:

```text
{{local.size.rust.image_compressed_bytes}}                                  22.1 MiB
{{local.startup.results.rust.warm.ready_ms}}                                33.0 ms (summary: its median)
{{local.api.summary[op=file_list,concurrency=16,side=rust].throughput_rps}} 7,993
{{cluster.batch.summary[lines=1000,side=go].lines_per_s}}                   lines per second
{{local.batch.summary[lines=1000,side=rust_go].lines_per_s}}                Rust with compat: go
{{ratio(local.size.go.image_compressed_bytes, local.size.rust.image_compressed_bytes)}}   0.40x (second / first)
{{local.api.summary[op=file_list,concurrency=16,side=go].throughput_rps | int}}           explicit format
```

The root is `local` (the positional results.json of a local run) or `cluster` (the k8s run). The
rest is the JSON path in results.json; `name[key=value,...]` picks the one row of a list whose
fields match. A summary object resolves to its median. The format follows the nearest key with a
unit, as the tables do: keys ending in `_bytes` or `memory` or containing `_bytes_` in MiB, `_ms` and latency quantiles in ms, `_s` in seconds,
`_rps` and `_per_s` as rates, `_percent` as percent, `_cores` with two decimals;
`| mib|ms|s|rate|percent|int|cores|raw` overrides
it. Any reference that does not resolve to exactly one number fails the build, listing every bad
reference.

The page is one file with inline CSS and SVG, no scripts and no external requests. Absolute local
paths become repo-relative and the cluster's internal name is dropped from everything it embeds.

Checks in this directory: `uv run mypy`, `uv run python -m unittest discover -s tests`,
`shellcheck run.sh`.
