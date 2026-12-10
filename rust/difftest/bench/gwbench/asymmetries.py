"""Known differences between the sides that a reader needs to judge the numbers.

An entry with `removed_for` lists the sides on which `compat: go` gives Go's behaviour, so the
difference does not apply to them.
"""

from __future__ import annotations

from gwbench.common import Json
from gwbench.stack import SideName

type Asymmetry = dict[str, str | list[str]]

COMPAT_GO = [SideName.RUST_GO.value]

COMPAT_ASYMMETRIES: list[Asymmetry] = [
    {
        "topic": "Tenant quota",
        "detail": (
            "Rust reserves every upload's bytes under a per-tenant Postgres advisory lock and appends usage to a "
            "quota ledger (files.enforce_tenant_quota). Go has no quota. With compat: go Rust takes no lock and "
            "reserves nothing; usage is still recorded when an upload commits."
        ),
        "removed_for": COMPAT_GO,
    },
    {
        "topic": "Batch notifications",
        "detail": (
            "Rust's API sends pg_notify in batch create and cancel transactions and every Rust worker holds a "
            "LISTEN session (batches.notifications, worker.batch_notifications), so a new batch is claimed "
            "within milliseconds. Go only polls. With compat: go Rust sends and listens for nothing and finds "
            "new batches by polling every 2 s, as the Go processor does here."
        ),
        "removed_for": COMPAT_GO,
    },
    {
        "topic": "Leases",
        "detail": (
            "Rust leases a batch for 60 s and renews every 15 s; Go leases for 5 minutes. With compat: go Rust "
            "leases for 5 minutes and renews every 120 s."
        ),
        "removed_for": COMPAT_GO,
    },
    {
        "topic": "Request headers",
        "detail": (
            "The Rust worker sends x-llm-d-inference-fairness-id with the tenant on every request and copies a "
            "batch's trace context into the request headers as well as the message metadata. Go sends neither. "
            "The bench stores no trace context (no client traceparent, no span export), so only the fairness "
            "header applies. With compat: go Rust sends neither."
        ),
        "removed_for": COMPAT_GO,
    },
]

ASYMMETRIES: list[Asymmetry] = [
    {
        "topic": "Topology",
        "detail": (
            "Every side runs one container per role with the same limits per role: api 2 CPUs / 1 GiB, "
            "worker 2 CPUs / 1 GiB, gc 0.5 CPU / 256 MiB (memory swap equal to memory). Go runs three "
            "binaries (apiserver, batch-processor, batch-gc); Rust runs one binary three times with roles "
            "[api], [worker], [gc], the layout its Helm chart deploys by default. Rust can also run every "
            "role in one process; that shape is not measured here. Rust (compat: go) is the same Rust image "
            "with compat: go, max_concurrent_batches 4 and claim_interval_ms 2000 (the Go processor's "
            "num_workers and poll_interval here), on its own database, bucket and queues; the size and "
            "startup phases do not measure it."
        ),
    },
    {
        "topic": "Readiness semantics",
        "detail": (
            "Go apiserver /ready turns 200 a fixed 100 ms after its API listener starts and does not touch "
            "Postgres. Rust /ready queries Postgres for every schema version row on each probe. Both sides "
            "create their schema at startup before serving. Go serves /health and /ready on its "
            "observability port 8081, Rust on 9090; the bench polls those ports on both sides."
        ),
    },
    {
        "topic": "Binary linking and stripping",
        "detail": (
            "Go binaries are static (CGO_ENABLED=0) and built with -ldflags '-s -w' (no symbol table, no "
            "DWARF). The Rust binary links the image's system OpenSSL dynamically (libssl and libcrypto are "
            "listed separately) and ships with the cargo release profile defaults (symbols kept). The size "
            "section reports both the shipped size and the size after strip --strip-all."
        ),
    },
    {
        "topic": "Base images",
        "detail": (
            "Go: gcr.io/distroless/static:nonroot. Rust: UBI 10.2 ubi-micro plus openssl-libs and "
            "ca-certificates (owner decision, for FIPS and ML-KEM through the system OpenSSL). Image size "
            "differences are mostly base image differences; compare the binary sizes for the code itself."
        ),
    },
    {
        "topic": "Dispatch model",
        "detail": (
            "Go's processor caps in-flight inference requests (concurrency.global 100, per_endpoint 10: "
            "Go's shipped defaults, the difftest config uses 20 and 5) and stages input and output files in a "
            "local work directory (tmpfs here, so staged files count toward the Go processor memory). The Rust worker enqueues lines in chunks of 500 without an "
            "in-flight cap and keeps a per-line result row in Postgres. Both submit to the same Go "
            "llm-d-async worker (concurrency 32, 100 messages per 20 ms poll), so end-to-end numbers show "
            "how well each side keeps that shared worker busy."
        ),
    },
    {
        "topic": "Polling intervals",
        "detail": (
            "Go processor: task_wait_time 500 ms, poll_interval 2 s (Go requires task_wait_time < "
            "poll_interval), progress updates every 1 s, result poll timeout 2 s. Rust worker: "
            "claim_interval 500 ms, poll_interval 500 ms, result receive wait 1 s. These are the difftest "
            "values and bound how fast a small batch can finish on each side. Rust (compat: go) claims every "
            "2 s and otherwise polls as Rust does."
        ),
    },
    {
        "topic": "Shared dependencies",
        "detail": (
            "One Postgres 16 (databases go_gateway, rust_gateway and rust_go_gateway), one Redis 7 (separate "
            "queue names), one SeaweedFS S3 (buckets go-gateway, rust-gateway and rust-go-gateway), one "
            "llm-d-async worker and one vcr "
            "replay server, none of them resource limited. Only one side is under load at a time."
        ),
    },
    {
        "topic": "Headers at rest",
        "detail": (
            "Rust seals pass-through headers with a symmetric key before storing them; Go stores them as "
            "tags. The bench sends no pass-through headers, so this costs Rust close to nothing here."
        ),
    },
    {
        "topic": "Limits",
        "detail": (
            "Both sides accept files up to 4 MiB and batches up to 10000 lines in the bench configs. Go "
            "counts lines at upload (file_api.max_line_count); Rust counts them when the worker ingests "
            "the batch (worker.ingest.max_lines)."
        ),
    },
    {
        "topic": "Load generator placement",
        "detail": (
            "k6 runs in the same VM as the gateways with its own limit of 2 CPUs, so it competes with the "
            "unlimited dependencies for the remaining VM CPUs. Startup and batch timing run from the host "
            "through the VM port forward, which adds the same constant to both sides."
        ),
    },
    {
        "topic": "Request logging and tracing",
        "detail": (
            "At RUST_LOG=info (the shipped default and the difftest setting) the Rust API writes one log line "
            "per request to stdout, which the container runtime stores. The Go apiserver does not log each "
            "request at its default verbosity. The Go processes have an OpenTelemetry trace exporter that "
            "targets localhost:4317, which is not running, and log an export failure every few seconds. "
            "results.json records the RUST_LOG used; run.sh --rust-log warn gives an equal-logging variant."
        ),
    },
    {
        "topic": "Runtime CPU detection",
        "detail": (
            "Go 1.25+ sets GOMAXPROCS from the cgroup CPU limit and Rust's tokio runtime sizes its worker "
            "pool from std::thread::available_parallelism, which reads the cgroup quota; both see 2 CPUs "
            "in the api and worker containers."
        ),
    },
    *COMPAT_ASYMMETRIES,
]

CLUSTER_ASYMMETRIES: list[Asymmetry] = [
    {
        "topic": "Versions compared",
        "detail": (
            "Go is the v1.1.0 release: images ghcr.io/llm-d/batch-gateway-{apiserver,processor,gc}:v1.1.0 pinned "
            "by index digest, chart charts/batch-gateway extracted from the v1.1.0 tag. Rust is the image given with "
            "--rust-image (built from the rust-rewrite work tree) and the chart in the work tree. The local bench "
            "compares difftest images instead; the two reports do not compare the same Go build."
        ),
    },
    {
        "topic": "Topology and limits",
        "detail": (
            "Every side runs api x2, worker x2, gc x1 with requests equal to limits (Guaranteed QoS): api 2 CPUs / "
            "1 GiB, worker 2 CPUs / 1 GiB, gc 0.5 CPU / 256 MiB, all pinned to one node (see the environment). "
            "Go's worker is the processor StatefulSet with a 10 GiB node-disk emptyDir for staged input files; Rust's "
            "worker stages nothing. Go ships three images, Rust one. Rust (compat: go) is the Rust release with "
            "k8s/values/rust-go.yaml (compat: go, max_concurrent_batches 4, claim_interval_ms 2000) on its own "
            "database, bucket and queues; size, startup and the real-model phase do not measure it."
        ),
    },
    {
        "topic": "Probes",
        "detail": (
            "Readiness probes run every second on both sides. The Rust chart adds a startup probe on /health (every "
            "second) that must pass before readiness is probed, which can add up to a second to the kubelet view of "
            "Rust startup. The prober view does not use probes."
        ),
    },
    {
        "topic": "Schema creation",
        "detail": (
            "Go creates its schema when a process starts. Rust processes run no DDL: `batch-gateway migrate` "
            "runs first (a one-shot container locally, an initContainer in the cluster), so Rust's cold starts "
            "measure the schema version check, not schema creation."
        ),
    },
    {
        "topic": "Dispatch concurrency",
        "detail": (
            "The Go processor caps in-flight requests per endpoint at 10 and globally at 100 (shipped defaults, "
            "AIMD off); the Rust worker enqueues lines in chunks of 500 with no in-flight cap, ordered by model, "
            "then system prompt hash, then line, so lines sharing a prompt prefix reach the queue together. "
            "llm-d-async (--concurrency=32) bounds both at the backend. Against the real model this cap alone can "
            "explain a gap."
        ),
    },
    {
        "topic": "Claim wake-ups",
        "detail": (
            "Rust workers wake on Postgres LISTEN/NOTIFY when a batch is created or a cancellation is requested "
            "(worker.batch_notifications, on by default) and still poll every 500 ms. The Go processor only polls "
            "(pollInterval 2s, taskWaitTime 500ms). Short batches measure this difference as much as dispatch. "
            "Rust (compat: go) only polls, every 2 s."
        ),
        "removed_for": COMPAT_GO,
    },
    {
        "topic": "Shared dependencies",
        "detail": (
            "One Postgres, Valkey, SeaweedFS, vcr and llm-d-async serve every side with separate databases, buckets "
            "and queues; only one side is under load at a time. They run with fixed limits, off the gateway node and "
            "the load generator node."
        ),
    },
    {
        "topic": "Logging and tracing",
        "detail": (
            "Rust logs one line per request at info (text format). The Go chart sets no OTel endpoint, so the Go "
            "SDK default (localhost:4317) applies and export fails in the background, as in the local bench."
        ),
    },
    {
        "topic": "Resource readings",
        "detail": (
            "CPU and memory come from cAdvisor with about 10 s refresh, so CPU is an average over a bracket around "
            "each run, not a peak, and memory is cgroup memory.peak since container start (restarted per operation)."
        ),
    },
    *(item for item in COMPAT_ASYMMETRIES if item["topic"] != "Batch notifications"),
]


def to_json(items: list[Asymmetry]) -> list[Json]:
    """Entries as recorded in results.json."""
    return [{key: list(value) if isinstance(value, list) else value for key, value in item.items()} for item in items]


def as_json() -> list[Json]:
    """The local list as recorded in results.json."""
    return to_json(ASYMMETRIES)


def cluster_as_json() -> list[Json]:
    """The cluster list as recorded in results.json."""
    return to_json(CLUSTER_ASYMMETRIES)
