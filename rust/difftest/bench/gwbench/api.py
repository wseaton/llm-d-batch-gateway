"""API load: k6 runs per side, operation, concurrency and repetition."""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from gwbench.common import BENCH_DIR, CommandError, Json, check_disk, log, sh, summarize
from gwbench.env import K6_IMAGE
from gwbench.plan import LARGE_FILE_BYTES, OPS, SMALL_FILE_BYTES, Plan
from gwbench.stack import MODEL, NETWORK, PROJECT, SIDES, TENANT_HEADER, Role, Side, SideName, Stack, wait_http
from gwbench.stats import Sampler, peak_cpu_percent, sample_once

METHOD = (
    "k6 ({image}) runs in a container on the stack network with its own CPU and memory limit and "
    "talks to the API container directly (no port forward). Each run is a closed loop of N virtual users "
    "(N = concurrency): a warm-up phase, then a measured phase of fixed duration; only measured requests "
    "count. Throughput is measured requests divided by the time from the first measured request start to "
    "the last measured response. Latency is k6 http_req_duration of the measured request (exact "
    "percentiles over every request). Before each run the side's API container is restarted, so every run starts "
    "from a fresh process and peak memory belongs to that run alone. Every run uses a fresh tenant seeded in k6 setup with small files, "
    "one single-line batch input file and batches. Worker and gc roles of both sides are stopped, so "
    "batches created here are never processed. Uploads reuse one body per size (each upload still creates "
    "a new file); batch create reuses the seeded input file; batch cancel creates a batch and cancels it "
    "in each iteration and times the cancel only. List calls use limit={limit}."
)


@dataclass(frozen=True)
class RunKey:
    """One k6 run."""

    side: SideName
    op: str
    concurrency: int
    rep: int


@dataclass
class RunResult:
    """Parsed outcome of one k6 run."""

    key: RunKey
    tenant: str
    raw: str
    error: str | None = None
    requests: int = 0
    errors: int = 0
    window_s: float = 0.0
    throughput_rps: float = 0.0
    latency_ms: dict[str, float] = field(default_factory=dict)
    status_counts: dict[str, int] = field(default_factory=dict)
    bucket_edges_ms: list[float] = field(default_factory=list)
    bucket_counts: list[int] = field(default_factory=list)
    bucket_overflow: int = 0
    start_memory_bytes: int | None = None
    peak_memory_bytes: int | None = None
    peak_cpu_percent: float | None = None
    stats_samples: int = 0
    loadgen_peak_cpu_percent: float | None = None
    resources: dict[str, Json] = field(default_factory=dict)

    def to_json(self) -> dict[str, Json]:
        """The results.json row."""
        row: dict[str, Json] = {
            "side": self.key.side.value,
            "op": self.key.op,
            "concurrency": self.key.concurrency,
            "rep": self.key.rep,
            "tenant": self.tenant,
            "raw": self.raw,
        }
        if self.error is not None:
            row["error"] = self.error
            return row
        row.update(
            {
                "requests": self.requests,
                "errors": self.errors,
                "window_s": self.window_s,
                "throughput_rps": self.throughput_rps,
                "latency_ms": dict(self.latency_ms),
                "status_counts": dict(self.status_counts),
                "histogram": {
                    "edges_ms": list(self.bucket_edges_ms),
                    "counts": list(self.bucket_counts),
                    "overflow": self.bucket_overflow,
                },
                "start_memory_bytes": self.start_memory_bytes,
                "peak_memory_bytes": self.peak_memory_bytes,
                "peak_cpu_percent": self.peak_cpu_percent,
                "stats_samples": self.stats_samples,
                "loadgen_peak_cpu_percent": self.loadgen_peak_cpu_percent,
            }
        )
        if self.resources:
            row["resources"] = dict(self.resources)
        return row


def metric_values(metrics: dict[str, Any], name: str) -> dict[str, float]:
    """The `values` object of a k6 summary metric, empty when absent."""
    metric = metrics.get(name)
    if not isinstance(metric, dict):
        return {}
    values = metric.get("values")
    if not isinstance(values, dict):
        return {}
    return {str(key): float(value) for key, value in values.items()}


def is_success(code: str) -> bool:
    """2xx status."""
    return code.isdigit() and 200 <= int(code) < 300


def parse_summary(result: RunResult, summary: dict[str, Any]) -> None:
    """Fill `result` from one k6 summary."""
    metrics = summary["metrics"]
    duration = metric_values(metrics, "op_duration")
    result.requests = int(duration.get("count", 0))
    start = metric_values(metrics, "op_start_ms")
    end = metric_values(metrics, "op_end_ms")
    if result.requests:
        result.window_s = (end.get("max", 0.0) - start.get("min", 0.0)) / 1000.0
    if result.window_s > 0:
        result.throughput_rps = result.requests / result.window_s
    for name in metrics:
        if name.startswith("op_status_"):
            hits = int(metric_values(metrics, name).get("count", 0))
            if hits:
                result.status_counts[name.removeprefix("op_status_")] = hits
    result.errors = sum(hits for code, hits in result.status_counts.items() if not is_success(code))
    result.latency_ms = {
        label: duration[source]
        for label, source in (("min", "min"), ("p50", "med"), ("p90", "p(90)"), ("p99", "p(99)"), ("max", "max"), ("mean", "avg"))
        if source in duration
    }
    result.bucket_edges_ms = [float(edge) for edge in summary["bucket_edges_ms"]]
    result.bucket_counts = [
        int(metric_values(metrics, f"op_bucket_{i}").get("count", 0)) for i in range(len(result.bucket_edges_ms))
    ]
    result.bucket_overflow = int(metric_values(metrics, "op_bucket_overflow").get("count", 0))


def k6_run(stack: Stack, side: Side, key: RunKey, plan: Plan, out_dir: Path) -> RunResult:
    """One k6 run with container stats sampled alongside."""
    tenant = f"bench-{key.side}-{key.op}-c{key.concurrency}-r{key.rep}-{uuid.uuid4().hex[:8]}"
    env = {
        "BASE_URL": side.api_internal_url,
        "TENANT_HEADER": TENANT_HEADER,
        "TENANT": tenant,
        "OP": key.op,
        "VUS": str(key.concurrency),
        "WARMUP_S": str(plan.api_warmup_s),
        "DURATION_S": str(plan.api_duration_s),
        "SMALL_BYTES": str(SMALL_FILE_BYTES),
        "LARGE_BYTES": str(LARGE_FILE_BYTES),
        "SEED_FILES": str(plan.api_seed_files),
        "SEED_BATCHES": str(plan.api_seed_batches),
        "LIST_LIMIT": str(plan.api_list_limit),
        "MODEL": MODEL,
    }
    loadgen = f"{PROJECT}-k6-{uuid.uuid4().hex[:8]}"
    command = [
        "docker", "run", "--rm", "--name", loadgen, "--network", NETWORK,
        "--cpus", str(plan.loadgen_cpus), "--memory", plan.loadgen_memory,
        "-v", f"{BENCH_DIR / 'k6'}:/scripts:ro",
    ]
    for name, value in env.items():
        command += ["-e", f"{name}={value}"]
    command += [K6_IMAGE, "run", "-q", "/scripts/api.js"]
    raw_path = out_dir / "raw" / "api" / f"{key.op}-{key.side}-c{key.concurrency}-r{key.rep}.json"
    result = RunResult(key=key, tenant=tenant, raw=str(raw_path.relative_to(out_dir)))
    container = stack.container(side.services[Role.API])
    stack.restart(side.services[Role.API])
    wait_http(side.ready_url)
    with Sampler(stack.socket, [container]) as sampler, Sampler(stack.socket, [loadgen]) as loadgen_sampler:
        try:
            out = sh(command, timeout=plan.api_warmup_s + plan.api_duration_s + 300)
        except CommandError as error:
            result.error = str(error)[-2000:]
            return result
    raw_path.write_text(out)
    parse_summary(result, json.loads(out))
    mine = sampler.of(container)
    result.stats_samples = len(mine)
    if mine:
        result.start_memory_bytes = mine[0].memory_bytes
        result.peak_memory_bytes = max(sample.memory_bytes for sample in mine)
        result.peak_cpu_percent = peak_cpu_percent(mine)
    result.loadgen_peak_cpu_percent = peak_cpu_percent(loadgen_sampler.samples)
    return result


def idle_memory(stack: Stack, roles: list[Role], plan: Plan) -> dict[str, Json]:
    """Median idle memory of each side's containers for `roles` after the settle time."""
    time.sleep(plan.idle_settle_s)
    names = {stack.container(side.services[role]) for side in SIDES.values() for role in roles}
    readings: dict[str, list[float]] = {name: [] for name in names}
    for _ in range(plan.idle_samples):
        for sample in sample_once(stack.socket, sorted(names)):
            readings.setdefault(sample.container, []).append(float(sample.memory_bytes))
        time.sleep(1.0)
    result: dict[str, Json] = {}
    for name, side in SIDES.items():
        per_role: dict[str, Json] = {}
        total = 0.0
        for role in roles:
            values = readings[stack.container(side.services[role])]
            per_role[role.value] = summarize(values)
            total += sorted(values)[len(values) // 2] if values else 0.0
        result[name.value] = {"roles": per_role, "total_median_bytes": total}
    return result


def aggregate(runs: list[RunResult]) -> list[Json]:
    """Per (op, concurrency, side): spread of throughput and latency across repetitions."""
    groups: dict[tuple[int, int, str], list[RunResult]] = {}
    for run in runs:
        if run.error is None:
            groups.setdefault((OPS.index(run.key.op), run.key.concurrency, run.key.side.value), []).append(run)
    rows: list[Json] = []
    for (op_index, concurrency, side), group in sorted(groups.items()):
        statuses: dict[str, int] = {}
        counts = [0] * len(group[0].bucket_counts)
        for run in group:
            for code, hits in run.status_counts.items():
                statuses[code] = statuses.get(code, 0) + hits
            counts = [a + b for a, b in zip(counts, run.bucket_counts, strict=True)]
        row: dict[str, Json] = {
            "op": OPS[op_index],
            "concurrency": concurrency,
            "side": side,
            "reps": len(group),
            "throughput_rps": summarize([run.throughput_rps for run in group]),
            "latency_ms": {
                quantile: summarize([run.latency_ms[quantile] for run in group if quantile in run.latency_ms])
                for quantile in ("p50", "p90", "p99", "max")
            },
            "requests": sum(run.requests for run in group),
            "errors": sum(run.errors for run in group),
            "status_counts": dict(sorted(statuses.items())),
            "histogram": {
                "edges_ms": list(group[0].bucket_edges_ms),
                "counts": list(counts),
                "overflow": sum(run.bucket_overflow for run in group),
            },
            "peak_memory_bytes": max((run.peak_memory_bytes for run in group if run.peak_memory_bytes is not None), default=None),
            "peak_cpu_percent": max((run.peak_cpu_percent for run in group if run.peak_cpu_percent is not None), default=None),
            "loadgen_peak_cpu_percent": max(
                (run.loadgen_peak_cpu_percent for run in group if run.loadgen_peak_cpu_percent is not None), default=None
            ),
        }
        resources = [run.resources for run in group if run.resources]
        if resources:
            row["resources"] = {
                name: summarize([float(value) for r in resources if isinstance(value := r.get(name), (int, float))])
                for name in sorted({key for r in resources for key in r})
            }
        rows.append(row)
    return rows


def measure(stack: Stack, plan: Plan, out_dir: Path) -> dict[str, Json]:
    """API section of results.json and the idle memory of the API containers."""
    (out_dir / "raw" / "api").mkdir(parents=True, exist_ok=True)
    idle = idle_memory(stack, [Role.API], plan)
    runs: list[RunResult] = []
    total = plan.api_runs()
    combo = 0
    for rep in range(plan.api_reps):
        for op in plan.ops:
            for concurrency in plan.concurrency_for(op):
                order = list(SIDES.values())
                if (rep + combo) % 2:
                    order.reverse()
                combo += 1
                for side in order:
                    check_disk()
                    key = RunKey(side=side.name, op=op, concurrency=concurrency, rep=rep)
                    run = k6_run(stack, side, key, plan, out_dir)
                    runs.append(run)
                    if run.error is not None:
                        log(f"api {len(runs)}/{total} {side.label} {op} c={concurrency}: ERROR {run.error[:300]}")
                    else:
                        log(
                            f"api {len(runs)}/{total} {side.label} {op} c={concurrency} r={rep}: "
                            f"{run.throughput_rps:.0f} req/s, p99 {run.latency_ms.get('p99', 0):.1f} ms, "
                            f"errors {run.errors}"
                        )
                    if op.startswith("upload"):
                        stack.purge_bucket(side.bucket)
    return {
        "method": METHOD.format(image=K6_IMAGE, limit=plan.api_list_limit),
        "idle_memory": idle,
        "runs": [run.to_json() for run in runs],
        "summary": aggregate(runs),
    }
