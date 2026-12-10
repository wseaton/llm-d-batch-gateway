"""End-to-end batch throughput through the shared llm-d-async worker and the vcr replay backend."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from gwbench.api import idle_memory
from gwbench.common import CommandError, Json, check_disk, log, summarize, write_json
from gwbench.plan import Plan
from gwbench.stack import MODEL, SIDES, TENANT_HEADER, Role, Side, SideName, Stack, rotated
from gwbench.stats import Sampler, peak_cpu_percent

TERMINAL = frozenset({"completed", "failed", "expired", "cancelled"})
PROMPTS = (
    "Difftest prompt alpha. Explain in one sentence why a gateway rewrite needs differential tests against the reference.",
    "Difftest prompt bravo. Name one property that makes an inference target useful for gateway testing.",
    "Difftest prompt charlie. Describe what a batch output file contains for each successful request line.",
    "Difftest prompt delta. State what happens to request lines that fail while a batch is processed.",
    "Difftest prompt echo. Give a short reason to keep tenant isolation tests in every gateway suite.",
    "Difftest prompt foxtrot. Explain what cursor pagination means for a list endpoint in two sentences.",
)
METHOD = (
    "For each size the input file is uploaded first (not timed). The clock starts when the host sends "
    "POST /v1/batches and stops at the first GET /v1/batches/{{id}} (polled every {poll_ms} ms from the host "
    "through the published port) that shows a terminal status; lines per second is lines divided by that "
    "time. The output file is then downloaded and its lines counted. Every line is a /v1/completions request "
    "with a prompt from the vcr dataset; vcr answers with zero time to first token and zero inter-token "
    "latency, so this measures the gateway, the queue and the shared Go llm-d-async worker, not inference. "
    "Before the phase every side gets empty databases, buckets and queues and every gateway container is "
    "restarted, so batches left by the api phase do not run. Worker and gc roles of every side run; the sides "
    "not being measured are idle. Container stats of the "
    "measured side are sampled during each run."
)


def input_file(lines: int) -> bytes:
    """A batch input file of `lines` completion requests."""
    rows = []
    for i in range(lines):
        body = {"model": MODEL, "prompt": PROMPTS[i % len(PROMPTS)], "max_tokens": 400}
        rows.append(json.dumps({"custom_id": f"line-{i:06d}", "method": "POST", "url": "/v1/completions", "body": body}))
    return ("\n".join(rows) + "\n").encode()


def request(method: str, url: str, tenant: str, body: bytes | None = None, content_type: str | None = None) -> bytes:
    """One HTTP exchange; CommandError on a non-2xx status."""
    headers = {TENANT_HEADER: tenant}
    if content_type is not None:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            payload: bytes = response.read()
            return payload
    except urllib.error.HTTPError as error:
        raise CommandError(f"{method} {url}: HTTP {error.code} {error.read()[:500]!r}") from error


def request_json(method: str, url: str, tenant: str, body: bytes | None = None, content_type: str | None = None) -> dict[str, Any]:
    """One HTTP exchange returning a JSON object."""
    value = json.loads(request(method, url, tenant, body, content_type))
    if not isinstance(value, dict):
        raise CommandError(f"{method} {url}: response is not a JSON object")
    return value


def upload(side: Side, tenant: str, content: bytes) -> str:
    """Upload a batch input file, `purpose` before `file`, and return its id."""
    boundary = f"bench{uuid.uuid4().hex}"
    body = (
        f'--{boundary}\r\nContent-Disposition: form-data; name="purpose"\r\n\r\nbatch\r\n'
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="input.jsonl"\r\n'
        "Content-Type: application/jsonl\r\n\r\n"
    ).encode() + content + f"\r\n--{boundary}--\r\n".encode()
    created = request_json("POST", f"{side.api_url}/v1/files", tenant, body, f"multipart/form-data; boundary={boundary}")
    return str(created["id"])


@dataclass
class BatchRun:
    """One measured batch."""

    side: SideName
    lines: int
    rep: int
    tenant: str
    batch_id: str = ""
    status: str = ""
    wall_s: float = 0.0
    create_ms: float = 0.0
    polls: int = 0
    request_counts: dict[str, int] = field(default_factory=dict)
    output_lines: int = 0
    error_lines: int = 0
    server_timestamps: dict[str, int] = field(default_factory=dict)
    peak_memory_bytes: dict[str, int] = field(default_factory=dict)
    peak_cpu_percent: dict[str, float] = field(default_factory=dict)
    stats_samples: dict[str, int] = field(default_factory=dict)
    tokens: dict[str, int] = field(default_factory=dict)
    resources: dict[str, Json] = field(default_factory=dict)
    error: str | None = None

    @property
    def valid(self) -> bool:
        """Completed with every line in the output file."""
        return self.error is None and self.status == "completed" and self.output_lines == self.lines

    def to_json(self) -> dict[str, Json]:
        """The results.json row."""
        return {
            "side": self.side.value,
            "lines": self.lines,
            "rep": self.rep,
            "tenant": self.tenant,
            "batch_id": self.batch_id,
            "status": self.status,
            "valid": self.valid,
            "wall_s": self.wall_s,
            "lines_per_s": self.lines / self.wall_s if self.wall_s > 0 else 0.0,
            "create_ms": self.create_ms,
            "polls": self.polls,
            "request_counts": dict(self.request_counts),
            "output_lines": self.output_lines,
            "error_lines": self.error_lines,
            "server_timestamps": dict(self.server_timestamps),
            "peak_memory_bytes": dict(self.peak_memory_bytes),
            "peak_cpu_percent": dict(self.peak_cpu_percent),
            "stats_samples": dict(self.stats_samples),
            "tokens": dict(self.tokens),
            "resources": dict(self.resources),
            "error": self.error,
        }


def count_lines(side: Side, tenant: str, file_id: object) -> int:
    """Lines in a gateway file, 0 when there is none."""
    if not isinstance(file_id, str) or not file_id:
        return 0
    content = request("GET", f"{side.api_url}/v1/files/{file_id}/content", tenant)
    return sum(1 for line in content.splitlines() if line.strip())


def run_batch(stack: Stack, side: Side, lines: int, rep: int, content: bytes, plan: Plan) -> BatchRun:
    """Create one batch and wait for its terminal status."""
    run = BatchRun(side=side.name, lines=lines, rep=rep, tenant=f"bench-batch-{side.name}-{lines}-r{rep}-{uuid.uuid4().hex[:8]}")
    containers = {role: stack.container(service) for role, service in side.services.items()}
    timeout = 120.0 + lines * 0.2
    try:
        file_id = upload(side, run.tenant, content)
        payload = json.dumps({"input_file_id": file_id, "endpoint": "/v1/completions", "completion_window": "24h"}).encode()
        with Sampler(stack.socket, list(containers.values())) as sampler:
            started = time.monotonic()
            batch = request_json("POST", f"{side.api_url}/v1/batches", run.tenant, payload, "application/json")
            run.create_ms = (time.monotonic() - started) * 1000
            run.batch_id = str(batch["id"])
            while str(batch.get("status")) not in TERMINAL:
                if time.monotonic() - started > timeout:
                    raise CommandError(f"batch {run.batch_id} not terminal after {timeout:.0f}s: {batch.get('status')}")
                time.sleep(plan.batch_poll_s)
                batch = request_json("GET", f"{side.api_url}/v1/batches/{run.batch_id}", run.tenant)
                run.polls += 1
            run.wall_s = time.monotonic() - started
        run.status = str(batch.get("status"))
        counts = batch.get("request_counts")
        if isinstance(counts, dict):
            run.request_counts = {str(k): int(v) for k, v in counts.items() if isinstance(v, int)}
        run.server_timestamps = {
            key: int(value) for key, value in batch.items() if key.endswith("_at") and isinstance(value, int)
        }
        for role, container in containers.items():
            mine = sampler.of(container)
            run.stats_samples[role.value] = len(mine)
            if mine:
                run.peak_memory_bytes[role.value] = max(s.memory_bytes for s in mine)
                cpu = peak_cpu_percent(mine)
                if cpu is not None:
                    run.peak_cpu_percent[role.value] = cpu
        run.output_lines = count_lines(side, run.tenant, batch.get("output_file_id"))
        run.error_lines = count_lines(side, run.tenant, batch.get("error_file_id"))
    except (CommandError, OSError, ValueError, KeyError) as error:
        run.error = str(error)[:2000]
    return run


def aggregate(runs: list[BatchRun]) -> list[Json]:
    """Per (lines, side) of the sides that ran: spread of wall time and lines per second over valid runs."""
    rows: list[Json] = []
    measured = [name for name in SIDES if any(run.side is name for run in runs)]
    for lines in sorted({run.lines for run in runs}):
        for name in measured:
            mine = [run for run in runs if run.lines == lines and run.side is name]
            valid = [run for run in mine if run.valid]
            rows.append(
                {
                    "lines": lines,
                    "side": name.value,
                    "runs": len(mine),
                    "valid_runs": len(valid),
                    "wall_s": summarize([run.wall_s for run in valid]),
                    "lines_per_s": summarize([run.lines / run.wall_s for run in valid if run.wall_s > 0]),
                    "peak_memory_bytes": {
                        role.value: max((run.peak_memory_bytes.get(role.value, 0) for run in mine), default=0)
                        for role in Role
                        if any(role.value in run.peak_memory_bytes for run in mine)
                    },
                    "completion_tokens_per_s": summarize(
                        [run.tokens["completion_tokens"] / run.wall_s for run in valid if run.wall_s > 0 and "completion_tokens" in run.tokens]
                    ),
                }
            )
    return rows


def measure(stack: Stack, plan: Plan, out_dir: Path) -> dict[str, Json]:
    """Batch section of results.json and the idle memory of every role."""
    stack.reset_state()
    idle = idle_memory(stack, list(Role), plan)
    runs: list[BatchRun] = []
    combo = 0
    for lines in plan.batch_sizes:
        content = input_file(lines)
        for rep in range(plan.batch_runs):
            order = rotated(list(SIDES.values()), combo)
            combo += 1
            for side in order:
                check_disk()
                run = run_batch(stack, side, lines, rep, content, plan)
                runs.append(run)
                verdict = "ok" if run.valid else f"INVALID {run.status} {run.error or ''}"[:300]
                log(
                    f"batch {side.label} {lines} lines r={rep}: {run.wall_s:.2f}s "
                    f"({lines / run.wall_s if run.wall_s else 0:.0f} lines/s) {verdict}"
                )
    write_json(out_dir / "raw" / "batch" / "runs.json", [run.to_json() for run in runs])
    return {
        "method": METHOD.format(poll_ms=int(plan.batch_poll_s * 1000)),
        "idle_memory": idle,
        "runs": [run.to_json() for run in runs],
        "summary": aggregate(runs),
    }
