"""Startup time of the API container: process start to the first 200 from /health and /ready."""

from __future__ import annotations

import json
import re
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from gwbench.common import BENCH_DIR, CommandError, Json, log, sh, summarize
from gwbench.env import K6_IMAGE
from gwbench.plan import Plan
from gwbench.stack import IMAGE_SIDES, NETWORK, SIDES, Role, Side, SideName, Stack

START_TIMEOUT_S = 120
POLLER_READY_TIMEOUT_S = 60.0
FRACTION = re.compile(r"\.(\d+)")
METHOD = (
    "A k6 poller container ({image}) on the stack network polls the API container's /health and /ready "
    "on its observability port by service name (new connection per request, 50 ms timeout, 2 ms between "
    "polls) and records the wall clock time of each first 200. Once the poller is running, the API "
    "container is started with `docker start`. Startup time is that first-200 time minus the container's "
    "State.StartedAt, both read from the VM clock, so it covers process start to serving and excludes "
    "the runtime's container setup. Cold: the side's database is dropped and recreated first; Go creates its "
    "schema during startup, while Rust's one-shot `batch-gateway migrate` container creates it before the API "
    "container starts (untimed), as the chart's initContainer does, so Rust's cold start includes only the "
    "schema version check. Warm: the schema is present. Worker and gc containers of both sides are "
    "stopped during this phase; sides alternate first position each repetition."
).format(image=K6_IMAGE)


class Mode(StrEnum):
    """Database state at start."""

    COLD = "cold"
    WARM = "warm"


@dataclass(frozen=True)
class StartSample:
    """One measured start."""

    side: SideName
    mode: Mode
    rep: int
    health_ms: float
    ready_ms: float
    polls: int
    started_at: str

    def to_json(self) -> dict[str, Json]:
        """The raw sample."""
        return {
            "side": self.side.value,
            "mode": self.mode.value,
            "rep": self.rep,
            "health_ms": self.health_ms,
            "ready_ms": self.ready_ms,
            "polls": self.polls,
            "started_at": self.started_at,
        }


def epoch_ms(timestamp: str) -> float:
    """Milliseconds since the epoch of an RFC 3339 timestamp with up to nanosecond precision."""
    match = FRACTION.search(timestamp)
    fraction = 0.0
    if match is not None:
        fraction = float(f"0.{match.group(1)}")
        timestamp = timestamp[: match.start()] + timestamp[match.end() :]
    return (datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp() + fraction) * 1000.0


def container_output(container: str) -> str:
    """Container stdout and stderr together; k6 console.log goes to stderr."""
    done = subprocess.run(["docker", "logs", container], capture_output=True, text=True, timeout=30, check=False)
    return done.stdout + done.stderr


def start_poller(side: Side) -> str:
    """Start the k6 poller and return its container id once it is polling."""
    poller = sh(
        [
            "docker", "run", "-d", "--network", NETWORK, "--cpus", "1",
            "-v", f"{BENCH_DIR / 'k6'}:/scripts:ro",
            "-e", f"HEALTH_URL={side.observability_internal_url}/health",
            "-e", f"READY_URL={side.observability_internal_url}/ready",
            "-e", f"TIMEOUT_MS={START_TIMEOUT_S * 1000}",
            K6_IMAGE, "run", "-q", "/scripts/startup.js",
        ]
    ).strip()
    deadline = time.monotonic() + POLLER_READY_TIMEOUT_S
    while "polling" not in container_output(poller):
        if time.monotonic() > deadline:
            raise CommandError(f"poller {poller[:12]} did not start polling")
        time.sleep(0.05)
    return poller


def start_once(stack: Stack, side: Side, mode: Mode, rep: int) -> StartSample:
    """Stop the API container, prepare the database for `mode`, start it and time the probes."""
    service = side.services[Role.API]
    container = stack.container(service)
    stack.stop(service)
    if mode is Mode.COLD:
        stack.reset_database(side.database)
        stack.migrate(side)
    poller = start_poller(side)
    try:
        stack.start(service)
        sh(["docker", "wait", poller], timeout=START_TIMEOUT_S + 30)
        result = json.loads(sh(["docker", "logs", poller]).strip().splitlines()[-1])
    finally:
        sh(["docker", "rm", "-f", poller], check=False)
    started_at = sh(["docker", "inspect", "--format", "{{.State.StartedAt}}", container]).strip()
    origin = epoch_ms(started_at)
    if result.get("health_epoch_ms") is None or result.get("ready_epoch_ms") is None:
        raise CommandError(f"{side.label} {mode} start: no 200 within {START_TIMEOUT_S}s")
    return StartSample(
        side=side.name,
        mode=mode,
        rep=rep,
        health_ms=float(result["health_epoch_ms"]) - origin,
        ready_ms=float(result["ready_epoch_ms"]) - origin,
        polls=int(result.get("polls") or 0),
        started_at=started_at,
    )


def measure(stack: Stack, plan: Plan) -> dict[str, Json]:
    """Startup section of results.json."""
    samples: list[StartSample] = []
    order = [SIDES[name] for name in IMAGE_SIDES]
    for rep in range(plan.startup_starts):
        sides = order if rep % 2 == 0 else list(reversed(order))
        for side in sides:
            for mode in (Mode.COLD, Mode.WARM):
                sample = start_once(stack, side, mode, rep)
                samples.append(sample)
                log(
                    f"startup {rep + 1}/{plan.startup_starts} {side.label} {mode}: "
                    f"health {sample.health_ms:.0f} ms, ready {sample.ready_ms:.0f} ms ({sample.polls} polls)"
                )
    results: dict[str, Json] = {}
    for name in IMAGE_SIDES:
        per_mode: dict[str, Json] = {}
        for mode in Mode:
            mine = [s for s in samples if s.side is name and s.mode is mode]
            per_mode[mode.value] = {
                "health_ms": summarize([s.health_ms for s in mine]),
                "ready_ms": summarize([s.ready_ms for s in mine]),
            }
        results[name.value] = per_mode
    return {
        "method": METHOD,
        "starts_per_side_and_mode": plan.startup_starts,
        "results": results,
        "samples": [s.to_json() for s in samples],
    }
