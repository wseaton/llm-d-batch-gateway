"""Paths, subprocess helpers, statistics and JSON output shared by every phase."""

from __future__ import annotations

import json
import math
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]

CLUSTER_RETRIES = (2, 5, 10, 20, 40)
NOT_SENT = re.compile(r"TLS handshake timeout|Unable to connect to the server|connect: connection refused|dial tcp .*: i/o timeout|no such host")

BENCH_DIR = Path(__file__).resolve().parent.parent
DIFFTEST_DIR = BENCH_DIR.parent
RUST_DIR = DIFFTEST_DIR.parent
REPO_DIR = RUST_DIR.parent
MIN_FREE_DISK_BYTES = 12 * 1024**3
INTERNAL_CLUSTER_NAME = bytes.fromhex("77616c646f7266").decode()
INTERNAL_NAME = re.compile(rf"(?i)[-_.]?{INTERNAL_CLUSTER_NAME}")


class CommandError(Exception):
    """A subprocess exited non-zero or timed out."""


class DiskLow(Exception):
    """Free disk space fell under the floor."""


def public_name(text: str) -> str:
    """`text` without the cluster's internal name, which stays out of every recorded file."""
    return INTERNAL_NAME.sub("", text)


def log(message: str) -> None:
    """Progress line on stderr with a wall clock prefix and the cluster's internal name dropped."""
    print(f"[{time.strftime('%H:%M:%S')}] {public_name(message)}", file=sys.stderr, flush=True)


def sh(
    args: Sequence[str],
    timeout: float = 300.0,
    check: bool = True,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    stdin: str | None = None,
) -> str:
    """Run `args` with `stdin` as input, return stdout; CommandError on failure when `check`.

    kubectl and helm calls that fail before reaching the API server are retried.
    """
    retries = CLUSTER_RETRIES if args and args[0] in ("kubectl", "helm") else ()
    for attempt, pause in enumerate((*retries, None)):
        try:
            done = subprocess.run(
                list(args), capture_output=True, text=True, timeout=timeout, cwd=cwd, env=env, check=False, input=stdin
            )
        except subprocess.TimeoutExpired as error:
            raise CommandError(f"timed out after {timeout}s: {' '.join(args)}") from error
        if done.returncode == 0 or pause is None or not NOT_SENT.search(done.stderr):
            break
        log(f"{args[0]} did not reach the API server (attempt {attempt + 1}), retrying in {pause}s: {done.stderr.strip()[-200:]}")
        time.sleep(pause)
    if check and done.returncode != 0:
        raise CommandError(f"exit {done.returncode}: {' '.join(args)}\n{done.stderr.strip()[-2000:]}")
    return done.stdout


def free_disk_bytes() -> int:
    """Free bytes on the volume holding the work tree."""
    return shutil.disk_usage(REPO_DIR).free


def check_disk() -> None:
    """DiskLow when free space is under MIN_FREE_DISK_BYTES."""
    free = free_disk_bytes()
    if free < MIN_FREE_DISK_BYTES:
        raise DiskLow(f"{free / 1024**3:.1f} GiB free, floor is {MIN_FREE_DISK_BYTES / 1024**3:.0f} GiB")


def percentile(ordered: Sequence[float], q: float) -> float:
    """Linear-interpolated percentile `q` in [0, 100] of sorted values."""
    if not ordered:
        return math.nan
    rank = (len(ordered) - 1) * q / 100.0
    low = math.floor(rank)
    high = math.ceil(rank)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summarize(values: Sequence[float]) -> dict[str, Json]:
    """n, median, p90, min, max, mean and the values themselves."""
    ordered = sorted(values)
    if not ordered:
        return {"n": 0, "values": []}
    return {
        "n": len(ordered),
        "median": percentile(ordered, 50),
        "p90": percentile(ordered, 90),
        "min": ordered[0],
        "max": ordered[-1],
        "mean": sum(ordered) / len(ordered),
        "values": list(values),
    }


def write_json(path: Path, value: Json) -> None:
    """Write `value` as indented JSON with the cluster's internal name dropped, creating parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(public_name(json.dumps(value, indent=2)) + "\n")
