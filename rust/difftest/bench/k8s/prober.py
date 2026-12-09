"""Startup prober: a native sidecar in the gateway's pod that shares its process namespace.

Polls /proc until a process named TARGET_COMM exists (the gateway after exec), and the
gateway's /health and /ready on 127.0.0.1:OBS_PORT until each answers 200. Prints one
JSON line with every instant on CLOCK_MONOTONIC, which the pod's containers share with
the node, then idles until the pod is deleted.
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import sys
import time

TARGET_COMM = os.environ["TARGET_COMM"]
OBS_PORT = int(os.environ["OBS_PORT"])
SLEEP_S = float(os.environ.get("POLL_SLEEP_S", "0.001"))
TIMEOUT_S = float(os.environ.get("TIMEOUT_S", "120"))


def target_running() -> bool:
    """A process named TARGET_COMM is visible."""
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/comm") as comm:
                if comm.read().strip() == TARGET_COMM:
                    return True
        except OSError:
            continue
    return False


def ok(path: str) -> bool:
    """GET path answers 200."""
    connection = http.client.HTTPConnection("127.0.0.1", OBS_PORT, timeout=0.05)
    try:
        connection.request("GET", path)
        return connection.getresponse().status == 200
    except OSError:
        return False
    finally:
        connection.close()


def main() -> int:
    """Record exec, first /health 200 and first /ready 200."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    started = time.monotonic_ns()
    exec_ns: int | None = None
    health_ns: int | None = None
    ready_ns: int | None = None
    polls = 0
    while ready_ns is None or health_ns is None:
        if (time.monotonic_ns() - started) / 1e9 > TIMEOUT_S:
            break
        if exec_ns is None:
            if target_running():
                exec_ns = time.monotonic_ns()
            else:
                time.sleep(SLEEP_S)
                continue
        polls += 1
        if health_ns is None and ok("/health"):
            health_ns = time.monotonic_ns()
        if ready_ns is None and ok("/ready"):
            ready_ns = time.monotonic_ns()
        time.sleep(SLEEP_S)
    print(
        "BENCH_STARTUP "
        + json.dumps(
            {
                "comm": TARGET_COMM,
                "prober_start_ns": started,
                "exec_ns": exec_ns,
                "health_ns": health_ns,
                "ready_ns": ready_ns,
                "polls": polls,
            }
        ),
        flush=True,
    )
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    sys.exit(main())
