"""Container memory and CPU sampling through the Docker-compatible stats API."""

from __future__ import annotations

import http.client
import json
import socket
import threading
import time
from dataclasses import dataclass, field

from gwbench.common import sh

METHOD = (
    "The container runtime's Docker-compatible stats API (GET /containers/<name>/stats?stream=false) is read "
    "about every {interval}s for each container while a phase runs. Memory is memory_stats.usage, the "
    "container cgroup's memory usage as the runtime reports it (anonymous memory plus page cache). CPU is the "
    "growth of cpu_stats.cpu_usage.total_usage between consecutive readings divided by the wall time between "
    "them, in percent of one core."
)


def docker_socket() -> str:
    """Path of the Docker API unix socket of the current docker context."""
    host = sh(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"]).strip()
    if not host.startswith("unix://"):
        raise ValueError(f"docker endpoint {host!r} is not a unix socket")
    return host.removeprefix("unix://")


class UnixConnection(http.client.HTTPConnection):
    """HTTP over a unix socket."""

    def __init__(self, path: str) -> None:
        super().__init__("localhost", timeout=10)
        self.socket_path = path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(10)
        sock.connect(self.socket_path)
        self.sock = sock


@dataclass(frozen=True)
class Sample:
    """One reading of one container."""

    at: float
    container: str
    memory_bytes: int
    cpu_total_ns: int


def read(socket_path: str, container: str) -> Sample | None:
    """One stats reading, None when the container does not exist or is not running."""
    connection = UnixConnection(socket_path)
    try:
        connection.request("GET", f"/containers/{container}/stats?stream=false")
        response = connection.getresponse()
        body = response.read()
    except OSError:
        return None
    finally:
        connection.close()
    if response.status != 200:
        return None
    raw = json.loads(body)
    usage = raw.get("memory_stats", {}).get("usage")
    total = raw.get("cpu_stats", {}).get("cpu_usage", {}).get("total_usage")
    if not isinstance(usage, int) or not isinstance(total, int) or usage == 0:
        return None
    return Sample(at=time.monotonic(), container=container, memory_bytes=usage, cpu_total_ns=total)


def sample_once(socket_path: str, containers: list[str]) -> list[Sample]:
    """One reading of every running container in `containers`."""
    return [sample for container in containers if (sample := read(socket_path, container)) is not None]


def peak_cpu_percent(samples: list[Sample]) -> float | None:
    """Highest CPU use between consecutive readings of one container, in percent of one core."""
    ordered = sorted(samples, key=lambda sample: sample.at)
    rates = [
        100.0 * (b.cpu_total_ns - a.cpu_total_ns) / ((b.at - a.at) * 1e9)
        for a, b in zip(ordered, ordered[1:], strict=False)
        if b.at > a.at and b.cpu_total_ns >= a.cpu_total_ns
    ]
    return max(rates, default=None)


@dataclass
class Sampler:
    """Background sampling of a fixed set of containers; containers that are not running are skipped."""

    socket_path: str
    containers: list[str]
    interval: float = 0.5
    samples: list[Sample] = field(default_factory=list)
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def __enter__(self) -> Sampler:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=30)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.samples.extend(sample_once(self.socket_path, self.containers))
            self._stop.wait(self.interval)

    def of(self, container: str) -> list[Sample]:
        """Readings of one container."""
        return [sample for sample in self.samples if sample.container == container]
