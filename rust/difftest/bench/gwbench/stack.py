"""The benchmark compose stack (project `difftest-bench`) and the sides in it."""

from __future__ import annotations

import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from enum import StrEnum

from gwbench.common import DIFFTEST_DIR, RUST_DIR, CommandError, log, sh
from gwbench.stats import docker_socket

PROJECT = "difftest-bench"
NETWORK = f"{PROJECT}_default"
TENANT_HEADER = "X-MaaS-Username"
MODEL = "difftest-model"
SEALING_KEY = RUST_DIR / "target" / "bench" / "sealing.key"
PINNED_IMAGES = {
    "go": ("localhost/batch-gateway-difftest-go:latest", "localhost/batch-gateway-bench-go:pinned"),
    "rust": ("localhost/batch-gateway-difftest-rust:latest", "localhost/batch-gateway-bench-rust:pinned"),
}
PORTS = {
    "DIFFTEST_GO_PORT": 28080,
    "DIFFTEST_GO_OBS_PORT": 28081,
    "DIFFTEST_GO_PROCESSOR_PORT": 28090,
    "DIFFTEST_RUST_PORT": 28180,
    "DIFFTEST_RUST_OBS_PORT": 28181,
    "BENCH_RUST_WORKER_OBS_PORT": 28191,
    "BENCH_RUST_GO_PORT": 28280,
    "BENCH_RUST_GO_OBS_PORT": 28281,
    "BENCH_RUST_GO_WORKER_OBS_PORT": 28291,
    "DIFFTEST_VCR_PORT": 28000,
    "DIFFTEST_VECTOR_PORT": 28686,
}
LIMITS: dict[str, dict[str, float | int]] = {
    "api": {"cpus": 2.0, "memory_bytes": 1024**3},
    "worker": {"cpus": 2.0, "memory_bytes": 1024**3},
    "gc": {"cpus": 0.5, "memory_bytes": 256 * 1024**2},
}


class SideName(StrEnum):
    """The sides under test: Go, Rust, and Rust with `compat: go`."""

    GO = "go"
    RUST = "rust"
    RUST_GO = "rust_go"


IMAGE_SIDES = (SideName.GO, SideName.RUST)
"""Sides with an image of their own; size and startup measure only these."""


class Role(StrEnum):
    """Process roles; each side runs one container per role."""

    API = "api"
    WORKER = "worker"
    GC = "gc"


@dataclass(frozen=True)
class Side:
    """One implementation: its compose services, URLs and stores."""

    name: SideName
    label: str
    services: dict[Role, str]
    api_internal_url: str
    observability_internal_url: str
    api_url: str
    health_url: str
    ready_url: str
    worker_ready_url: str
    database: str
    bucket: str
    image: str
    migrate: str | None


SIDES: dict[SideName, Side] = {
    SideName.GO: Side(
        name=SideName.GO,
        label="Go",
        services={Role.API: "go-apiserver", Role.WORKER: "go-processor", Role.GC: "go-gc"},
        api_internal_url="http://go-apiserver:8000",
        observability_internal_url="http://go-apiserver:8081",
        api_url=f"http://127.0.0.1:{PORTS['DIFFTEST_GO_PORT']}",
        health_url=f"http://127.0.0.1:{PORTS['DIFFTEST_GO_OBS_PORT']}/health",
        ready_url=f"http://127.0.0.1:{PORTS['DIFFTEST_GO_OBS_PORT']}/ready",
        worker_ready_url=f"http://127.0.0.1:{PORTS['DIFFTEST_GO_PROCESSOR_PORT']}/ready",
        database="go_gateway",
        bucket="go-gateway",
        image=PINNED_IMAGES["go"][1],
        migrate=None,
    ),
    SideName.RUST: Side(
        name=SideName.RUST,
        label="Rust",
        services={Role.API: "rust-gateway", Role.WORKER: "rust-worker", Role.GC: "rust-gc"},
        api_internal_url="http://rust-gateway:8000",
        observability_internal_url="http://rust-gateway:9090",
        api_url=f"http://127.0.0.1:{PORTS['DIFFTEST_RUST_PORT']}",
        health_url=f"http://127.0.0.1:{PORTS['DIFFTEST_RUST_OBS_PORT']}/health",
        ready_url=f"http://127.0.0.1:{PORTS['DIFFTEST_RUST_OBS_PORT']}/ready",
        worker_ready_url=f"http://127.0.0.1:{PORTS['BENCH_RUST_WORKER_OBS_PORT']}/ready",
        database="rust_gateway",
        bucket="rust-gateway",
        image=PINNED_IMAGES["rust"][1],
        migrate="rust-migrate",
    ),
    SideName.RUST_GO: Side(
        name=SideName.RUST_GO,
        label="Rust (compat: go)",
        services={Role.API: "rust-go-gateway", Role.WORKER: "rust-go-worker", Role.GC: "rust-go-gc"},
        api_internal_url="http://rust-go-gateway:8000",
        observability_internal_url="http://rust-go-gateway:9090",
        api_url=f"http://127.0.0.1:{PORTS['BENCH_RUST_GO_PORT']}",
        health_url=f"http://127.0.0.1:{PORTS['BENCH_RUST_GO_OBS_PORT']}/health",
        ready_url=f"http://127.0.0.1:{PORTS['BENCH_RUST_GO_OBS_PORT']}/ready",
        worker_ready_url=f"http://127.0.0.1:{PORTS['BENCH_RUST_GO_WORKER_OBS_PORT']}/ready",
        database="rust_go_gateway",
        bucket="rust-go-gateway",
        image=PINNED_IMAGES["rust"][1],
        migrate="rust-go-migrate",
    ),
}


def rotated[T](items: list[T], turn: int) -> list[T]:
    """`items` rotated left by `turn`, so each takes first position in turn."""
    if not items:
        return items
    shift = turn % len(items)
    return items[shift:] + items[:shift]


def http_status(url: str, timeout: float = 1.0) -> int:
    """Status of GET `url`, 0 when the connection fails."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            status: int = response.status
            return status
    except urllib.error.HTTPError as error:
        return error.code
    except (urllib.error.URLError, OSError):
        return 0


def wait_http(url: str, timeout: float = 180.0) -> None:
    """Poll `url` until it answers 200; CommandError after `timeout` seconds."""
    deadline = time.monotonic() + timeout
    while http_status(url) != 200:
        if time.monotonic() > deadline:
            raise CommandError(f"{url} did not answer 200 within {timeout}s")
        time.sleep(0.25)


class Stack:
    """docker-compose over compose.yaml plus compose.bench.yaml."""

    def __init__(self, rust_log: str) -> None:
        self.env = dict(os.environ)
        self.env["BENCH_RUST_LOG"] = rust_log
        self.socket = docker_socket()
        self.env.update({key: str(port) for key, port in PORTS.items()})
        self.env["BENCH_GO_IMAGE"] = SIDES[SideName.GO].image
        self.env["BENCH_RUST_IMAGE"] = SIDES[SideName.RUST].image

    def compose(self, *args: str, timeout: float = 300.0) -> str:
        """Run one docker-compose command against the bench project."""
        command = [
            "docker-compose",
            "-p",
            PROJECT,
            "-f",
            str(DIFFTEST_DIR / "compose.yaml"),
            "-f",
            str(DIFFTEST_DIR / "compose.bench.yaml"),
            "--profile",
            "rust",
            *args,
        ]
        return sh(command, timeout=timeout, cwd=DIFFTEST_DIR, env=self.env)

    def pin_images(self) -> None:
        """Tag the current difftest images so a rebuild mid-run changes nothing."""
        for source, pinned in PINNED_IMAGES.values():
            sh(["docker", "image", "inspect", source])
            sh(["docker", "tag", source, pinned])

    def ensure_sealing_key(self) -> None:
        """Create the Rust sealing key the bench override mounts."""
        if SEALING_KEY.exists() and SEALING_KEY.stat().st_size > 0:
            return
        SEALING_KEY.parent.mkdir(parents=True, exist_ok=True)
        SEALING_KEY.write_text(os.urandom(32).hex() + "\n")
        SEALING_KEY.chmod(0o644)

    def up(self) -> None:
        """Start every service and wait for every side's API and worker readiness."""
        self.ensure_sealing_key()
        log("stack: up")
        self.compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "240", timeout=290)
        for side in SIDES.values():
            wait_http(side.ready_url)
            wait_http(side.worker_ready_url)

    def down(self) -> None:
        """Stop the bench project and delete its volumes."""
        log("stack: down")
        self.compose("down", "--volumes", "--remove-orphans", timeout=180)

    def container(self, service: str) -> str:
        """Container name of `service`."""
        return f"{PROJECT}-{service}-1"

    def stop(self, *services: str) -> None:
        """Stop services, keeping their containers."""
        sh(["docker", "stop", "-t", "15", *(self.container(service) for service in services)], timeout=120)

    def restart(self, *services: str) -> None:
        """Stop and start services."""
        sh(["docker", "restart", "-t", "15", *(self.container(service) for service in services)], timeout=120)

    def start(self, *services: str) -> None:
        """Start stopped services."""
        sh(["docker", "start", *(self.container(service) for service in services)], timeout=120)

    def psql(self, sql: str) -> str:
        """Run SQL as the difftest superuser on the maintenance database."""
        return sh(
            ["docker", "exec", self.container("postgres"), "psql", "-U", "difftest", "-d", "postgres", "-qAt", "-c", sql]
        )

    def reset_database(self, database: str) -> None:
        """Drop and recreate `database` empty; see `migrate` for the Rust schema."""
        self.psql(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
        self.psql(f"CREATE DATABASE {database}")

    def migrate(self, side: Side) -> None:
        """Run the side's one-shot schema migration container again, waiting for it to exit 0.

        The Go side creates its schema when it starts; the Rust roles refuse an unmigrated database.
        """
        if side.migrate is not None:
            sh(["docker", "start", "--attach", self.container(side.migrate)], timeout=120)

    def reset_state(self) -> None:
        """Give every side empty databases, buckets and queues, then restart every gateway container."""
        log("stack: reset gateway state")
        gateways = [side.services[role] for side in SIDES.values() for role in Role]
        self.stop(*gateways, "llm-d-async")
        for side in SIDES.values():
            self.reset_database(side.database)
            self.migrate(side)
            self.purge_bucket(side.bucket)
        sh(["docker", "exec", self.container("redis"), "redis-cli", "FLUSHALL"])
        self.start("llm-d-async", *(side.services[Role.API] for side in SIDES.values()))
        self.start(*(side.services[role] for side in SIDES.values() for role in (Role.WORKER, Role.GC)))
        for side in SIDES.values():
            wait_http(side.ready_url)
            wait_http(side.worker_ready_url)

    def purge_bucket(self, bucket: str) -> None:
        """Delete `bucket` with everything in it through the SeaweedFS filer, recreate it empty, vacuum volumes."""
        script = (
            f'curl -sf -X DELETE "http://127.0.0.1:8888/buckets/{bucket}?recursive=true&ignoreRecursiveError=true" >/dev/null'
            f' && curl -sf -X PUT "http://127.0.0.1:8333/{bucket}" >/dev/null'
            ' && curl -sf "http://127.0.0.1:9333/vol/vacuum?garbageThreshold=0.0001" >/dev/null'
        )
        sh(["docker", "exec", self.container("seaweedfs"), "sh", "-c", script], timeout=240)
