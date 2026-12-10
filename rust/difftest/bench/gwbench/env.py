"""Machine, container runtime, image and source versions recorded with every run."""

from __future__ import annotations

import difflib
import json
import platform

from gwbench.common import BENCH_DIR, DIFFTEST_DIR, REPO_DIR, CommandError, Json, sh
from gwbench.stack import SIDES, Side

K6_IMAGE = "docker.io/grafana/k6:2.4.0@sha256:d41bb79cd8de5a7ad619b53570e3712633e8bff0937010a5c6c57a4747e7a276"
CAVEAT = (
    "Numbers come from a laptop: macOS on Apple silicon running every container, the load generator "
    "included, inside one podman virtual machine. Absolute values do not predict production; only the "
    "relative comparison between the two gateways under identical conditions is meaningful."
)


def _try(args: list[str]) -> str:
    try:
        return sh(args, timeout=60).strip()
    except (CommandError, FileNotFoundError):
        return ""


def host() -> dict[str, Json]:
    """CPU model, core count, memory and OS of the host."""
    memory = _try(["sysctl", "-n", "hw.memsize"])
    return {
        "cpu_model": _try(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor(),
        "cpu_cores": int(_try(["sysctl", "-n", "hw.ncpu"]) or 0),
        "performance_cores": int(_try(["sysctl", "-n", "hw.perflevel0.physicalcpu"]) or 0),
        "efficiency_cores": int(_try(["sysctl", "-n", "hw.perflevel1.physicalcpu"]) or 0),
        "memory_bytes": int(memory) if memory else 0,
        "os": f"macOS {_try(['sw_vers', '-productVersion'])} ({platform.machine()})",
    }


def runtime() -> dict[str, Json]:
    """Container runtime versions and the VM it runs in."""
    info = json.loads(_try(["docker", "info", "--format", "{{json .}}"]) or "{}")
    version = json.loads(_try(["docker", "version", "--format", "{{json .}}"]) or "{}")
    server = version.get("Server") or {}
    client = version.get("Client") or {}
    return {
        "description": "podman machine (applehv VM) behind the docker CLI and docker-compose",
        "client_version": client.get("Version"),
        "server_version": server.get("Version"),
        "server_components": [
            f"{c.get('Name')} {str(c.get('Version', '')).splitlines()[0]}" for c in server.get("Components", [])
        ],
        "compose_version": _try(["docker-compose", "version", "--short"]),
        "vm_cpus": info.get("NCPU"),
        "vm_memory_bytes": info.get("MemTotal"),
        "vm_os": info.get("OperatingSystem"),
        "vm_kernel": info.get("KernelVersion"),
        "cgroup_version": info.get("CgroupVersion"),
    }


def image(ref: str) -> dict[str, Json]:
    """Id, digests, creation time and platform of a local image."""
    raw = json.loads(sh(["docker", "image", "inspect", ref]))[0]
    return {
        "ref": ref,
        "id": raw.get("Id"),
        "repo_digests": raw.get("RepoDigests") or [],
        "created": raw.get("Created"),
        "platform": f"{raw.get('Os')}/{raw.get('Architecture')}",
        "uncompressed_bytes": raw.get("Size"),
    }


def side_info(side: Side) -> dict[str, Json]:
    """Image and service layout of one side."""
    return {
        "label": side.label,
        "image": image(side.image),
        "services": {role.value: service for role, service in side.services.items()},
    }


def source() -> dict[str, Json]:
    """Git commit and dirty state of the work tree both images are built from."""
    commit = _try(["git", "-C", str(REPO_DIR), "rev-parse", "HEAD"])
    commit_time = _try(["git", "-C", str(REPO_DIR), "show", "-s", "--format=%cI", "HEAD"])
    dirty = _try(["git", "-C", str(REPO_DIR), "status", "--porcelain", "--", "."])
    return {
        "git_commit": commit,
        "git_commit_time": commit_time,
        "dirty_paths": len(dirty.splitlines()),
        "note": (
            "Both images are built from this work tree (Go from the repository root, Rust from rust/). "
            "An image built before the last commit or from a dirty tree may differ from git_commit; "
            "compare each image's created time with git_commit_time."
        ),
    }


def k6() -> dict[str, Json]:
    """The load generator image."""
    return {
        "image": K6_IMAGE,
        "version": _try(["docker", "run", "--rm", K6_IMAGE, "version"]),
    }


CONFIG_PAIRS = (
    ("config/go/apiserver.yaml", "config/go/apiserver.yaml"),
    ("config/go/processor.yaml", "config/go/processor.yaml"),
    ("config/rust-gateway.yaml", "config/rust/api.yaml"),
    ("config/rust-gateway.yaml", "config/rust/worker.yaml"),
    ("config/rust-gateway.yaml", "config/rust/gc.yaml"),
    ("bench/config/rust/api.yaml", "config/rust-go/api.yaml"),
    ("bench/config/rust/worker.yaml", "config/rust-go/worker.yaml"),
    ("bench/config/rust/gc.yaml", "config/rust-go/gc.yaml"),
    ("config/llm-d-async/transport.json", "config/llm-d-async/transport.json"),
)


def config_overrides() -> list[Json]:
    """Unified diff of each bench config against the difftest config it derives from."""
    rows: list[Json] = []
    for base, bench in CONFIG_PAIRS:
        base_path = DIFFTEST_DIR / base
        bench_path = BENCH_DIR / bench
        diff = difflib.unified_diff(
            base_path.read_text().splitlines(),
            bench_path.read_text().splitlines(),
            fromfile=f"difftest/{base}",
            tofile=f"difftest/bench/{bench}",
            lineterm="",
            n=0,
        )
        rows.append({"base": f"difftest/{base}", "bench": f"difftest/bench/{bench}", "diff": "\n".join(diff)})
    return rows


def collect() -> dict[str, Json]:
    """Everything above in one object."""
    return {
        "caveat": CAVEAT,
        "host": host(),
        "runtime": runtime(),
        "source": source(),
        "load_generator": k6(),
        "python": platform.python_version(),
        "sides": {name.value: side_info(side) for name, side in SIDES.items()},
        "config_overrides": config_overrides(),
    }
