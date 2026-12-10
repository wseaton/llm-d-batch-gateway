"""kubectl and helm against one explicit context and namespace; every mutating call prints itself first."""

from __future__ import annotations

import json
import re
import shlex
import sys
import time
from dataclasses import dataclass
from typing import Any

from gwbench.common import CommandError, Json, public_name, sh

CADVISOR_LINE = re.compile(r'^(container_[a-z_]+)\{([^}]*)\} (\S+)(?: (\d+))?$')
CADVISOR_LABEL = re.compile(r'(\w+)="([^"]*)"')
CADVISOR_METRICS = frozenset(
    {"container_cpu_usage_seconds_total", "container_memory_working_set_bytes", "container_memory_max_usage_bytes"}
)


@dataclass(frozen=True)
class Reading:
    """cAdvisor counters of one container at one kubelet housekeeping instant."""

    timestamp_ms: int
    cpu_seconds: float
    working_set_bytes: int
    max_usage_bytes: int


def public_context(context: str) -> str:
    """The kube context name as recorded in results."""
    return public_name(context) or "cluster"


@dataclass(frozen=True)
class Kube:
    """kubectl and helm bound to `context` and `namespace`."""

    context: str
    namespace: str

    def kubectl(self, *args: str) -> list[str]:
        """A kubectl argv with the context and namespace spelled out."""
        return ["kubectl", "--context", self.context, "--namespace", self.namespace, *args]

    def read(self, *args: str, timeout: float = 120.0) -> str:
        """A read-only kubectl call."""
        return sh(self.kubectl(*args), timeout=timeout)

    def read_json(self, *args: str, timeout: float = 120.0) -> dict[str, Any]:
        """A read-only kubectl call with `-o json`."""
        value = json.loads(self.read(*args, "-o", "json", timeout=timeout))
        if not isinstance(value, dict):
            raise CommandError(f"kubectl {' '.join(args)}: not a JSON object")
        return value

    def raw(self, path: str, timeout: float = 60.0) -> str:
        """`kubectl get --raw PATH` (cluster scoped, read-only)."""
        return sh(["kubectl", "--context", self.context, "get", "--raw", path], timeout=timeout)

    def mutate(self, *args: str, stdin: str | None = None, what: str = "", timeout: float = 600.0) -> str:
        """A cluster-changing kubectl call, printed before it runs."""
        argv = self.kubectl(*args)
        announce(argv, what)
        return sh(argv, timeout=timeout, stdin=stdin)

    def apply(self, objects: list[dict[str, Json]], what: str, timeout: float = 300.0) -> str:
        """`kubectl apply -f -` of `objects` as one List."""
        document = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
        return self.mutate("apply", "-f", "-", stdin=document, what=what, timeout=timeout)

    def helm_read(self, *args: str) -> str:
        """A read-only helm call."""
        return sh(["helm", *args, "--kube-context", self.context, "--namespace", self.namespace], timeout=120)

    def helm(self, *args: str, timeout: float = 900.0) -> str:
        """A cluster-changing helm call, printed before it runs."""
        argv = ["helm", *args, "--kube-context", self.context, "--namespace", self.namespace]
        announce(argv, "")
        return sh(argv, timeout=timeout)

    def exec(self, pod: str, container: str, command: list[str], timeout: float, merge_stderr: bool = False) -> str:
        """Run `command` in `pod`; its stdout, with stderr appended in order when `merge_stderr`."""
        inner = ["sh", "-c", f"{shlex.join(command)} 2>&1"] if merge_stderr else command
        argv = self.kubectl("exec", pod, "-c", container, "--", *inner)
        announce(argv, "")
        return sh(argv, timeout=timeout)

    def cadvisor(self, node: str) -> dict[tuple[str, str], Reading]:
        """cAdvisor readings of every container of this namespace on `node`, keyed by (pod, container)."""
        text = self.raw(f"/api/v1/nodes/{node}/proxy/metrics/cadvisor")
        fields: dict[tuple[str, str], dict[str, tuple[float, int]]] = {}
        for line in text.splitlines():
            if not line.startswith("container_"):
                continue
            match = CADVISOR_LINE.match(line)
            if match is None or match.group(1) not in CADVISOR_METRICS:
                continue
            labels = dict(CADVISOR_LABEL.findall(match.group(2)))
            container = labels.get("container", "")
            if labels.get("namespace") != self.namespace or container in ("", "POD"):
                continue
            stamp = int(match.group(4)) if match.group(4) else int(time.time() * 1000)
            fields.setdefault((labels.get("pod", ""), container), {})[match.group(1)] = (float(match.group(3)), stamp)
        readings: dict[tuple[str, str], Reading] = {}
        for key, values in fields.items():
            if len(values) < len(CADVISOR_METRICS):
                continue
            readings[key] = Reading(
                timestamp_ms=max(stamp for _, stamp in values.values()),
                cpu_seconds=values["container_cpu_usage_seconds_total"][0],
                working_set_bytes=int(values["container_memory_working_set_bytes"][0]),
                max_usage_bytes=int(values["container_memory_max_usage_bytes"][0]),
            )
        return readings

    def cadvisor_after(self, node: str, keys: list[tuple[str, str]], after_ms: int, timeout_s: float = 30.0) -> dict[tuple[str, str], Reading]:
        """cAdvisor readings of `keys` once every one is stamped at or after `after_ms`."""
        deadline = time.monotonic() + timeout_s
        while True:
            readings = self.cadvisor(node)
            fresh = {key: readings[key] for key in keys if key in readings and readings[key].timestamp_ms >= after_ms}
            if len(fresh) == len(keys) or time.monotonic() > deadline:
                return fresh
            time.sleep(1.0)


def announce(argv: list[str], what: str) -> None:
    """Print a cluster-changing command on stderr."""
    suffix = f"  < {what}" if what else ""
    print(public_name(f"+ {shlex.join(argv)}{suffix}"), file=sys.stderr, flush=True)
