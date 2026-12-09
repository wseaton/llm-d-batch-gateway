"""The cluster bench stack: rendering, deployment, state reset and teardown of bench-labeled resources."""

from __future__ import annotations

import copy
import io
import json
import secrets
import shutil
import subprocess
import tarfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from gwbench.common import BENCH_DIR, DIFFTEST_DIR, REPO_DIR, RUST_DIR, CommandError, Json, log, sh
from gwbench.kube import Kube
from gwbench.stack import Role, SideName

K8S_DIR = BENCH_DIR / "k8s"
PART_OF = "app.kubernetes.io/part-of=batch-gateway-bench"
CPU_NODE_CLASS = "cd-hp-a96-genoa"
PULL_SECRET = "quay-wseaton-pull"
TENANT_HEADER = "X-MaaS-Username"
VCR_MODEL = "difftest-model"
REAL_MODEL = "Qwen/Qwen2.5-32B-Instruct"
GO_RELEASE_TAG = "v1.1.0"
GO_IMAGES = {
    "apiserver": "ghcr.io/llm-d/batch-gateway-apiserver:v1.1.0@sha256:b286383ba7ce5a607b20d4ca587aa45ad324d42aa3f2bafa436f964f0274d05a",
    "processor": "ghcr.io/llm-d/batch-gateway-processor:v1.1.0@sha256:f1be146897270b097c18bb3d1208de63015663d83c790792ab4fc9267d4c6ed8",
    "gc": "ghcr.io/llm-d/batch-gateway-gc:v1.1.0@sha256:1241c5b72b77236745b773a65e48c52ff21b190fd789d0e5f424332a25daf8b5",
}
PROBER_IMAGE = "docker.io/library/python:3.13-alpine@sha256:758d04216452bb905dc25d2c34792b88c111eb4306b754a4cabb655293fca8a5"
DEPS_DEPLOYMENTS = ("bench-postgres", "bench-valkey", "bench-seaweedfs", "bench-vcr", "bench-llm-d-async")
STARTUP_TIMEOUT_S = 180.0
SECRETS = ("bench-deps", "bench-go", "bench-go-startup", "bench-rs", "bench-rs-startup", "bench-rs-sealing")


@dataclass(frozen=True)
class Workload:
    """One role's controller."""

    kind: str
    name: str
    component: str


@dataclass(frozen=True)
class ClusterSide:
    """One gateway as installed by its chart."""

    name: SideName
    release: str
    chart_values: Path
    workloads: dict[Role, Workload]
    api_service: str
    api_container: str
    observability_port: int
    comm: str
    database: str
    startup_database: str
    bucket: str
    secret: str
    queue_prefix: str

    @property
    def label(self) -> str:
        """Display name."""
        return "Go" if self.name is SideName.GO else "Rust"

    @property
    def api_url(self) -> str:
        """The API Service as seen from inside the namespace."""
        return f"http://{self.api_service}:8000"

    def selector(self, role: Role) -> str:
        """Label selector of the pods of `role`."""
        return f"app.kubernetes.io/instance={self.release},app.kubernetes.io/component={self.workloads[role].component}"


SIDES: dict[SideName, ClusterSide] = {
    SideName.GO: ClusterSide(
        name=SideName.GO,
        release="bench-go",
        chart_values=K8S_DIR / "values" / "go.yaml",
        workloads={
            Role.API: Workload("deployment", "bench-go-batch-gateway-apiserver", "apiserver"),
            Role.WORKER: Workload("statefulset", "bench-go-batch-gateway-processor", "processor"),
            Role.GC: Workload("deployment", "bench-go-batch-gateway-gc", "gc"),
        },
        api_service="bench-go-batch-gateway-apiserver",
        api_container="apiserver",
        observability_port=8081,
        comm="batch-gateway-a",
        database="bench_go",
        startup_database="bench_go_startup",
        bucket="bench-go",
        secret="bench-go",
        queue_prefix="bench-go",
    ),
    SideName.RUST: ClusterSide(
        name=SideName.RUST,
        release="bench-rs",
        chart_values=K8S_DIR / "values" / "rust.yaml",
        workloads={
            Role.API: Workload("deployment", "bench-rs-batch-gateway-api", "api"),
            Role.WORKER: Workload("deployment", "bench-rs-batch-gateway-worker", "worker"),
            Role.GC: Workload("deployment", "bench-rs-batch-gateway-gc", "gc"),
        },
        api_service="bench-rs-batch-gateway-api",
        api_container="batch-gateway",
        observability_port=9090,
        comm="batch-gateway",
        database="bench_rs",
        startup_database="bench_rs_startup",
        bucket="bench-rs",
        secret="bench-rs",
        queue_prefix="bench-rs",
    ),
}


def split_image(ref: str) -> dict[str, str]:
    """repository, tag and digest of an image reference."""
    repository, _, digest = ref.partition("@")
    tag = ""
    if ":" in repository.rsplit("/", 1)[-1]:
        repository, _, tag = repository.rpartition(":")
    if not digest and not tag:
        raise CommandError(f"image {ref} has neither a tag nor a digest")
    return {"repository": repository, "tag": tag, "digest": digest}


@dataclass(frozen=True)
class Cluster:
    """The bench in one namespace: the gateways on `gateway_node`, dependencies elsewhere."""

    kube: Kube
    rust_image: str
    gateway_node: str
    work_dir: Path

    def go_chart(self) -> Path:
        """The Go chart at the release tag, extracted with `git archive` (read-only)."""
        target = self.work_dir / "charts" / "go"
        if not (target / "Chart.yaml").exists():
            extract = self.work_dir / "charts" / "extract"
            with tarfile.open(fileobj=io.BytesIO(git_archive(GO_RELEASE_TAG, "charts/batch-gateway"))) as tar:
                tar.extractall(extract, filter="data")
            shutil.rmtree(target, ignore_errors=True)
            shutil.move(extract / "charts" / "batch-gateway", target)
            shutil.rmtree(extract)
        return target

    def placement(self, side: ClusterSide) -> dict[str, Json]:
        """Node selector and pod labels of every gateway pod."""
        return {
            "nodeSelector": {"kubernetes.io/hostname": self.gateway_node, "node.kubernetes.io/instance-type": CPU_NODE_CLASS},
            "podLabels": {"bench.llm-d.ai/placement": "gateway", "bench.llm-d.ai/side": side.name.value},
        }

    def overlay(self, side: ClusterSide) -> Path:
        """The generated values overlay: images and placement."""
        place = self.placement(side)
        values: dict[str, Json]
        if side.name is SideName.GO:
            values = {}
            for component, ref in GO_IMAGES.items():
                image = split_image(ref)
                section: dict[str, Json] = {"image": {"repository": image["repository"], "tag": image["tag"], "digest": image["digest"]}}
                section["nodeSelector"] = place["nodeSelector"]
                if component != "gc":
                    section["podLabels"] = place["podLabels"]
                values[component] = section
        else:
            image = split_image(self.rust_image)
            values = {"image": {"repository": image["repository"], "tag": image["tag"], "digest": image["digest"]}, **place}
        path = self.work_dir / "values" / f"{side.release}-overlay.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(values, indent=2) + "\n")
        return path

    def chart(self, side: ClusterSide) -> Path:
        """The chart directory of `side`."""
        return self.go_chart() if side.name is SideName.GO else RUST_DIR / "deploy" / "chart" / "batch-gateway"

    def helm_args(self, side: ClusterSide) -> list[str]:
        """Release, chart and values of `side`."""
        return [side.release, str(self.chart(side)), "-f", str(side.chart_values), "-f", str(self.overlay(side))]

    def config_maps(self) -> list[dict[str, Json]]:
        """ConfigMaps built from repository files."""
        def config_map(name: str, files: dict[str, Path]) -> dict[str, Json]:
            return {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": name, "labels": {"app.kubernetes.io/part-of": "batch-gateway-bench"}},
                "data": {key: path.read_text() for key, path in files.items()},
            }

        return [
            config_map(
                "bench-vcr-files",
                {
                    "entrypoint.sh": DIFFTEST_DIR / "config" / "vcr" / "entrypoint.sh",
                    "vcr-dataset.jsonl": DIFFTEST_DIR / "fixtures" / "vcr-dataset.jsonl",
                },
            ),
            config_map("bench-llm-d-async", {"transport.json": K8S_DIR / "llm-d-async-transport.json"}),
            config_map("bench-k6", {"api.js": BENCH_DIR / "k6" / "api.js", "batch.js": BENCH_DIR / "k6" / "batch.js"}),
            config_map("bench-prober", {"prober.py": K8S_DIR / "prober.py"}),
        ]

    def secret_objects(self, placeholder: bool) -> list[dict[str, Json]]:
        """Every bench Secret, with random credentials or, for a dry run, placeholders."""
        def token() -> str:
            return "dry-run-placeholder" if placeholder else secrets.token_hex(24)

        postgres_password, bench_password, redis_password = token(), token(), token()
        redis_url = f"redis://:{redis_password}@bench-valkey:6379/0"

        def pg(database: str) -> str:
            return f"postgresql://bench:{bench_password}@bench-postgres:5432/{database}?sslmode=disable"

        def secret(name: str, data: dict[str, str]) -> dict[str, Json]:
            return {
                "apiVersion": "v1",
                "kind": "Secret",
                "type": "Opaque",
                "metadata": {"name": name, "labels": {"app.kubernetes.io/part-of": "batch-gateway-bench"}},
                "stringData": dict(data),
            }

        go, rust = SIDES[SideName.GO], SIDES[SideName.RUST]
        return [
            secret(
                "bench-deps",
                {"postgres-password": postgres_password, "bench-password": bench_password, "redis-password": redis_password, "redis-url": redis_url},
            ),
            secret(go.secret, {"postgresql-url": pg(go.database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(f"{go.secret}-startup", {"postgresql-url": pg(go.startup_database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(rust.secret, {"postgres-url": pg(rust.database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(f"{rust.secret}-startup", {"postgres-url": pg(rust.startup_database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret("bench-rs-sealing", {"k1.key": "0" * 64 if placeholder else secrets.token_hex(32)}),
        ]

    def render(self) -> list[Path]:
        """Write every manifest under work_dir/rendered (Secrets with placeholders) and return the files."""
        out = self.work_dir / "rendered"
        out.mkdir(parents=True, exist_ok=True)
        files: list[Path] = []

        def write(name: str, text: str) -> None:
            path = out / name
            path.write_text(text)
            files.append(path)

        write("00-secrets.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": self.secret_objects(placeholder=True)}, indent=2))
        write("10-configmaps.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": self.config_maps()}, indent=2))
        write("20-deps.yaml", (K8S_DIR / "manifests" / "deps.yaml").read_text())
        for index, side in enumerate(SIDES.values()):
            text = sh(["helm", "template", *self.helm_args(side), "--namespace", self.kube.namespace], timeout=120)
            write(f"{30 + index}-{side.release}.yaml", text)
        write("40-loadgen.yaml", (K8S_DIR / "manifests" / "loadgen.yaml").read_text())
        pods: list[Json] = []
        for side in SIDES.values():
            rendered = json.loads(sh(self.kube.kubectl("apply", "--dry-run=client", "-o", "json", "-f", str(out / f"{30 + list(SIDES).index(side.name)}-{side.release}.yaml")), timeout=120))
            items = rendered.get("items", [rendered])
            workload = side.workloads[Role.API]
            template = next(i["spec"]["template"]["spec"] for i in items if i["kind"].lower() == workload.kind and i["metadata"]["name"] == workload.name)
            pods.append(startup_pod(side, template, f"bench-startup-{side.name.value}-dryrun"))
        write("50-startup-pods.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": pods}, indent=2))
        return files

    def validate(self, files: list[Path]) -> None:
        """`kubectl apply --dry-run=client` of every rendered file against the context."""
        for path in files:
            out = sh(self.kube.kubectl("apply", "--dry-run=client", "-f", str(path)), timeout=120)
            log(f"dry run {path.name}: {len(out.splitlines())} objects valid")

    def preflight(self) -> None:
        """Read-only checks: namespace, pull secret, gateway node class."""
        self.kube.read("get", "namespace", self.kube.namespace)
        self.kube.read("get", "secret", PULL_SECRET)
        node = json.loads(sh(["kubectl", "--context", self.kube.context, "get", "node", self.gateway_node, "-o", "json"]))
        kind = node["metadata"]["labels"].get("node.kubernetes.io/instance-type")
        if kind != CPU_NODE_CLASS:
            raise CommandError(f"gateway node {self.gateway_node} is {kind}, not {CPU_NODE_CLASS}")

    def deploy(self) -> None:
        """Create every bench resource in order and wait for each to be ready."""
        self.preflight()
        existing = {name for name in SECRETS if self.kube.read("get", "secret", name, "--ignore-not-found", "-o", "name").strip()}
        if not existing:
            self.kube.apply(self.secret_objects(placeholder=False), what="bench Secrets (random credentials)")
        elif existing != set(SECRETS):
            raise CommandError(f"some bench Secrets exist ({sorted(existing)}) and others do not; run teardown first")
        self.kube.apply(self.config_maps(), what="bench ConfigMaps")
        self.kube.mutate("apply", "-f", str(K8S_DIR / "manifests" / "deps.yaml"))
        for name in DEPS_DEPLOYMENTS:
            self.kube.mutate("rollout", "status", f"deployment/{name}", "--timeout=15m", timeout=960)
        self.kube.mutate("wait", "--for=condition=complete", "job/bench-buckets", "--timeout=5m", timeout=330)
        for side in SIDES.values():
            self.kube.helm("upgrade", "--install", *self.helm_args(side), "--wait", "--timeout", "10m")
        self.kube.mutate("apply", "-f", str(K8S_DIR / "manifests" / "loadgen.yaml"))
        self.kube.mutate("wait", "--for=condition=Ready", "pod/bench-loadgen", "pod/bench-registry", "--timeout=5m", timeout=330)

    def teardown(self) -> None:
        """Uninstall both releases and delete every resource labeled part-of=batch-gateway-bench."""
        for side in SIDES.values():
            self.kube.helm("uninstall", side.release, "--ignore-not-found", "--wait")
        self.kube.mutate(
            "delete", "pod,deployment,statefulset,service,configmap,secret,job,serviceaccount",
            "-l", PART_OF, "--ignore-not-found", "--wait=true", timeout=600,
        )

    def scale(self, side: ClusterSide, role: Role, replicas: int) -> None:
        """Scale one role of one side."""
        workload = side.workloads[role]
        self.kube.mutate("scale", f"{workload.kind}/{workload.name}", f"--replicas={replicas}")

    def replicas(self, side: ClusterSide, role: Role) -> int:
        """Desired replicas of one role."""
        workload = side.workloads[role]
        return int(self.kube.read("get", f"{workload.kind}/{workload.name}", "-o", "jsonpath={.spec.replicas}").strip() or "0")

    def wait_rollout(self, side: ClusterSide, role: Role) -> None:
        """Wait until one role is fully rolled out."""
        workload = side.workloads[role]
        self.kube.mutate("rollout", "status", f"{workload.kind}/{workload.name}", "--timeout=10m", timeout=630)

    def wait_gone(self, side: ClusterSide, role: Role, timeout_s: float = 300.0) -> None:
        """Wait until no pod of one role exists."""
        deadline = time.monotonic() + timeout_s
        while self.kube.read_json("get", "pods", "-l", side.selector(role))["items"]:
            if time.monotonic() > deadline:
                raise CommandError(f"{side.label} {role} pods still exist after {timeout_s:.0f}s")
            time.sleep(1.0)

    def restart(self, side: ClusterSide, role: Role) -> None:
        """Rolling restart of one role, waiting for it to finish."""
        workload = side.workloads[role]
        self.kube.mutate("rollout", "restart", f"{workload.kind}/{workload.name}")
        self.wait_rollout(side, role)

    def psql(self, sql: str) -> None:
        """Run SQL as the Postgres superuser in the bench Postgres."""
        self.kube.mutate("exec", "deployment/bench-postgres", "-c", "postgres", "--", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "postgres", "-c", sql)

    def reset_database(self, database: str) -> None:
        """Drop and recreate one bench database."""
        self.psql(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
        self.psql(f"CREATE DATABASE {database} OWNER bench")

    def purge_bucket(self, bucket: str) -> None:
        """Delete a bucket with its objects through the SeaweedFS filer, recreate it empty and vacuum."""
        script = (
            f'curl -sf -X DELETE "http://127.0.0.1:8888/buckets/{bucket}?recursive=true&ignoreRecursiveError=true" >/dev/null'
            f' && curl -sf -X PUT "http://127.0.0.1:8333/{bucket}" >/dev/null'
            ' && curl -sf "http://127.0.0.1:9333/vol/vacuum?garbageThreshold=0.0001" >/dev/null'
        )
        self.kube.mutate("exec", "deployment/bench-seaweedfs", "--", "sh", "-c", script, timeout=300)

    def flush_queues(self) -> None:
        """FLUSHALL on the bench Valkey."""
        self.kube.mutate("exec", "deployment/bench-valkey", "--", "sh", "-c", 'valkey-cli -a "$REDIS_PASSWORD" --no-auth-warning FLUSHALL')

    def reset_state(self) -> None:
        """Every gateway pod stopped, empty databases, buckets and queues, then every role started again."""
        wanted = {(side.name, role): self.replicas(side, role) for side in SIDES.values() for role in Role}
        for side in SIDES.values():
            for role in Role:
                self.scale(side, role, 0)
        for side in SIDES.values():
            for role in Role:
                self.wait_gone(side, role)
            self.reset_database(side.database)
            self.purge_bucket(side.bucket)
        self.flush_queues()
        for side in SIDES.values():
            for role in Role:
                self.scale(side, role, wanted[(side.name, role)] or 1)
        for side in SIDES.values():
            for role in Role:
                self.wait_rollout(side, role)

    def pods(self, side: ClusterSide, role: Role) -> list[dict[str, Any]]:
        """Running pods of one role."""
        items = self.kube.read_json("get", "pods", "-l", side.selector(role), "--field-selector=status.phase=Running")["items"]
        return [item for item in items if isinstance(item, dict) and not item["metadata"].get("deletionTimestamp")]

    def loadgen_node(self) -> str:
        """Node of the load generator pod."""
        return self.kube.read("get", "pod", "bench-loadgen", "-o", "jsonpath={.spec.nodeName}").strip()


def startup_pod(side: ClusterSide, template_spec: dict[str, Any], name: str) -> dict[str, Json]:
    """A pod from the API pod template, pointed at the startup database, with the prober sidecar."""
    spec: dict[str, Any] = copy.deepcopy(template_spec)
    spec["restartPolicy"] = "Never"
    spec["shareProcessNamespace"] = True
    spec["terminationGracePeriodSeconds"] = 1
    for volume in spec.get("volumes", []):
        for source in volume.get("projected", {}).get("sources", []):
            if source.get("secret", {}).get("name") == side.secret:
                source["secret"]["name"] = f"{side.secret}-startup"
        if volume.get("secret", {}).get("secretName") == side.secret:
            volume["secret"]["secretName"] = f"{side.secret}-startup"
    spec.setdefault("volumes", []).append({"name": "bench-prober", "configMap": {"name": "bench-prober"}})
    spec.setdefault("initContainers", []).append(
        {
            "name": "prober",
            "image": PROBER_IMAGE,
            "restartPolicy": "Always",
            "command": ["python", "-u", "/prober/prober.py"],
            "env": [
                {"name": "TARGET_COMM", "value": side.comm},
                {"name": "OBS_PORT", "value": str(side.observability_port)},
                {"name": "TIMEOUT_S", "value": str(int(STARTUP_TIMEOUT_S))},
            ],
            "resources": {"requests": {"cpu": "1", "memory": "128Mi"}, "limits": {"cpu": "1", "memory": "128Mi"}},
            "securityContext": {
                "runAsNonRoot": True,
                "runAsUser": 65532,
                "allowPrivilegeEscalation": False,
                "readOnlyRootFilesystem": True,
                "capabilities": {"drop": ["ALL"]},
            },
            "volumeMounts": [{"name": "bench-prober", "mountPath": "/prober", "readOnly": True}],
        }
    )
    labels: dict[str, Json] = {
        "app.kubernetes.io/part-of": "batch-gateway-bench",
        "bench.llm-d.ai/placement": "gateway",
        "bench.llm-d.ai/side": side.name.value,
        "bench.llm-d.ai/startup": "true",
    }
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "labels": labels}, "spec": spec}


def git_archive(ref: str, path: str) -> bytes:
    """Bytes of `git archive` of `path` at `ref` (read-only)."""
    done = subprocess.run(["git", "-C", str(REPO_DIR), "archive", "--format=tar", ref, path], capture_output=True, timeout=60, check=False)
    if done.returncode != 0:
        raise CommandError(f"git archive {ref} {path}: {done.stderr.decode()[-500:]}")
    return done.stdout


def default_gateway_node(context: str) -> str:
    """The first node of the CPU class by name."""
    names = sh(
        ["kubectl", "--context", context, "get", "nodes", "-l", f"node.kubernetes.io/instance-type={CPU_NODE_CLASS}", "-o", "jsonpath={.items[*].metadata.name}"]
    ).split()
    if len(names) < 2:
        raise CommandError(f"need two {CPU_NODE_CLASS} nodes (gateways and load generator apart), found {names}")
    return sorted(names)[0]
