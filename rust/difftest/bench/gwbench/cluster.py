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
from gwbench.stack import IMAGE_SIDES, Role, SideName

K8S_DIR = BENCH_DIR / "k8s"
PART_OF = "app.kubernetes.io/part-of=batch-gateway-bench"
GPU_TAINT_TOLERATION: dict[str, Json] = {"key": "is_gpu", "operator": "Exists", "effect": "PreferNoSchedule"}
BENCH_RELEASES = ("bench-go", "bench-rs", "bench-rs-go")
STARTUP_POD_CPU = 3.0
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
SECRETS = ("bench-deps", "bench-go", "bench-go-startup", "bench-rs", "bench-rs-startup", "bench-rs-go", "bench-rs-sealing")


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
    label: str
    release: str
    chart_values: tuple[Path, ...]
    workloads: dict[Role, Workload]
    api_service: str
    api_container: str
    observability_port: int
    comm: str
    database: str
    startup_database: str | None
    bucket: str
    secret: str
    queue_prefix: str

    def startup_db(self) -> str:
        """The database startup pods use; only sides with their own image have one."""
        if self.startup_database is None:
            raise CommandError(f"{self.label} has no startup database")
        return self.startup_database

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
        label="Go",
        release="bench-go",
        chart_values=(K8S_DIR / "values" / "go.yaml",),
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
        label="Rust",
        release="bench-rs",
        chart_values=(K8S_DIR / "values" / "rust.yaml",),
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
    SideName.RUST_GO: ClusterSide(
        name=SideName.RUST_GO,
        label="Rust (compat: go)",
        release="bench-rs-go",
        chart_values=(K8S_DIR / "values" / "rust.yaml", K8S_DIR / "values" / "rust-go.yaml"),
        workloads={
            Role.API: Workload("deployment", "bench-rs-go-batch-gateway-api", "api"),
            Role.WORKER: Workload("deployment", "bench-rs-go-batch-gateway-worker", "worker"),
            Role.GC: Workload("deployment", "bench-rs-go-batch-gateway-gc", "gc"),
        },
        api_service="bench-rs-go-batch-gateway-api",
        api_container="batch-gateway",
        observability_port=9090,
        comm="batch-gateway",
        database="bench_rs_go",
        startup_database=None,
        bucket="bench-rs-go",
        secret="bench-rs-go",
        queue_prefix="bench-rs-go",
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
    loadgen_node: str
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
        """Node selector, toleration of the soft GPU taint and pod labels of every gateway pod."""
        return {
            "nodeSelector": {"kubernetes.io/hostname": self.gateway_node},
            "tolerations": [dict(GPU_TAINT_TOLERATION)],
            "podLabels": {"bench.llm-d.ai/placement": "gateway", "bench.llm-d.ai/side": side.name.value},
        }

    @staticmethod
    def local_objects(text: str) -> list[dict[str, Any]]:
        """The objects `kubectl create --dry-run=client -o json` prints, one JSON document after another."""
        decoder = json.JSONDecoder()
        objects: list[dict[str, Any]] = []
        position = 0
        while position < len(text):
            if text[position].isspace():
                position += 1
                continue
            value, position = decoder.raw_decode(text, position)
            objects.extend(value.get("items", [value]))
        return objects

    def placed(self, path: Path) -> list[dict[str, Any]]:
        """The objects of a static manifest with node placement: the load generator on its node, the rest off both bench nodes."""
        items = self.local_objects(sh(self.kube.kubectl("create", "--dry-run=client", "-o", "json", "-f", str(path)), timeout=120))
        avoid = {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [
                        {"matchExpressions": [{"key": "kubernetes.io/hostname", "operator": "NotIn", "values": [self.gateway_node, self.loadgen_node]}]}
                    ]
                }
            }
        }
        for item in items:
            spec = item["spec"] if item["kind"] == "Pod" else item.get("spec", {}).get("template", {}).get("spec")
            if spec is None:
                continue
            labels = item["metadata"].get("labels", {}) if item["kind"] == "Pod" else item["spec"]["template"]["metadata"].get("labels", {})
            if labels.get("bench.llm-d.ai/placement") == "loadgen":
                spec["nodeSelector"] = {"kubernetes.io/hostname": self.loadgen_node}
            else:
                spec["affinity"] = {**spec.get("affinity", {}), **copy.deepcopy(avoid)}
        return items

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
                section["tolerations"] = place["tolerations"]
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
        values = [arg for path in side.chart_values for arg in ("-f", str(path))]
        return [side.release, str(self.chart(side)), *values, "-f", str(self.overlay(side))]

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

        go, rust, rust_go = SIDES[SideName.GO], SIDES[SideName.RUST], SIDES[SideName.RUST_GO]
        return [
            secret(
                "bench-deps",
                {"postgres-password": postgres_password, "bench-password": bench_password, "redis-password": redis_password, "redis-url": redis_url},
            ),
            secret(go.secret, {"postgresql-url": pg(go.database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(f"{go.secret}-startup", {"postgresql-url": pg(go.startup_db()), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(rust.secret, {"postgres-url": pg(rust.database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(f"{rust.secret}-startup", {"postgres-url": pg(rust.startup_db()), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
            secret(rust_go.secret, {"postgres-url": pg(rust_go.database), "redis-url": redis_url, "s3-secret-access-key": "bench"}),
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
        write("20-deps.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": self.placed(K8S_DIR / "manifests" / "deps.yaml")}, indent=2))
        for index, side in enumerate(SIDES.values()):
            text = sh(["helm", "template", *self.helm_args(side), "--namespace", self.kube.namespace], timeout=120)
            write(f"{30 + index}-{side.release}.yaml", text)
        write("40-loadgen.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": self.placed(K8S_DIR / "manifests" / "loadgen.yaml")}, indent=2))
        write("50-startup-pods.json", json.dumps({"apiVersion": "v1", "kind": "List", "items": self.startup_pods()}, indent=2))
        return files

    def startup_pods(self) -> list[dict[str, Json]]:
        """One dry-run startup pod per side with its own image, from the API pod template the chart renders."""
        pods: list[dict[str, Json]] = []
        for side in (SIDES[name] for name in IMAGE_SIDES):
            text = sh(["helm", "template", *self.helm_args(side), "--namespace", self.kube.namespace], timeout=120)
            items = self.local_objects(sh(self.kube.kubectl("create", "--dry-run=client", "-o", "json", "-f", "-"), stdin=text, timeout=120))
            workload = side.workloads[Role.API]
            template = next(i["spec"]["template"]["spec"] for i in items if i["kind"].lower() == workload.kind and i["metadata"]["name"] == workload.name)
            pods.append(startup_pod(side, template, f"bench-startup-{side.name.value}-dryrun"))
        return pods

    def validate(self, files: list[Path]) -> None:
        """`kubectl apply --dry-run=client` of every rendered file.

        The startup pods are also validated server-side, which persists nothing, once the releases' service
        accounts exist; before that the server rejects them, and `deploy` runs that check after the installs.
        """
        installed = self.service_accounts_exist()
        for path in files:
            mode = "server" if path.name.startswith("50-") and installed else "client"
            out = sh(self.kube.kubectl("apply", f"--dry-run={mode}", "-f", str(path)), timeout=120)
            log(f"dry run ({mode}) {path.name}: {len(out.splitlines())} objects valid")

    def service_accounts_exist(self) -> bool:
        """Whether every startup pod's service account exists in the namespace."""
        names = {str(spec.get("serviceAccountName", "default")) for pod in self.startup_pods() if isinstance(spec := pod["spec"], dict)}
        return all(self.kube.read("get", "serviceaccount", name, "--ignore-not-found", "-o", "name").strip() for name in names)

    def gateway_needs(self) -> Capacity:
        """CPU, memory and pods every release requests, plus one startup pod."""
        need = Capacity(cpu=STARTUP_POD_CPU, memory=1024**3 + 128 * 1024**2, pods=1)
        for side in SIDES.values():
            text = sh(["helm", "template", *self.helm_args(side), "--namespace", self.kube.namespace], timeout=120)
            for item in self.local_objects(sh(self.kube.kubectl("create", "--dry-run=client", "-o", "json", "-f", "-"), stdin=text, timeout=120)):
                if item["kind"] not in ("Deployment", "StatefulSet"):
                    continue
                replicas = int(item["spec"].get("replicas", 1))
                pod = requests_of(item["spec"]["template"]["spec"])
                need = need + Capacity(cpu=pod.cpu * replicas, memory=pod.memory * replicas, pods=replicas)
        return need

    def loadgen_needs(self) -> Capacity:
        """What the load generator pod requests."""
        pod = next(item for item in self.placed(K8S_DIR / "manifests" / "loadgen.yaml") if item["metadata"]["name"] == "bench-loadgen")
        return requests_of(pod["spec"])

    def preflight(self) -> None:
        """Read-only checks: namespace, pull secret, distinct nodes, room for the gateways and the load generator."""
        self.kube.read("get", "namespace", self.kube.namespace)
        self.kube.read("get", "secret", PULL_SECRET)
        if self.gateway_node == self.loadgen_node:
            raise CommandError("the gateway node and the load generator node must differ")
        for node, need, what in (
            (self.gateway_node, self.gateway_needs(), "every gateway release and a startup pod"),
            (self.loadgen_node, self.loadgen_needs(), "the load generator"),
        ):
            free = free_capacity(self.kube.context, node)
            log(f"node {node}: free {free.describe()}; needed for {what}: {need.describe()}")
            if free.cpu < need.cpu or free.memory < need.memory or free.pods < need.pods:
                raise CommandError(
                    f"node {node} cannot hold {what}: free {free.describe()}, needed {need.describe()}. "
                    "Pick other nodes with --gateway-node and --loadgen-node, or leave them out to choose automatically."
                )

    def deploy(self) -> None:
        """Create every bench resource in order and wait for each to be ready."""
        self.preflight()
        existing = {name for name in SECRETS if self.kube.read("get", "secret", name, "--ignore-not-found", "-o", "name").strip()}
        if not existing:
            self.kube.apply(self.secret_objects(placeholder=False), what="bench Secrets (random credentials)")
        elif existing != set(SECRETS):
            raise CommandError(f"some bench Secrets exist ({sorted(existing)}) and others do not; run teardown first")
        self.kube.apply(self.config_maps(), what="bench ConfigMaps")
        self.kube.mutate("delete", "job/bench-buckets", "--ignore-not-found", "--wait")
        self.kube.apply(self.placed(K8S_DIR / "manifests" / "deps.yaml"), what="bench dependencies (deps.yaml with node placement)")
        for name in DEPS_DEPLOYMENTS:
            self.kube.mutate("rollout", "status", f"deployment/{name}", "--timeout=15m", timeout=960)
        self.kube.mutate("wait", "--for=condition=complete", "job/bench-buckets", "--timeout=5m", timeout=330)
        for side in SIDES.values():
            self.kube.helm("upgrade", "--install", *self.helm_args(side), "--wait", "--timeout", "10m")
        out = sh(self.kube.kubectl("apply", "--dry-run=server", "-f", "-"), stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": self.startup_pods()}), timeout=120)
        log(f"dry run (server) startup pods: {len(out.splitlines())} objects valid")
        self.kube.apply(self.placed(K8S_DIR / "manifests" / "loadgen.yaml"), what="load generator and registry reader (loadgen.yaml with node placement)")
        self.kube.mutate("wait", "--for=condition=Ready", "pod/bench-loadgen", "pod/bench-registry", "--timeout=5m", timeout=330)

    def scale(self, side: ClusterSide, role: Role, replicas: int) -> None:
        """Scale one role of one side."""
        workload = side.workloads[role]
        self.kube.mutate("scale", f"{workload.kind}/{workload.name}", f"--replicas={replicas}")

    def deployed_replicas(self, side: ClusterSide) -> dict[Role, int]:
        """Replicas of each role as the Helm release set them, whatever an interrupted phase left scaled."""
        values = json.loads(self.kube.helm_read("get", "values", side.release, "--all", "-o", "json"))
        if side.name is SideName.GO:
            return {role: int(values[workload.component]["replicaCount"]) for role, workload in side.workloads.items()}
        return {role: int(values["deployments"][workload.component]["replicas"]) for role, workload in side.workloads.items()}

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
        wanted = {side.name: self.deployed_replicas(side) for side in SIDES.values()}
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
                self.scale(side, role, wanted[side.name][role])
        for side in SIDES.values():
            for role in Role:
                self.wait_rollout(side, role)

    def pods(self, side: ClusterSide, role: Role) -> list[dict[str, Any]]:
        """Running pods of one role."""
        items = self.kube.read_json("get", "pods", "-l", side.selector(role), "--field-selector=status.phase=Running")["items"]
        return [item for item in items if isinstance(item, dict) and not item["metadata"].get("deletionTimestamp")]



def startup_pod(side: ClusterSide, template_spec: dict[str, Any], name: str) -> dict[str, Json]:
    """A pod from the API pod template, pointed at the startup database, with the prober sidecar."""
    spec: dict[str, Any] = copy.deepcopy(template_spec)
    spec["restartPolicy"] = "Never"
    spec["shareProcessNamespace"] = True
    spec["terminationGracePeriodSeconds"] = 1
    for container in spec.get("containers", []):
        container.get("lifecycle", {}).pop("preStop", None)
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


def teardown(kube: Kube) -> None:
    """Uninstall every release and delete every resource labeled part-of=batch-gateway-bench."""
    for side in SIDES.values():
        kube.helm("uninstall", side.release, "--ignore-not-found", "--wait")
    kube.mutate(
        "delete", "pod,deployment,statefulset,service,configmap,secret,job,serviceaccount",
        "-l", PART_OF, "--ignore-not-found", "--wait=true", timeout=600,
    )


@dataclass(frozen=True)
class Capacity:
    """CPU cores, memory bytes, pod slots and GPUs."""

    cpu: float
    memory: float
    pods: int
    gpus: int = 0

    def __add__(self, other: Capacity) -> Capacity:
        return Capacity(cpu=self.cpu + other.cpu, memory=self.memory + other.memory, pods=self.pods + other.pods, gpus=self.gpus + other.gpus)

    def describe(self) -> str:
        """Human-readable amounts."""
        return f"{self.cpu:.1f} CPU, {self.memory / 1024**3:.1f} GiB, {self.pods} pods"


def quantity(value: object) -> float:
    """A Kubernetes CPU or memory quantity as a number (cores or bytes)."""
    text = str(value)
    suffixes = {"m": 1e-3, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}
    for suffix, factor in suffixes.items():
        if text.endswith(suffix):
            return float(text[: -len(suffix)]) * factor
    return float(text)


def requests_of(spec: dict[str, Any]) -> Capacity:
    """Effective requests of one pod: containers summed, init containers as the scheduler counts them."""
    def of(container: dict[str, Any], key: str) -> float:
        return quantity(container.get("resources", {}).get("requests", {}).get(key, "0"))

    containers = spec.get("containers", [])
    sidecars = [c for c in spec.get("initContainers", []) if c.get("restartPolicy") == "Always"]
    plain_init = [c for c in spec.get("initContainers", []) if c.get("restartPolicy") != "Always"]
    cpu = sum(of(c, "cpu") for c in [*containers, *sidecars])
    memory = sum(of(c, "memory") for c in [*containers, *sidecars])
    cpu = max([cpu, *(of(c, "cpu") for c in plain_init)])
    memory = max([memory, *(of(c, "memory") for c in plain_init)])
    gpus = int(sum(of(c, "nvidia.com/gpu") for c in [*containers, *sidecars]))
    return Capacity(cpu=cpu, memory=memory, pods=1, gpus=gpus)


def is_bench_pod(pod: dict[str, Any]) -> bool:
    """A pod the bench owns (its own resources would be replaced, not added)."""
    labels = pod["metadata"].get("labels", {})
    return labels.get("app.kubernetes.io/part-of") == "batch-gateway-bench" or labels.get("app.kubernetes.io/instance") in BENCH_RELEASES


def used_by_others(context: str, node: str) -> Capacity:
    """What non-bench pods on `node` request (read-only, every namespace)."""
    pods = json.loads(
        sh(["kubectl", "--context", context, "get", "pods", "--all-namespaces", "--field-selector", f"spec.nodeName={node},status.phase!=Succeeded,status.phase!=Failed", "-o", "json"], timeout=120)
    )["items"]
    used = Capacity(cpu=0.0, memory=0.0, pods=0)
    for pod in pods:
        if not is_bench_pod(pod):
            used = used + requests_of(pod["spec"])
    return used


def free_capacity(context: str, node: str) -> Capacity:
    """Allocatable minus what non-bench pods on `node` request."""
    info = json.loads(sh(["kubectl", "--context", context, "get", "node", node, "-o", "json"]))
    if info["spec"].get("unschedulable"):
        return Capacity(cpu=0.0, memory=0.0, pods=0)
    allocatable = info["status"]["allocatable"]
    used = used_by_others(context, node)
    return Capacity(
        cpu=quantity(allocatable["cpu"]) - used.cpu,
        memory=quantity(allocatable["memory"]) - used.memory,
        pods=int(allocatable["pods"]) - used.pods,
    )


def choose_nodes(context: str, gateway_node: str | None, loadgen_node: str | None) -> tuple[str, str]:
    """The given nodes, or the schedulable nodes with the most free CPU: gateways first, load generator second."""
    if gateway_node and loadgen_node:
        return gateway_node, loadgen_node
    names = sh(["kubectl", "--context", context, "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}"]).split()
    ranked = sorted(((free_capacity(context, name), name) for name in names), key=lambda pair: pair[0].cpu, reverse=True)
    ranked = [(free, name) for free, name in ranked if free.pods >= 12]
    gateway = gateway_node or next((name for _, name in ranked if name != loadgen_node), "")
    loadgen = loadgen_node or next((name for _, name in ranked if name != gateway), "")
    if not gateway or not loadgen:
        raise CommandError("no two schedulable nodes with free pod slots")
    log(f"nodes chosen by free CPU: gateways on {gateway}, load generator on {loadgen}")
    return gateway, loadgen
