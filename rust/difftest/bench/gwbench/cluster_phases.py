"""Cluster phases: registry size, startup, API load, end-to-end batches and the real-model batch."""

from __future__ import annotations

import dataclasses
import json
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from gwbench import env
from gwbench.api import RunKey, RunResult, aggregate as aggregate_api, parse_summary
from gwbench.batch import BatchRun, aggregate as aggregate_batch
from gwbench.cluster import (
    GO_IMAGES,
    GO_RELEASE_TAG,
    PROBER_IMAGE,
    REAL_MODEL,
    STARTUP_TIMEOUT_S,
    SIDES,
    TENANT_HEADER,
    VCR_MODEL,
    ClusterSide,
    Cluster,
    startup_pod,
    used_by_others,
)
from gwbench.common import REPO_DIR, CommandError, Json, log, sh, summarize, write_json
from gwbench.env import K6_IMAGE
from gwbench.kube import Reading, public_context
from gwbench.plan import LARGE_FILE_BYTES, SMALL_FILE_BYTES, Plan
from gwbench.stack import IMAGE_SIDES, Role, SideName, rotated
from gwbench.startup import Mode

LOADGEN = ("bench-loadgen", "k6")
CAVEAT = (
    "Shared multi-tenant cluster: other tenants' workloads run on the same nodes and network, so expect noise. "
    "The gateways of every side share one node ({gateway}); the load generator runs on another node "
    "({loadgen}); dependencies run on neither. Results are absolute numbers for this hardware, not a general verdict."
)
RESOURCE_METHOD = (
    "CPU and memory come from the kubelet's cAdvisor endpoint (nodes/proxy/metrics/cadvisor), which refreshes "
    "each container every housekeeping interval (about 10 s). For each run the reading before the run and the "
    "first reading stamped after its end bracket it (for API runs the bracket also holds k6 setup seeding and warm-up): cpu_cores is the CPU seconds "
    "used over that bracket divided by its length (an average, diluted when the bracket is longer than the "
    "measured window; bracket_s is recorded), summed "
    "over the role's pods. memory_max_usage_bytes is cgroup memory.peak since the container started (page cache "
    "included); API containers are restarted at the start of each operation, so it is the peak over that "
    "operation's runs so far. working_set_bytes is the working set at the closing reading."
)
STARTUP_METHOD = (
    "Two views. kubelet: the API Deployment is restarted with `kubectl rollout restart` and, for each new pod, "
    "the API's timestamps (one second resolution) give container start to Ready and pod creation to Ready; "
    "readiness probes run every second on both sides, the Rust chart also has a startup probe that gates "
    "readiness. prober: a pod is created from the live API Deployment's pod template with a native sidecar "
    "({image}) that shares the process namespace; it polls /proc every 1 ms until the gateway process appears "
    "(after exec), then GETs /health and /ready on 127.0.0.1 every 1 ms (50 ms timeout) and records each "
    "first 200 on the monotonic clock. Startup is first 200 minus process appearance. Cold: the side's startup "
    "database is dropped and recreated first; warm: its schema is present. The Rust pod template runs "
    "`batch-gateway migrate` as an initContainer, which finishes before the sidecar and the gateway start, so "
    "Rust's cold prober view excludes schema creation while Go's includes it; the kubelet view's pod creation "
    "to Ready includes the initContainer. The pod is pinned to the gateway node "
    "with the image cached, and deleted after each start."
).format(image=PROBER_IMAGE)
API_METHOD = (
    "k6 ({image}) runs in a pod (8 CPUs, 4 GiB, Guaranteed QoS) on its own node and reaches each side's "
    "API Service (two pods behind kube-proxy; k6 keeps connections alive, so low concurrency may use one pod). "
    "Scenarios, warm-up, duration, seeding and metrics are those of the local bench (k6/api.js), run with "
    "`kubectl exec`; only the k6 summary crosses the API server. Worker and gc of every side are scaled to zero. "
    "Every side's API Deployment is restarted at the start of each operation; sides take first position in turn. "
    "List calls use limit={limit}."
)
BATCH_METHOD = (
    "k6/batch.js runs in the load generator pod: the input file is uploaded (not timed), the clock starts at "
    "POST /v1/batches and stops at the first GET (every {poll_ms} ms) showing a terminal status; then output and "
    "error files are downloaded and counted. Lines go through the shared llm-d-async to {backend}. Before the "
    "phase every gateway pod is stopped, databases, buckets and queues are emptied, and all roles start again."
)


def k6(cluster: Cluster, script: str, values: dict[str, str], timeout: float, merge_stderr: bool = False) -> str:
    """Run one k6 script in the load generator pod; stdout, plus the console log when `merge_stderr`."""
    command = ["k6", "run", "-q", "--log-format", "raw"]
    for name, value in values.items():
        command += ["-e", f"{name}={value}"]
    return cluster.kube.exec(LOADGEN[0], LOADGEN[1], [*command, f"/scripts/{script}"], timeout=timeout, merge_stderr=merge_stderr)


def keys_of(cluster: Cluster, side: ClusterSide, role: Role) -> list[tuple[str, str]]:
    """(pod, container) of every running pod of one role."""
    keys: list[tuple[str, str]] = []
    for pod in cluster.pods(side, role):
        containers = [str(c["name"]) for c in pod["spec"]["containers"]]
        wanted = side.api_container if role is Role.API and side.api_container in containers else containers[0]
        keys.append((str(pod["metadata"]["name"]), wanted))
    return keys


def cpu_text(value: Json) -> str:
    """A core count for log lines."""
    return f"{value:.2f}" if isinstance(value, (int, float)) else "n/a"


def bracket(before: dict[tuple[str, str], Reading], after: dict[tuple[str, str], Reading], keys: list[tuple[str, str]]) -> dict[str, Json]:
    """CPU cores averaged over the bracket, summed over `keys`, and memory of the closing readings."""
    cores = 0.0
    spans: list[float] = []
    max_usage = 0
    working_set = 0
    for key in keys:
        first, last = before.get(key), after.get(key)
        if first is None or last is None or last.timestamp_ms <= first.timestamp_ms:
            continue
        span = (last.timestamp_ms - first.timestamp_ms) / 1000.0
        spans.append(span)
        cores += (last.cpu_seconds - first.cpu_seconds) / span
        max_usage = max(max_usage, last.max_usage_bytes)
        working_set = max(working_set, last.working_set_bytes)
    if not spans:
        return {}
    return {
        "cpu_cores": cores,
        "bracket_s": max(spans),
        "memory_max_usage_bytes": max_usage,
        "working_set_bytes": working_set,
        "pods": len(spans),
    }


def environment(cluster: Cluster) -> dict[str, Json]:
    """Cluster, node, image and source description."""
    version = json.loads(sh(["kubectl", "--context", cluster.kube.context, "version", "-o", "json"]))
    nodes: dict[str, Json] = {}
    placement: dict[str, Json] = {"gateway": cluster.gateway_node, "loadgen": cluster.loadgen_node}
    deps: dict[str, Json] = {}
    for name in ("bench-postgres", "bench-valkey", "bench-seaweedfs", "bench-vcr", "bench-llm-d-async"):
        node = cluster.kube.read("get", "pods", "-l", f"app.kubernetes.io/name={name}", "-o", "jsonpath={.items[0].spec.nodeName}").strip()
        deps[name] = node
    placement["deps"] = deps
    for node_name in sorted({cluster.gateway_node, str(placement["loadgen"]), *(str(v) for v in deps.values())}):
        node = json.loads(sh(["kubectl", "--context", cluster.kube.context, "get", "node", node_name, "-o", "json"]))
        labels = node["metadata"]["labels"]
        info = node["status"]["nodeInfo"]
        nodes[node_name] = {
            "instance_type": labels.get("node.kubernetes.io/instance-type"),
            "cpu_model": labels.get("node.coreweave.cloud/cpu"),
            "gpu_class": labels.get("gpu.nvidia.com/class") or None,
            "cpu_capacity": node["status"]["capacity"].get("cpu"),
            "memory_capacity": node["status"]["capacity"].get("memory"),
            "architecture": info.get("architecture"),
            "kernel": info.get("kernelVersion"),
            "os_image": info.get("osImage"),
            "container_runtime": info.get("containerRuntimeVersion"),
            "kubelet": info.get("kubeletVersion"),
            "gpus_allocatable": int(node["status"]["allocatable"].get("nvidia.com/gpu", 0)),
        }
    go_commit = sh(["git", "-C", str(REPO_DIR), "rev-parse", f"{GO_RELEASE_TAG}^{{commit}}"]).strip()
    caveat = CAVEAT.format(gateway=cluster.gateway_node, loadgen=cluster.loadgen_node)
    return {
        "target": "k8s",
        "caveat": caveat,
        "context": public_context(cluster.kube.context),
        "namespace": cluster.kube.namespace,
        "kubernetes_version": version.get("serverVersion", {}).get("gitVersion"),
        "nodes": nodes,
        "placement": placement,
        "images": {
            "go": dict(GO_IMAGES),
            "go_release": {"tag": GO_RELEASE_TAG, "commit": go_commit, "chart": f"charts/batch-gateway at {GO_RELEASE_TAG}"},
            "rust": cluster.rust_image,
            "rust_chart": "rust/deploy/chart/batch-gateway in the work tree",
            "rust_go": "the Rust image and chart with compat: go (difftest/bench/k8s/values/rust-go.yaml)",
            "load_generator": K6_IMAGE,
            "prober": PROBER_IMAGE,
        },
        "source": env.source(),
        "resource_method": RESOURCE_METHOD,
    }


def tenants(cluster: Cluster, phase: str) -> dict[str, Json]:
    """What other pods request on the gateway and load generator nodes, read just before `phase`."""
    nodes: dict[str, Json] = {}
    for node in (cluster.gateway_node, cluster.loadgen_node):
        used = used_by_others(cluster.kube.context, node)
        nodes[node] = {"cpu_requested": round(used.cpu, 1), "gpus_requested": used.gpus, "pods": used.pods}
    return {"phase": phase, "at": datetime.now(UTC).isoformat(), "nodes": nodes}


def limits(cluster: Cluster) -> dict[str, Json]:
    """Replicas and container resources of every gateway role, read from the cluster."""
    result: dict[str, Json] = {}
    for side in SIDES.values():
        per_role: dict[str, Json] = {}
        for role, workload in side.workloads.items():
            spec = cluster.kube.read_json("get", f"{workload.kind}/{workload.name}")["spec"]
            containers = spec["template"]["spec"]["containers"]
            per_role[role.value] = {"replicas": spec.get("replicas"), "resources": containers[0].get("resources", {})}
        result[side.name.value] = per_role
    loadgen = cluster.kube.read_json("get", "pod", LOADGEN[0])["spec"]["containers"][0].get("resources", {})
    result["loadgen"] = loadgen
    return result


def manifest(cluster: Cluster, ref: str, authenticated: bool) -> dict[str, Json]:
    """Compressed size and layers of the linux/amd64 image of `ref`, read with the pull secret only where the kubelet uses one."""
    credentials = ["--authfile", "/auth/auth.json"] if authenticated else ["--no-creds"]
    repository = ref.split("@", 1)[0]
    if ":" in repository.rsplit("/", 1)[-1]:
        repository = repository.rsplit(":", 1)[0]

    def inspect(target: str) -> dict[str, Any]:
        out = cluster.kube.exec("bench-registry", "skopeo", ["skopeo", "inspect", "--raw", *credentials, f"docker://{target}"], timeout=120)
        value = json.loads(out)
        if not isinstance(value, dict):
            raise CommandError(f"skopeo inspect {target}: not an object")
        return value

    digest = ref.split("@", 1)[1] if "@" in ref else ""
    top = inspect(f"{repository}@{digest}" if digest else ref)
    if "manifests" in top:
        chosen = [m for m in top["manifests"] if m.get("platform", {}).get("architecture") == "amd64" and m.get("platform", {}).get("os") == "linux"]
        if not chosen:
            raise CommandError(f"{ref} has no linux/amd64 manifest")
        digest = chosen[0]["digest"]
        top = inspect(f"{repository}@{digest}")
    sizes = {str(layer["digest"]): int(layer["size"]) for layer in top.get("layers", [])}
    layers: list[Json] = [{"digest": key, "bytes": value} for key, value in sizes.items()]
    return {
        "ref": ref,
        "amd64_manifest": digest,
        "compressed_bytes": sum(sizes.values()) + int(top.get("config", {}).get("size", 0)),
        "layers": layers,
    }


def size(cluster: Cluster) -> dict[str, Json]:
    """Registry sizes of the images each side deploys."""
    result: dict[str, Json] = {}
    for side in (SIDES[name] for name in IMAGE_SIDES):
        refs = dict(GO_IMAGES) if side.name is SideName.GO else {"batch-gateway": cluster.rust_image}
        images: dict[str, Json] = {}
        unique: dict[str, int] = {}
        for name, ref in refs.items():
            image = manifest(cluster, ref, authenticated=side.name is SideName.RUST)
            images[name] = image
            layers = image["layers"]
            for layer in layers if isinstance(layers, list) else []:
                if isinstance(layer, dict) and isinstance(layer["bytes"], int):
                    unique[str(layer["digest"])] = layer["bytes"]
        result[side.name.value] = {"images": images, "pull_bytes_all_roles": sum(unique.values())}
        log(f"size {side.label}: {sum(unique.values()) / 2**20:.1f} MiB compressed to pull every role")
    return {
        "method": (
            "linux/amd64 manifests read from the registry with skopeo in the bench-registry pod (Go images anonymously, "
            "the Rust image with its pull secret, as the kubelet pulls them). compressed_bytes is "
            "the sum of layer blob sizes plus the config blob; pull_bytes_all_roles counts each distinct layer once "
            "over every image a side deploys (Go: three images, Rust: one). Uncompressed sizes and binary sizes are "
            "not measured on the cluster; the local report has them for arm64."
        ),
        "registry": result,
    }


def rfc3339(value: str) -> float:
    """Seconds since the epoch of a Kubernetes timestamp."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def kubelet_view(pod: dict[str, Any], container: str) -> dict[str, Json]:
    """Pod creation, container start and Ready from the pod status, one second resolution."""
    created = rfc3339(pod["metadata"]["creationTimestamp"])
    started: float | None = None
    for status in pod["status"].get("containerStatuses", []):
        if status["name"] == container and "running" in status.get("state", {}):
            started = rfc3339(status["state"]["running"]["startedAt"])
    ready = next(
        (rfc3339(c["lastTransitionTime"]) for c in pod["status"].get("conditions", []) if c["type"] == "Ready" and c["status"] == "True"),
        None,
    )
    return {
        "pod": pod["metadata"]["name"],
        "created_to_ready_s": ready - created if ready is not None else None,
        "started_to_ready_s": ready - started if ready is not None and started is not None else None,
    }


def prober_start(cluster: Cluster, side: ClusterSide, mode: Mode, rep: int) -> dict[str, Json]:
    """One start of a prober pod."""
    if mode is Mode.COLD:
        cluster.reset_database(side.startup_db())
    name = f"bench-startup-{side.name.value}-{uuid.uuid4().hex[:6]}"
    workload = side.workloads[Role.API]
    template = cluster.kube.read_json("get", f"{workload.kind}/{workload.name}")["spec"]["template"]["spec"]
    cluster.kube.apply([startup_pod(side, template, name)], what=f"startup pod {name}")
    try:
        deadline = time.monotonic() + STARTUP_TIMEOUT_S + 60
        line = ""
        while not line:
            if time.monotonic() > deadline:
                raise CommandError(f"{name}: no prober result")
            time.sleep(0.5)
            logs = sh(cluster.kube.kubectl("logs", name, "-c", "prober"), check=False)
            line = next((row for row in logs.splitlines() if row.startswith("BENCH_STARTUP ")), "")
        result = json.loads(line.removeprefix("BENCH_STARTUP "))
        pod = cluster.kube.read_json("get", "pod", name)
    finally:
        cluster.kube.mutate("delete", "pod", name, "--grace-period=1", "--wait=true", "--ignore-not-found")
    exec_ns, health_ns, ready_ns = result.get("exec_ns"), result.get("health_ns"), result.get("ready_ns")
    if not isinstance(exec_ns, int) or not isinstance(health_ns, int) or not isinstance(ready_ns, int):
        raise CommandError(f"{name}: incomplete prober result {result}")
    return {
        "side": side.name.value,
        "mode": mode.value,
        "rep": rep,
        "health_ms": (health_ns - exec_ns) / 1e6,
        "ready_ms": (ready_ns - exec_ns) / 1e6,
        "polls": result.get("polls"),
        "kubelet": kubelet_view(pod, side.api_container),
    }


def startup(cluster: Cluster, plan: Plan) -> dict[str, Json]:
    """Startup section: rollout restarts (kubelet view) and prober pods (cold and warm)."""
    restarts: list[dict[str, Json]] = []
    probes: list[dict[str, Json]] = []
    order = [SIDES[name] for name in IMAGE_SIDES]
    for rep in range(plan.startup_starts):
        for side in order if rep % 2 == 0 else list(reversed(order)):
            for mode in (Mode.COLD, Mode.WARM):
                sample = prober_start(cluster, side, mode, rep)
                probes.append(sample)
                log(f"startup {rep + 1}/{plan.startup_starts} {side.label} {mode}: health {sample['health_ms']:.1f} ms, ready {sample['ready_ms']:.1f} ms")
            cluster.restart(side, Role.API)
            for pod in cluster.pods(side, Role.API):
                view = kubelet_view(pod, side.api_container)
                restarts.append({"side": side.name.value, "rep": rep, **view})
    results: dict[str, Json] = {}
    for name in IMAGE_SIDES:
        per_mode: dict[str, Json] = {}
        for mode in Mode:
            mine = [s for s in probes if s["side"] == name.value and s["mode"] == mode.value]
            per_mode[mode.value] = {
                "health_ms": summarize([float(str(s["health_ms"])) for s in mine]),
                "ready_ms": summarize([float(str(s["ready_ms"])) for s in mine]),
            }
        rolled = [r for r in restarts if r["side"] == name.value]
        per_mode["rollout"] = {
            key: summarize([float(str(r[key])) for r in rolled if r.get(key) is not None])
            for key in ("started_to_ready_s", "created_to_ready_s")
        }
        results[name.value] = per_mode
    samples: list[Json] = list(probes)
    rollouts: list[Json] = list(restarts)
    return {"method": STARTUP_METHOD, "starts_per_side_and_mode": plan.startup_starts, "results": results, "samples": samples, "rollouts": rollouts}


def idle_memory(cluster: Cluster, roles: list[Role], plan: Plan) -> dict[str, Json]:
    """Median working set per pod of each role after the settle time, from cAdvisor."""
    time.sleep(plan.idle_settle_s)
    readings: dict[tuple[str, str], list[float]] = {}
    keys = {side.name: {role: keys_of(cluster, side, role) for role in roles} for side in SIDES.values()}
    for _ in range(plan.idle_samples):
        sample = cluster.kube.cadvisor(cluster.gateway_node)
        for key, reading in sample.items():
            readings.setdefault(key, []).append(float(reading.working_set_bytes))
        time.sleep(2.0)
    result: dict[str, Json] = {}
    for side in SIDES.values():
        per_role: dict[str, Json] = {}
        total = 0.0
        for role in roles:
            values = [value for key in keys[side.name][role] for value in readings.get(key, [])]
            summary = summarize(values)
            summary["pods"] = len(keys[side.name][role])
            per_role[role.value] = summary
            total += (sorted(values)[len(values) // 2] if values else 0.0) * len(keys[side.name][role])
        result[side.name.value] = {"roles": per_role, "total_median_bytes": total}
    return result


def api(cluster: Cluster, plan: Plan, out_dir: Path) -> dict[str, Json]:
    """API section, same schema as the local bench plus per-run resources."""
    (out_dir / "raw" / "api").mkdir(parents=True, exist_ok=True)
    background = [(side, role) for side in SIDES.values() for role in (Role.WORKER, Role.GC)]
    wanted = {side.name: cluster.deployed_replicas(side) for side in SIDES.values()}
    for side, role in background:
        cluster.scale(side, role, 0)
    runs: list[RunResult] = []
    loadgen_node = cluster.loadgen_node
    try:
        idle = idle_memory(cluster, [Role.API], plan)
        combo = 0
        total = plan.api_runs()
        for op in plan.ops:
            for side in SIDES.values():
                cluster.restart(side, Role.API)
            for rep in range(plan.api_reps):
                for concurrency in plan.concurrency_for(op):
                    order = rotated(list(SIDES.values()), combo)
                    combo += 1
                    for side in order:
                        key = RunKey(side=side.name, op=op, concurrency=concurrency, rep=rep)
                        recorded = recorded_run(out_dir, key, plan)
                        run = recorded or api_run(cluster, side, key, plan, out_dir, loadgen_node)
                        runs.append(run)
                        if recorded is not None:
                            log(f"api {len(runs)}/{total} {side.label} {op} c={concurrency} r={rep}: recorded by an earlier attempt, reused")
                            continue
                        if run.error is not None:
                            log(f"api {len(runs)}/{total} {side.label} {op} c={concurrency}: ERROR {run.error[:300]}")
                        else:
                            log(
                                f"api {len(runs)}/{total} {side.label} {op} c={concurrency} r={rep}: {run.throughput_rps:.0f} req/s, "
                                f"p99 {run.latency_ms.get('p99', 0):.1f} ms, errors {run.errors}, cpu {cpu_text(run.resources.get('cpu_cores'))} cores"
                            )
            if op.startswith("upload"):
                for side in SIDES.values():
                    cluster.purge_bucket(side.bucket)
    finally:
        for side, role in background:
            cluster.scale(side, role, wanted[side.name][role])
    return {
        "method": API_METHOD.format(image=K6_IMAGE, limit=plan.api_list_limit),
        "resource_method": RESOURCE_METHOD,
        "idle_memory": idle,
        "runs": [run.to_json() for run in runs],
        "summary": aggregate_api(runs),
    }


def api_run(cluster: Cluster, side: ClusterSide, key: RunKey, plan: Plan, out_dir: Path, loadgen_node: str) -> RunResult:
    """One k6 run in the load generator pod with cAdvisor readings around it."""
    tenant = f"bench-{key.side}-{key.op}-c{key.concurrency}-r{key.rep}-{uuid.uuid4().hex[:8]}"
    values = {
        "BASE_URL": side.api_url,
        "TENANT_HEADER": TENANT_HEADER,
        "TENANT": tenant,
        "OP": key.op,
        "VUS": str(key.concurrency),
        "WARMUP_S": str(plan.api_warmup_s),
        "DURATION_S": str(plan.api_duration_s),
        "SMALL_BYTES": str(SMALL_FILE_BYTES),
        "LARGE_BYTES": str(LARGE_FILE_BYTES),
        "SEED_FILES": str(plan.api_seed_files),
        "SEED_BATCHES": str(plan.api_seed_batches),
        "LIST_LIMIT": str(plan.api_list_limit),
        "MODEL": VCR_MODEL,
    }
    raw_path = out_dir / "raw" / "api" / f"{key.op}-{key.side}-c{key.concurrency}-r{key.rep}.json"
    result = RunResult(key=key, tenant=tenant, raw=str(raw_path.relative_to(out_dir)))
    keys = keys_of(cluster, side, Role.API)
    before = cluster.kube.cadvisor(cluster.gateway_node)
    loadgen_before = cluster.kube.cadvisor(loadgen_node)
    try:
        out = k6(cluster, "api.js", values, timeout=plan.api_warmup_s + plan.api_duration_s + 300)
    except CommandError as error:
        result.error = str(error)[-2000:]
        return result
    end_ms = int(time.time() * 1000)
    raw_path.write_text(out)
    parse_summary(result, json.loads(out))
    after = cluster.kube.cadvisor_after(cluster.gateway_node, keys, end_ms)
    loadgen_after = cluster.kube.cadvisor_after(loadgen_node, [LOADGEN], end_ms)
    result.resources = bracket(before, after, keys)
    loadgen = bracket(loadgen_before, loadgen_after, [LOADGEN])
    if "cpu_cores" in loadgen:
        result.resources["loadgen_cpu_cores"] = loadgen["cpu_cores"]
    write_record(out_dir, plan, result)
    return result


def write_record(out_dir: Path, plan: Plan, result: RunResult) -> None:
    """Keep a finished API run so a later attempt with the same plan can reuse it."""
    record = dataclasses.asdict(result)
    record["key"]["side"] = result.key.side.value
    write_json(record_path(out_dir, result.key), {"plan": plan.to_json(), "result": record})


def record_path(out_dir: Path, key: RunKey) -> Path:
    """Where a finished API run's parsed result, resources included, is kept for later attempts."""
    return out_dir / "raw" / "api" / f"{key.op}-{key.side}-c{key.concurrency}-r{key.rep}.result.json"


def recorded_run(out_dir: Path, key: RunKey, plan: Plan) -> RunResult | None:
    """The result an earlier attempt recorded for `key` under the same plan, if any."""
    path = record_path(out_dir, key)
    if not path.exists():
        return None
    record = json.loads(path.read_text())
    if record["plan"] != plan.to_json():
        return None
    fields = dict(record["result"])
    fields["key"] = RunKey(side=SideName(fields["key"]["side"]), op=fields["key"]["op"], concurrency=fields["key"]["concurrency"], rep=fields["key"]["rep"])
    return RunResult(**fields)


def batch_run(cluster: Cluster, side: ClusterSide, lines: int, rep: int, plan: Plan, model: str, endpoint: str, max_tokens: int) -> BatchRun:
    """One batch through k6/batch.js with cAdvisor readings of every role around it."""
    run = BatchRun(side=side.name, lines=lines, rep=rep, tenant=f"bench-batch-{side.name}-{lines}-r{rep}-{uuid.uuid4().hex[:8]}")
    timeout_s = 300 + int(lines * 0.5) if model == VCR_MODEL else 3600
    values = {
        "BASE_URL": side.api_url,
        "TENANT_HEADER": TENANT_HEADER,
        "TENANT": run.tenant,
        "LINES": str(lines),
        "MODEL": model,
        "ENDPOINT": endpoint,
        "MAX_TOKENS": str(max_tokens),
        "POLL_MS": str(int(plan.batch_poll_s * 1000)),
        "TIMEOUT_S": str(timeout_s),
    }
    keys = {role: keys_of(cluster, side, role) for role in Role}
    before = cluster.kube.cadvisor(cluster.gateway_node)
    try:
        out = k6(cluster, "batch.js", values, timeout=timeout_s + 300, merge_stderr=True)
    except CommandError as error:
        run.error = str(error)[-2000:]
        return run
    end_ms = int(time.time() * 1000)
    line = next((row for row in out.splitlines() if row.startswith("BENCH_BATCH ")), "")
    if not line:
        run.error = f"no BENCH_BATCH line: {out[-1000:]}"
        return run
    result = json.loads(line.removeprefix("BENCH_BATCH "))
    run.error = result.get("error")
    run.batch_id = str(result.get("batch_id", ""))
    run.status = str(result.get("status", ""))
    run.wall_s = float(result.get("wall_ms", 0)) / 1000.0
    run.create_ms = float(result.get("create_ms", 0))
    run.polls = int(result.get("polls", 0))
    run.request_counts = {str(k): int(v) for k, v in (result.get("request_counts") or {}).items() if isinstance(v, int)}
    run.server_timestamps = {str(k): int(v) for k, v in (result.get("server_timestamps") or {}).items()}
    output = result.get("output") or {}
    run.output_lines = int(output.get("lines", 0))
    run.error_lines = int((result.get("errors") or {}).get("lines", 0))
    run.tokens = {"prompt_tokens": int(output.get("prompt_tokens", 0)), "completion_tokens": int(output.get("completion_tokens", 0))}
    every = [key for role_keys in keys.values() for key in role_keys]
    after = cluster.kube.cadvisor_after(cluster.gateway_node, every, end_ms)
    run.resources = {role.value: bracket(before, after, role_keys) for role, role_keys in keys.items()}
    return run


def batch(cluster: Cluster, plan: Plan, out_dir: Path) -> dict[str, Json]:
    """Batch section against vcr, same schema as the local bench."""
    cluster.reset_state()
    idle = idle_memory(cluster, list(Role), plan)
    runs: list[BatchRun] = []
    combo = 0
    for lines in plan.batch_sizes:
        for rep in range(plan.batch_runs):
            order = rotated(list(SIDES.values()), combo)
            combo += 1
            for side in order:
                run = batch_run(cluster, side, lines, rep, plan, VCR_MODEL, "/v1/completions", 400)
                runs.append(run)
                verdict = "ok" if run.valid else f"INVALID {run.status} {run.error or ''}"[:300]
                log(f"batch {side.label} {lines} lines r={rep}: {run.wall_s:.2f}s ({lines / run.wall_s if run.wall_s else 0:.0f} lines/s) {verdict}")
    write_json(out_dir / "raw" / "batch" / "runs.json", [run.to_json() for run in runs])
    return {
        "method": BATCH_METHOD.format(poll_ms=int(plan.batch_poll_s * 1000), backend="vcr (vllm-vcr 0.2.5, zero time to first token and inter-token latency)"),
        "resource_method": RESOURCE_METHOD,
        "idle_memory": idle,
        "runs": [run.to_json() for run in runs],
        "summary": aggregate_batch(runs),
    }


def real_model(cluster: Cluster, plan: Plan, lines: int, runs_per_side: int, max_tokens: int, out_dir: Path) -> dict[str, Json]:
    """One labeled section: batches against the real model, where inference dominates."""
    ready = cluster.kube.read("get", "deployment/vllm", "-o", "jsonpath={.status.readyReplicas}").strip()
    if not ready or int(ready) < 1:
        raise CommandError("deployment/vllm has no ready replica; scale it up before the real-model phase")
    selector = cluster.kube.read("get", "deployment/vllm", "-o", "jsonpath={.spec.selector.matchLabels}").strip()
    labels = ",".join(f"{key}={value}" for key, value in json.loads(selector or "{}").items())
    vllm_nodes = sorted(set(cluster.kube.read("get", "pods", "-l", labels, "--field-selector=status.phase=Running", "-o", "jsonpath={.items[*].spec.nodeName}").split()))
    runs: list[BatchRun] = []
    order = [SIDES[name] for name in IMAGE_SIDES]
    for rep in range(runs_per_side):
        for side in order if rep % 2 == 0 else list(reversed(order)):
            run = batch_run(cluster, side, lines, rep, plan, REAL_MODEL, "/v1/chat/completions", max_tokens)
            runs.append(run)
            tokens = run.tokens.get("completion_tokens", 0)
            log(f"real model {side.label} {lines} lines r={rep}: {run.wall_s:.1f}s, {tokens / run.wall_s if run.wall_s else 0:.0f} completion tokens/s, {'ok' if run.valid else run.error}")
    write_json(out_dir / "raw" / "real_model" / "runs.json", [run.to_json() for run in runs])
    return {
        "method": BATCH_METHOD.format(poll_ms=int(plan.batch_poll_s * 1000), backend=f"vLLM serving {REAL_MODEL} (deployment/vllm)")
        + f" Each line is a chat completion with max_tokens={max_tokens}; completion tokens per second is the sum of "
        "usage.completion_tokens in the output file divided by wall time. Inference dominates here.",
        "model": REAL_MODEL,
        "vllm_nodes": list(vllm_nodes),
        "lines": lines,
        "max_tokens": max_tokens,
        "runs": [run.to_json() for run in runs],
        "summary": aggregate_batch(runs),
    }
