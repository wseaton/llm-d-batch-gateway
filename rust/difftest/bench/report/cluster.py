"""The cluster section: results.json written by `gwbench --target k8s`, reported apart from the local run."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from gwbench.common import Json, summarize
from report import svg
from report.doc import Block, Document, Heading, J, Para, Raw, Table
from report.sections import (
    LABELS,
    MEASURED,
    SIDES,
    VARIANT,
    api_section,
    asymmetries_table,
    batch_section,
    before_after,
    collapsed,
    idle_memory,
    mib,
    mib_label,
    ratio,
    series_note,
    single,
    spread,
    startup_section,
    styles_for,
)

PREFIX = "cluster-"


def seconds1(value: float | None) -> str:
    """Seconds with one decimal."""
    return "n/a" if value is None else f"{value:.1f} s"


def tenant_note(results: J) -> str:
    """What other pods requested on the gateway and load generator nodes over the run's readings."""
    readings = results["tenants"].arr()
    if not readings:
        return ""
    environment = results["environment"]
    notes = []
    for role, label in (("gateway", "gateway node"), ("loadgen", "load generator node")):
        node = environment["placement"][role].text()
        rows = [reading["nodes"][node] for reading in readings if reading["nodes"][node].present]
        if not rows:
            continue
        cpu = [row["cpu_requested"].num0() for row in rows]
        gpus = [row["gpus_requested"].num0() for row in rows]
        pods = [row["pods"].num0() for row in rows]
        info = environment["nodes"][node]

        def span(values: list[float], fmt: str = "{:.0f}") -> str:
            low, high = min(values), max(values)
            return fmt.format(low) if low == high else f"{fmt.format(low)} to {fmt.format(high)}"

        text = f"other pods on the {label} ({node}) numbered {span(pods)} and requested {span(cpu, '{:.1f}')} CPUs"
        if info["gpu_class"].present and info["gpu_class"].text():
            text += f" and {span(gpus)} of its {info['gpus_allocatable'].text()} {info['gpu_class'].text()} GPUs"
        notes.append(text)
    if not notes:
        return ""
    gateway = environment["nodes"][environment["placement"]["gateway"].text()]
    gpu_node = (
        f" The gateway node is a GPU-class node ({gateway['gpu_class'].text()}); the gateways ran on its CPUs "
        f"({gateway['cpu_model'].text()}) and requested no GPU."
        if gateway["gpu_class"].present and gateway["gpu_class"].text()
        else ""
    )
    first, last = readings[0]["at"].text()[:16], readings[-1]["at"].text()[:16]
    return f"{gpu_node} Across {len(readings)} readings from {first} to {last} UTC, " + "; ".join(notes) + ". Requests are not usage: CPU and memory bandwidth used by other tenants are not measured."


def header(doc: Document, results: J) -> None:
    """Heading and one line on the run; conditions, environment and methodology collapsed."""
    environment = results["environment"]
    run = results["run"]
    doc.add(Heading(1, f"Cluster: {environment['context'].text()} (linux/amd64)", "cluster"))
    doc.add(Para(f"Run {run['id'].text()} on shared server hardware, phases {', '.join(p.text() for p in run['phases'].arr())}. {series_note(results)}".strip(), "meta"))
    if results["aborted"].present:
        doc.add(Para(f"The run stopped early: {results['aborted'].text()}", "warn"))
    doc.add(collapsed("Run conditions: shared nodes and other tenants", Para(environment["caveat"].text() + tenant_note(results))))
    placement = environment["placement"]
    rows = [
        ["Kubernetes", environment["kubernetes_version"].text()],
        ["Namespace", environment["namespace"].text()],
        ["Gateway node (every side)", placement["gateway"].text()],
        ["Load generator node", placement["loadgen"].text()],
        ["Dependency nodes", ", ".join(f"{name}: {node.text()}" for name, node in placement["deps"].members())],
        ["Go", f"{environment['images']['go_release']['tag'].text()} (commit {environment['images']['go_release']['commit'].text()[:12]}), {environment['images']['go_release']['chart'].text()}"],
        ["Rust", f"{environment['images']['rust'].text()}, {environment['images']['rust_chart'].text()}"],
    ]
    if environment["images"][VARIANT].present:
        rows.append([LABELS[VARIANT], environment["images"][VARIANT].text()])
    rows.append(["Bench source commit", environment["source"]["git_commit"].text()[:12]])
    node_rows = [
        [name, node["instance_type"].text(), node["gpu_class"].text("none"), node["cpu_model"].text(), node["cpu_capacity"].text(), node["memory_capacity"].text(), node["kernel"].text(), node["container_runtime"].text()]
        for name, node in environment["nodes"].members()
    ]
    doc.add(collapsed("Cluster environment and nodes", Table(["", ""], rows, numeric=False), Table(["Node", "Instance type", "GPU class", "CPU", "CPUs", "Memory", "Kernel", "Runtime"], node_rows, caption="Nodes used", numeric=False)))
    limit_rows = []
    for side in (s for s in MEASURED if results["limits"][s].present):
        for role, spec in results["limits"][side].members():
            resources = spec["resources"]
            limit_rows.append([LABELS[side], role, spec["replicas"].text(), f"{resources['requests']['cpu'].text()} / {resources['requests']['memory'].text()}", f"{resources['limits']['cpu'].text()} / {resources['limits']['memory'].text()}"])
    doc.add(
        collapsed(
            "Cluster methodology and known asymmetries",
            Table(["Plan setting", "Value"], [[key, value.text()] for key, value in run["plan"].members()], numeric=False),
            Table(["Side", "Role", "Replicas", "Requests (CPU / memory)", "Limits (CPU / memory)"], limit_rows, caption="Read from the live workloads", numeric=False),
            Para(environment["resource_method"].text()),
            asymmetries_table(results),
        )
    )


def size(doc: Document, results: J) -> None:
    """Registry sizes: one chart, the per-image table collapsed."""
    registry = results["size"]["registry"]
    if not registry.present:
        return
    doc.add(Heading(2, "Image size", f"{PREFIX}size"))
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for side in SIDES:
        for name, image in registry[side]["images"].members():
            rows.append([LABELS[side], name, mib(image["compressed_bytes"].num()), str(len(image["layers"].arr())), image["amd64_manifest"].text()[:19]])
            compressed = image["compressed_bytes"].num()
            if compressed is not None:
                values[(f"{LABELS[side]}: {name}", LABELS[side])] = single(compressed / 1024**2)
        total = registry[side]["pull_bytes_all_roles"].num()
        if total is not None:
            values[("Every role, distinct layers", LABELS[side])] = single(total / 1024**2)
    categories = ["Every role, distinct layers", *dict.fromkeys(k[0] for k in values if k[0] != "Every role, distinct layers")]
    doc.add(Raw(svg.grouped_bars("Compressed bytes to pull, linux/amd64 (MiB, lower is better)", categories, styles_for(values), values, "MiB", mib_label)))
    go, rust = registry["go"]["pull_bytes_all_roles"].num(), registry["rust"]["pull_bytes_all_roles"].num()
    doc.add(
        collapsed(
            "Image size table and method",
            Table(["Measure", "Go", "Rust", "Rust / Go"], [["Compressed, every role", mib(go), mib(rust), ratio(go, rust)]]),
            Table(["Side", "Image", "Compressed", "Layers", "amd64 manifest"], rows, numeric=False),
            Para(results["size"]["method"].text()),
        )
    )


def rollouts(results: J) -> list[Block]:
    """Kubelet view of startup from rollout restarts."""
    startup = results["startup"]
    rows = []
    for key, label in (("started_to_ready_s", "Container start to Ready"), ("created_to_ready_s", "Pod created to Ready")):
        go, rust = startup["results"]["go"]["rollout"][key], startup["results"]["rust"]["rollout"][key]
        rows.append([label, spread(go, seconds1), spread(rust, seconds1)])
    return [Table(["Kubelet view (1 s resolution, probe periods included)", "Go", "Rust"], rows, caption="From `kubectl rollout restart` of each API Deployment")]


def build_cluster(doc: Document, results: J, before: J | None = None, before_label: str = "") -> None:
    """Every cluster section: charts first, tables under each."""
    header(doc, results)
    batch_section(doc, results, prefix=PREFIX)
    api_section(doc, results, prefix=PREFIX)
    if before is not None:
        before_after(doc, before, results, before_label)
    idle_memory(doc, results, f"{PREFIX}memory", per_pod=True)
    startup_section(doc, results, prefix=PREFIX, extra=rollouts(results) if results["startup"].present else [])
    size(doc, results)
    batch_section(
        doc,
        results,
        prefix=PREFIX,
        key="real_model",
        title="Real model",
        note="vLLM serving the real model on GPUs: inference dominates, so this checks that neither gateway is in the way.",
        detail=(vllm_placement(results) + real_model_origin(results)).strip(),
    )


def with_real_model(results: J, source: J) -> J:
    """`results` with the real-model measurement of `source` when it has none, marked with the run it came from."""
    if results["real_model"].present or not isinstance(results.value, dict) or not isinstance(source["real_model"].value, dict):
        return results
    origin = {
        "id": source["run"]["id"].value,
        "started_at": source["run"]["started_at"].value,
        "rust_image": source["environment"]["images"]["rust"].value,
        "placement": source["environment"]["placement"].value,
    }
    return J({**results.value, "real_model": {**source["real_model"].value, "from_run": origin}})


def real_model_origin(results: J) -> str:
    """For a real-model measurement taken from another run, which run and Rust image."""
    origin = results["real_model"]["from_run"]
    if not origin.present:
        return ""
    return (
        f" Not repeated in this run: measured in cluster run {origin['id'].text()} (started {origin['started_at'].text()}) "
        f"with Rust image {origin['rust_image'].text()}; every other cluster section is from this run."
    )


def vllm_placement(results: J) -> str:
    """Where vLLM ran relative to the gateways and the load generator."""
    nodes = [node.text() for node in results["real_model"]["vllm_nodes"].arr()]
    if not nodes:
        return ""
    origin = results["real_model"]["from_run"]
    placement = origin["placement"] if origin.present else results["environment"]["placement"]
    shared = [role for role in ("gateway", "loadgen") if placement[role].text() in nodes]
    where = f" vLLM ran on {', '.join(nodes)}"
    if "gateway" in shared:
        return where + ", the gateway node, so it competed with the gateways for CPU and memory bandwidth."
    if "loadgen" in shared:
        return where + ", the load generator node (the only node with free GPUs), so vLLM's CPU threads shared it with k6; k6 drives one batch at a time here and does little work."
    return where + ", a node with no gateway or load generator pod."


def recorded_api_summary(directory: Path) -> list[Json]:
    """API summary rows (throughput and p99 per op, concurrency and side) from the per-run records in `directory`.

    A run stopped in the api phase writes no summary to results.json; its finished runs are still recorded.
    """
    groups: dict[tuple[str, int, str], list[tuple[float, float]]] = defaultdict(list)
    for path in sorted(directory.glob("*.result.json")):
        result = J.load(path)["result"]
        key = result["key"]
        if result["error"].present or result["throughput_rps"].num() is None:
            continue
        groups[(key["op"].text(), int(key["concurrency"].num0()), key["side"].text())].append((result["throughput_rps"].num0(), result["latency_ms"]["p99"].num0()))
    rows: list[Json] = []
    for (op, concurrency, side), runs in sorted(groups.items()):
        rows.append(
            {
                "op": op,
                "concurrency": concurrency,
                "side": side,
                "reps": len(runs),
                "throughput_rps": summarize([rps for rps, _ in runs]),
                "latency_ms": {"p99": summarize([p99 for _, p99 in runs])},
            }
        )
    return rows


def before_run(path: Path) -> tuple[J, str]:
    """An earlier cluster run for the before and after chart, with its API summary rebuilt from records when absent."""
    results = J.load(path)
    if not results["api"]["summary"].arr() and isinstance(results.value, dict):
        results = J({**results.value, "api": {"summary": recorded_api_summary(path.parent / "raw" / "api")}})
    image = results["environment"]["images"]["rust"].text()
    digest = image.split("@sha256:", 1)[1][:8] if "@sha256:" in image else image
    return results, f"run {results['run']['id'].text()}, image {digest}"
