"""The cluster section: results.json written by `gwbench --target k8s`, reported apart from the local run."""

from __future__ import annotations

from report import svg
from report.doc import J, Document, Heading, Para, Raw, Table
from report.sections import (
    LABELS,
    MEASURED,
    SIDES,
    VARIANT,
    VARIANT_COLUMNS,
    api_section,
    asymmetries_table,
    batch_section,
    has_variant,
    mib,
    ratio,
    scaled,
    spread,
    startup_section,
    stat,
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
    """Heading, caveat, environment, plan, limits and asymmetries."""
    environment = results["environment"]
    run = results["run"]
    doc.add(Heading(1, f"Cluster: {environment['context'].text()} (linux/amd64)", "cluster"))
    doc.add(Para(
        "Everything in this part ran on a Kubernetes cluster and is reported on its own: no chart or table here mixes "
        f"cluster and local numbers. Run {run['id'].text()} ({run['mode'].text()} mode), phases: "
        f"{', '.join(p.text() for p in run['phases'].arr())}.",
        "meta",
    ))
    doc.add(Para(environment["caveat"].text() + tenant_note(results), "warn"))
    if results["aborted"].present:
        doc.add(Para(f"The run stopped early: {results['aborted'].text()}", "warn"))
    doc.add(Heading(2, "Cluster environment", f"{PREFIX}environment"))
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
    doc.add(Table(["", ""], rows, numeric=False))
    node_rows = [
        [name, node["instance_type"].text(), node["gpu_class"].text("none"), node["cpu_model"].text(), node["cpu_capacity"].text(), node["memory_capacity"].text(), node["kernel"].text(), node["container_runtime"].text()]
        for name, node in environment["nodes"].members()
    ]
    doc.add(Table(["Node", "Instance type", "GPU class", "CPU", "CPUs", "Memory", "Kernel", "Runtime"], node_rows, caption="Nodes used", numeric=False))
    doc.add(Heading(2, "Cluster methodology", f"{PREFIX}methodology"))
    plan = run["plan"]
    doc.add(Table(["Plan setting", "Value"], [[key, value.text()] for key, value in plan.members()], numeric=False))
    limit_rows = []
    for side in (s for s in MEASURED if results["limits"][s].present):
        for role, spec in results["limits"][side].members():
            resources = spec["resources"]
            limit_rows.append([LABELS[side], role, spec["replicas"].text(), f"{resources['requests']['cpu'].text()} / {resources['requests']['memory'].text()}", f"{resources['limits']['cpu'].text()} / {resources['limits']['memory'].text()}"])
    doc.add(Table(["Side", "Role", "Replicas", "Requests (CPU / memory)", "Limits (CPU / memory)"], limit_rows, caption="Read from the live workloads", numeric=False))
    doc.add(Para(environment["resource_method"].text()))
    doc.add(Heading(3, "Known asymmetries on the cluster", f"{PREFIX}asymmetries"))
    asymmetries_table(doc, results)


def size(doc: Document, results: J) -> None:
    """Registry sizes."""
    registry = results["size"]["registry"]
    if not registry.present:
        return
    doc.add(Heading(2, "Image size (registry, linux/amd64)", f"{PREFIX}size"))
    doc.add(Para(results["size"]["method"].text()))
    rows = []
    for side in SIDES:
        for name, image in registry[side]["images"].members():
            rows.append([LABELS[side], name, mib(image["compressed_bytes"].num()), str(len(image["layers"].arr())), image["amd64_manifest"].text()[:19]])
    doc.add(Table(["Side", "Image", "Compressed", "Layers", "amd64 manifest"], rows, numeric=False))
    go, rust = registry["go"]["pull_bytes_all_roles"].num(), registry["rust"]["pull_bytes_all_roles"].num()
    values = {}
    for side, value in (("go", go), ("rust", rust)):
        if value is not None:
            values[("All roles, distinct layers", LABELS[side])] = svg.Stat(value / 1024**2, value / 1024**2, value / 1024**2)
    doc.add(Raw(svg.grouped_bars("Compressed bytes to pull every role (MiB)", ["All roles, distinct layers"], styles_for(values), values, "MiB", lambda v: f"{v:.1f}")))
    doc.add(Table(["Measure", "Go", "Rust", "Rust / Go"], [["Compressed, all roles", mib(go), mib(rust), ratio(go, rust)]]))


def memory(doc: Document, results: J) -> None:
    """Idle working set per pod."""
    sources = [(label, results[key]["idle_memory"]) for label, key in (("API only (api phase)", "api"), ("All roles (batch phase)", "batch"))]
    if not any(source.present for _, source in sources):
        return
    doc.add(Heading(2, "Idle memory", f"{PREFIX}memory"))
    variant = has_variant(results)
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for label, source in sources:
        if not source.present:
            continue
        for role in ("api", "worker", "gc"):
            go, rust, rust_go = source["go"]["roles"][role], source["rust"]["roles"][role], source[VARIANT]["roles"][role]
            if not go.present:
                continue
            cells = [label, role, go["pods"].text(), spread(go, mib), spread(rust, mib), ratio(go["median"].num(), rust["median"].num())]
            if variant:
                cells += [spread(rust_go, mib), ratio(go["median"].num(), rust_go["median"].num())]
            rows.append(cells)
            for side, summary in (("go", go), ("rust", rust), (VARIANT, rust_go)):
                chart = stat(scaled(summary))
                if chart is not None:
                    values[(f"{role}, {label.split(' (')[0].lower()}", LABELS[side])] = chart
    doc.add(Raw(svg.grouped_bars("Idle working set per pod (MiB, cAdvisor)", list(dict.fromkeys(k[0] for k in values)), styles_for(values), values, "MiB", lambda v: f"{v:.1f}")))
    variant_columns = [f"{VARIANT_COLUMNS[0]} per pod", VARIANT_COLUMNS[1]] if variant else []
    doc.add(Table(["When", "Role", "Pods per side", "Go per pod", "Rust per pod", "Rust / Go", *variant_columns], rows, caption="Working set after the settle time; median over pods and samples (min to max, n)"))


def rollouts(doc: Document, results: J) -> None:
    """Kubelet view of startup from rollout restarts."""
    startup = results["startup"]
    if not startup.present:
        return
    doc.add(Para(startup["method"].text()))
    rows = []
    for key, label in (("started_to_ready_s", "Container start to Ready"), ("created_to_ready_s", "Pod created to Ready")):
        go, rust = startup["results"]["go"]["rollout"][key], startup["results"]["rust"]["rollout"][key]
        rows.append([label, spread(go, seconds1), spread(rust, seconds1)])
    doc.add(Table(["Kubelet view (1 s resolution, probe periods included)", "Go", "Rust"], rows, caption="From `kubectl rollout restart` of each API Deployment"))


def build_cluster(doc: Document, results: J) -> None:
    """Every cluster section."""
    header(doc, results)
    size(doc, results)
    memory(doc, results)
    startup_section(doc, results, prefix=PREFIX, level=2)
    rollouts(doc, results)
    api_section(doc, results, prefix=PREFIX, level=2)
    batch_section(doc, results, prefix=PREFIX, level=2, note="Backend: vllm-vcr replay with zero latency, so this measures gateway, queue and dispatch overhead.")
    batch_section(
        doc,
        results,
        prefix=PREFIX,
        level=2,
        key="real_model",
        title="Real model (separate measurement)",
        note="Backend: vLLM serving the real model on GPUs. Inference dominates wall time here; read this as a check that neither gateway is in the way, not as a gateway comparison."
        + vllm_placement(results)
        + real_model_origin(results),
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
