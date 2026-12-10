"""Report sections built from results.json and the optional companion inputs."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime
from html import escape
from pathlib import Path

from report import svg
from report.doc import Bullets, Document, Heading, J, Para, Raw, Table
from report.markdown import to_html as markdown_to_html

SIDES = ("go", "rust")
VARIANT = "rust_go"
MEASURED = (*SIDES, VARIANT)
LABELS = {"go": "Go", "rust": "Rust", VARIANT: "Rust (compat: go)"}
STYLES = [svg.SeriesStyle("Go", "s-go"), svg.SeriesStyle("Rust", "s-rust"), svg.SeriesStyle(LABELS[VARIANT], "s-rust-go")]
VARIANT_COLUMNS = [LABELS[VARIANT], f"{LABELS[VARIANT]} / Go"]
OP_TITLES = {
    "upload_small": "File upload, 4 KiB",
    "upload_large": "File upload, near the 4 MiB limit",
    "file_retrieve": "File retrieve",
    "file_list": "File list",
    "file_content": "File content download (4 KiB)",
    "batch_create": "Batch create",
    "batch_retrieve": "Batch retrieve",
    "batch_list": "Batch list",
    "batch_cancel": "Batch cancel",
}


def mib(value: float | None) -> str:
    """Bytes as MiB."""
    return "n/a" if value is None else f"{value / 1024**2:.1f} MiB"


def ms(value: float | None) -> str:
    """Milliseconds with precision that fits the magnitude."""
    if value is None:
        return "n/a"
    if value < 10:
        return f"{value:.2f} ms"
    if value < 100:
        return f"{value:.1f} ms"
    return f"{value:,.0f} ms"


def rate(value: float | None, unit: str = "") -> str:
    """A throughput."""
    if value is None:
        return "n/a"
    text = f"{value:,.1f}" if value < 100 else f"{value:,.0f}"
    return f"{text} {unit}".strip()


def seconds(value: float | None) -> str:
    """Seconds with two decimals."""
    return "n/a" if value is None else f"{value:.2f} s"


def ratio(go: float | None, rust: float | None) -> str:
    """Rust divided by Go."""
    if go is None or rust is None or go == 0:
        return "n/a"
    return f"{rust / go:.2f}x"


def styles_for(values: dict[tuple[str, str], svg.Stat] | dict[tuple[str, str], list[float]]) -> list[svg.SeriesStyle]:
    """The series of STYLES that have a value in `values`."""
    names = {key[1] for key in values}
    return [style for style in STYLES if style.name in names]


def has_variant(results: J) -> bool:
    """Whether the run measured Rust with `compat: go`."""
    return any(row["side"].text() == VARIANT for key in ("api", "batch") for row in results[key]["summary"].arr())


def compared(label: str, values: dict[str, float | None], fmt: Callable[[float | None], str], variant: bool) -> list[str]:
    """A table row: Go, Rust, Rust / Go and, with `variant`, Rust (compat: go) and its ratio to Go."""
    go, rust = values.get("go"), values.get("rust")
    row = [label, fmt(go), fmt(rust), ratio(go, rust)]
    if variant:
        row += [fmt(values.get(VARIANT)), ratio(go, values.get(VARIANT))]
    return row


def spread(summary: J, fmt: Callable[[float | None], str]) -> str:
    """`median (min to max)` of a summarize() object, with n."""
    median = summary["median"].num()
    if median is None:
        return "n/a"
    n = int(summary["n"].num0())
    if n <= 1:
        return fmt(median)
    return f"{fmt(median)} ({fmt(summary['min'].num())} to {fmt(summary['max'].num())}, n={n})"


def stat(summary: J) -> svg.Stat | None:
    """Chart value from a summarize() object."""
    median = summary["median"].num()
    if median is None:
        return None
    return svg.Stat(
        center=median,
        low=summary["min"].num0(),
        high=summary["max"].num0(),
        points=[v.num0() for v in summary["values"].arr()],
    )


def at_a_glance(doc: Document, results: J) -> None:
    """Headline numbers, each with a pointer to its section."""
    rows: list[list[str]] = []
    variant = has_variant(results)
    size = results["size"]
    if size.present:
        for label, key, fmt in (
            ("Image, compressed (gzip layers)", "image_compressed_bytes", mib),
            ("Image, uncompressed", "image_uncompressed_bytes", mib),
            ("Executables, as shipped", "executables_total_bytes", mib),
            ("Executables, after strip --strip-all", "executables_total_stripped_bytes", mib),
        ):
            rows.append(compared(label, {side: size[side][key].num() for side in SIDES}, fmt, variant))
    idle = results["api"]["idle_memory"]
    if idle.present:
        rows.append(compared("Idle memory, API container", {side: idle[side]["roles"]["api"]["median"].num() for side in MEASURED}, mib, variant))
    idle_all = results["batch"]["idle_memory"]
    if idle_all.present:
        rows.append(compared("Idle memory, api + worker + gc", {side: idle_all[side]["total_median_bytes"].num() for side in MEASURED}, mib, variant))
    startup = results["startup"]["results"]
    if startup.present:
        for mode in ("cold", "warm"):
            values = {side: startup[side][mode]["ready_ms"]["median"].num() for side in SIDES}
            rows.append(compared(f"Start to first /ready 200, {mode} (median)", values, ms, variant))
    summary = results["api"]["summary"].arr()
    if summary:
        for op in OP_TITLES:
            mine = [row for row in summary if row["op"].text() == op]
            if not mine:
                continue
            top = max(int(row["concurrency"].num0()) for row in mine)
            values = {
                row["side"].text(): row["throughput_rps"]["median"].num()
                for row in mine
                if int(row["concurrency"].num0()) == top
            }
            rows.append(compared(f"{OP_TITLES[op]}, req/s at concurrency {top}", values, rate, variant))
    batch_rows = results["batch"]["summary"].arr()
    for row in batch_rows:
        if row["side"].text() != "go":
            continue
        lines = int(row["lines"].num0())
        rates = {
            side: next((r for r in batch_rows if r["side"].text() == side and int(r["lines"].num0()) == lines), J(None))["lines_per_s"]["median"].num()
            for side in MEASURED
        }
        rows.append(compared(f"Batch of {lines} lines, lines/s end to end (median)", rates, rate, variant))
    if rows:
        intro = "Medians unless stated. Rust / Go below 1 means Rust is smaller or lower; for throughput, above 1 means Rust is faster. The sections below give the spread and sample count of each figure."
        if variant:
            intro += f" {LABELS[VARIANT]} is the Rust image with compat: go, which gives the options that change work per request or batch Go's values (Methodology lists the asymmetries it removes); it shares Rust's image, so size and startup do not measure it."
        doc.add(
            Heading(1, "At a glance", "glance"),
            Para(intro),
            Table(["Measure", "Go", "Rust", "Rust / Go", *(VARIANT_COLUMNS if variant else [])], rows),
        )


def read_first(doc: Document, results: J) -> None:
    """Caveats and validity notes up front."""
    env = results["environment"]
    run = results["run"]
    items = [
        env["caveat"].text(),
        "Every chart has its numbers in a table next to it. Axes start at zero and every side shares one scale per chart. Bars are medians; whiskers span min to max across repetitions; dots are individual repetitions; n is the repetition count.",
    ]
    if run["mode"].text() == "quick":
        items.insert(
            0,
            "This is a quick (smoke) run: one repetition, seconds-long measurement windows and few startup samples. It proves the pipeline; do not draw conclusions from it. Use the full run for decisions.",
        )
    if results["aborted"].present:
        items.insert(0, f"The run stopped early: {results['aborted'].text()}. Sections after the failure are missing.")
    items.append("The known differences between the sides are listed under Methodology. Read them before comparing.")
    doc.add(Heading(1, "Read this first", "read-first"), Bullets(items))


def methodology(doc: Document, results: J) -> None:
    """Plan, limits, per-section methods and asymmetries."""
    plan = results["run"]["plan"]
    doc.add(Heading(1, "Methodology", "methodology"))
    rows = [[key, value.text() if not isinstance(value.value, list) else ", ".join(v.text() for v in value.arr())] for key, value in plan.members()]
    doc.add(Table(["Plan setting", "Value"], rows, caption=f"Mode: {results['run']['mode'].text()}", numeric=False))
    limit_rows = []
    for role, limit in results["limits"].members():
        cpus = limit["cpus"].text()
        memory = limit["memory_bytes"].num()
        limit_rows.append([role, cpus, mib(memory) if memory is not None else limit["memory"].text()])
    doc.add(Table(["Container role", "CPUs", "Memory"], limit_rows, caption="Resource limits, identical for every side", numeric=False))
    doc.add(Para(f"Rust log level (RUST_LOG): {results['run']['rust_log'].text('info')}."))
    for section, title in (("size", "Size"), ("startup", "Startup"), ("api", "API load"), ("batch", "End-to-end batches")):
        method = results[section]["method"]
        if method.present:
            doc.add(Heading(2, f"{title} method"), Para(method.text()))
    if results["memory_method"].present:
        doc.add(Heading(2, "Memory method"), Para(results["memory_method"].text()))
    overrides = results["environment"]["config_overrides"].arr()
    if overrides:
        doc.add(Heading(2, "Bench configuration against the difftest configuration"))
        doc.add(Para("The bench configs are copies of the difftest configs with these changes; anything else in the diff means the copies drifted."))
        for item in overrides:
            diff = item["diff"].text() or "(identical)"
            doc.add(Raw(f"<pre><code>{escape(diff)}</code></pre>", f"```diff\n{diff}\n```"))
    doc.add(Heading(2, "Known asymmetries", "asymmetries"))
    asymmetries_table(doc, results)


def asymmetries_table(doc: Document, results: J) -> None:
    """Known asymmetries, with the sides each one does not apply to when any entry names them."""
    entries = results["asymmetries"].arr()
    if not any(a["removed_for"].present for a in entries):
        doc.add(Table(["Topic", "Difference"], [[a["topic"].text(), a["detail"].text()] for a in entries], numeric=False))
        return
    rows = [[a["topic"].text(), a["detail"].text(), ", ".join(LABELS.get(s.text(), s.text()) for s in a["removed_for"].arr()) or "none"] for a in entries]
    doc.add(Table(["Topic", "Difference", "Removed for"], rows, caption="Removed for: sides on which compat: go gives Go's behaviour, so the difference does not apply", numeric=False))


def environment(doc: Document, results: J) -> None:
    """Machine, runtime, images and source."""
    env = results["environment"]
    host, runtime, source = env["host"], env["runtime"], env["source"]
    doc.add(Heading(1, "Environment", "environment"))
    rows = [
        ["Host CPU", f"{host['cpu_model'].text()}, {host['cpu_cores'].text()} cores ({host['performance_cores'].text()} performance, {host['efficiency_cores'].text()} efficiency)"],
        ["Host memory", mib(host["memory_bytes"].num())],
        ["Host OS", host["os"].text()],
        ["Container runtime", f"{runtime['description'].text()}; server {runtime['server_version'].text()}, docker CLI {runtime['client_version'].text()}, docker-compose {runtime['compose_version'].text()}"],
        ["VM", f"{runtime['vm_cpus'].text()} vCPUs, {mib(runtime['vm_memory_bytes'].num())}, {runtime['vm_os'].text()} kernel {runtime['vm_kernel'].text()}, cgroup v{runtime['cgroup_version'].text()}"],
        ["Load generator", f"{env['load_generator']['image'].text()} ({env['load_generator']['version'].text()})"],
        ["Python", env["python"].text()],
        ["Git commit", f"{source['git_commit'].text()} ({source['git_commit_time'].text()}), {source['dirty_paths'].text()} uncommitted paths"],
    ]
    doc.add(Table(["", ""], rows, numeric=False), Para(source["note"].text()))
    image_rows = []
    for side in (s for s in MEASURED if env["sides"][s].present):
        image = env["sides"][side]["image"]
        digests = ", ".join(d.text() for d in image["repo_digests"].arr())
        image_rows.append([LABELS[side], image["ref"].text(), image["id"].text()[:19], digests, image["created"].text(), image["platform"].text()])
    doc.add(Table(["Side", "Image", "Id", "Digests", "Created", "Platform"], image_rows, caption="Images under test", numeric=False))


def size_section(doc: Document, results: J) -> None:
    """Image and binary sizes."""
    size = results["size"]
    if not size.present:
        return
    doc.add(Heading(1, "Size", "size"))
    platforms = ", ".join(sorted({size[s]["platform"].text() for s in SIDES}))
    doc.add(Para(f"Measured for the platform built locally: {platforms}. Other platforms were not built."))
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for label, key in (
        ("Image compressed", "image_compressed_bytes"),
        ("Image uncompressed", "image_uncompressed_bytes"),
        ("Executables shipped", "executables_total_bytes"),
        ("Executables stripped", "executables_total_stripped_bytes"),
    ):
        go, rust = size["go"][key].num(), size["rust"][key].num()
        rows.append([label, mib(go), mib(rust), ratio(go, rust)])
        for side, value in (("Go", go), ("Rust", rust)):
            if value is not None:
                values[(label, side)] = svg.Stat(value / 1024**2, value / 1024**2, value / 1024**2)
    doc.add(Raw(svg.grouped_bars("Image and executable size (MiB, single measurement)", [r[0] for r in rows], styles_for(values), values, "MiB", lambda v: f"{v:.1f}")))
    doc.add(Table(["Measure", "Go", "Rust", "Rust / Go"], rows))
    binary_rows = []
    for side in SIDES:
        for binary in size[side]["binaries"].arr():
            binary_rows.append(
                [
                    LABELS[side],
                    binary["name"].text(),
                    binary["kind"].text().replace("_", " "),
                    mib(binary["bytes"].num()),
                    mib(binary["stripped_bytes"].num()),
                    "yes" if binary["shipped_stripped"].value else "no",
                    "static" if binary["statically_linked"].value else "dynamic",
                ]
            )
    doc.add(Table(["Side", "Binary", "Kind", "Shipped", "After strip --strip-all", "Shipped stripped", "Linking"], binary_rows, caption="Binaries in each image. Executable totals exclude shared libraries; the Rust binary needs the listed OpenSSL libraries, the Go binaries need nothing."))
    layer_rows = []
    for side in SIDES:
        for index, layer in enumerate(size[side]["layers"].arr()):
            layer_rows.append([LABELS[side], str(index + 1), mib(layer["uncompressed_bytes"].num()), mib(layer["compressed_bytes"].num())])
    doc.add(Table(["Side", "Layer", "Uncompressed", "Compressed"], layer_rows, caption="Image layers"))


def memory_section(doc: Document, results: J) -> None:
    """Idle and peak memory."""
    api_idle = results["api"]["idle_memory"]
    batch_idle = results["batch"]["idle_memory"]
    if not (api_idle.present or batch_idle.present):
        return
    doc.add(Heading(1, "Memory", "memory"))
    variant = has_variant(results)
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for label, source in (("API only (api phase)", api_idle), ("All roles (batch phase)", batch_idle)):
        if not source.present:
            continue
        for role in ("api", "worker", "gc"):
            go, rust, rust_go = source["go"]["roles"][role], source["rust"]["roles"][role], source[VARIANT]["roles"][role]
            if not go.present:
                continue
            cells = [label, role, spread(go, mib), spread(rust, mib), ratio(go["median"].num(), rust["median"].num())]
            if variant:
                cells += [spread(rust_go, mib), ratio(go["median"].num(), rust_go["median"].num())]
            rows.append(cells)
            for side, summary in (("go", go), ("rust", rust), (VARIANT, rust_go)):
                chart = stat(scaled(summary))
                if chart is not None:
                    values[(f"{role}, {label.split(' (')[0].lower()}", LABELS[side])] = chart
        totals = {side: source[side]["total_median_bytes"].num() for side in MEASURED}
        rows.append([label, "total", *compared("", totals, mib, variant)[1:]])
    doc.add(Raw(svg.grouped_bars("Idle memory per container (MiB, median of samples)", list(dict.fromkeys(k[0] for k in values)), styles_for(values), values, "MiB", lambda v: f"{v:.1f}")))
    doc.add(Table(["When", "Role", "Go", "Rust", "Rust / Go", *(VARIANT_COLUMNS if variant else [])], rows, caption="Idle memory after the settle time; median (min to max, n samples)"))
    api_rows = results["api"]["summary"].arr()
    if api_rows:
        peak_rows = []
        peaks: dict[tuple[str, str], svg.Stat] = {}
        for op, title in OP_TITLES.items():
            per_side: dict[str, float | None] = {}
            for side in MEASURED:
                mine = [row["peak_memory_bytes"].num0() for row in api_rows if row["op"].text() == op and row["side"].text() == side]
                per_side[side] = max(mine) if mine else None
            if per_side["go"] is None:
                continue
            peak_rows.append(compared(title, per_side, mib, variant))
            for side in MEASURED:
                value = per_side[side]
                if value is not None:
                    peaks[(title, LABELS[side])] = svg.Stat(value / 1024**2, value / 1024**2, value / 1024**2)
        doc.add(Raw(svg.grouped_bars("Peak API container memory during load, any concurrency (MiB)", [r[0] for r in peak_rows], styles_for(peaks), peaks, "MiB", lambda v: f"{v:.1f}")))
        doc.add(Table(["Operation", "Go", "Rust", "Rust / Go", *(VARIANT_COLUMNS if variant else [])], peak_rows, caption="Peak sampled memory of the API container across all concurrency levels and repetitions"))
    batch_rows = []
    for row in results["batch"]["summary"].arr():
        peak = row["peak_memory_bytes"]
        batch_rows.append([row["lines"].text(), LABELS.get(row["side"].text(), row["side"].text()), mib(peak["api"].num()), mib(peak["worker"].num()), mib(peak["gc"].num())])
    if batch_rows:
        doc.add(Table(["Lines", "Side", "api", "worker", "gc"], batch_rows, caption="Peak sampled memory per container during end-to-end batches"))


def scaled(summary: J) -> J:
    """A byte summarize() object converted to MiB."""
    def conv(v: J) -> float | None:
        n = v.num()
        return None if n is None else n / 1024**2
    return J({
        "median": conv(summary["median"]),
        "min": conv(summary["min"]),
        "max": conv(summary["max"]),
        "n": summary["n"].value,
        "values": [conv(v) for v in summary["values"].arr()],
    })


def startup_section(doc: Document, results: J, prefix: str = "", level: int = 1) -> None:
    """Startup samples and summaries."""
    startup = results["startup"]
    if not startup.present:
        return
    doc.add(Heading(level, "Startup", f"{prefix}startup"))
    rows = []
    samples: dict[tuple[str, str], list[float]] = defaultdict(list)
    for sample in startup["samples"].arr():
        side = LABELS[sample["side"].text()]
        samples[(f"{sample['mode'].text()}, /health", side)].append(sample["health_ms"].num0())
        samples[(f"{sample['mode'].text()}, /ready", side)].append(sample["ready_ms"].num0())
    for mode in ("cold", "warm"):
        for probe in ("health", "ready"):
            go = startup["results"]["go"][mode][f"{probe}_ms"]
            rust = startup["results"]["rust"][mode][f"{probe}_ms"]
            rows.append(
                [mode, f"/{probe}", spread(go, ms), spread(rust, ms), ms(go["p90"].num()), ms(rust["p90"].num()), ratio(go["median"].num(), rust["median"].num())]
            )
    doc.add(Raw(svg.strip("Process start to first 200 (ms); dots are starts, tick is the median", [f"{m}, /{p}" for m in ("cold", "warm") for p in ("health", "ready")], styles_for(samples), samples, "ms", lambda v: f"{v:.0f} ms")))
    doc.add(Table(["Mode", "Probe", "Go median (min to max, n)", "Rust median (min to max, n)", "Go p90", "Rust p90", "Rust / Go"], rows))


def api_section(doc: Document, results: J, prefix: str = "", level: int = 1) -> None:
    """Per operation tables and charts."""
    api = results["api"]
    if not api.present:
        return
    doc.add(Heading(level, "API load", f"{prefix}api"))
    summary = api["summary"].arr()
    failed = [run for run in api["runs"].arr() if run["error"].present]
    if failed:
        doc.add(Para(f"{len(failed)} k6 runs failed and are excluded:", "warn"))
        doc.add(Bullets([f"{LABELS.get(r['side'].text(), r['side'].text())} {r['op'].text()} c={r['concurrency'].text()} rep {r['rep'].text()}: {r['error'].text()[:300]}" for r in failed]))
    loadgen = [run["loadgen_peak_cpu_percent"].num() for run in api["runs"].arr() if run["loadgen_peak_cpu_percent"].num() is not None]
    if loadgen:
        doc.add(Para(f"Load generator peak CPU across runs: {max(v for v in loadgen if v is not None):.0f}% of one core (limit {results['limits']['loadgen']['cpus'].text()} CPUs). A run whose load generator sits near its limit measures k6 as much as the gateway; check the k6 CPU column."))
    for op, title in OP_TITLES.items():
        mine = [row for row in summary if row["op"].text() == op]
        if not mine:
            continue
        doc.add(Heading(level + 1, title, f"{prefix}api-{op}"))
        levels = sorted({int(row["concurrency"].num0()) for row in mine})
        throughput: dict[tuple[str, str], svg.Stat] = {}
        p99: dict[tuple[str, str], svg.Stat] = {}
        rows = []
        for level in levels:
            for side in MEASURED:
                row = next((r for r in mine if int(r["concurrency"].num0()) == level and r["side"].text() == side), None)
                if row is None:
                    continue
                category = f"c={level}"
                chart = stat(row["throughput_rps"])
                if chart is not None:
                    throughput[(category, LABELS[side])] = chart
                chart = stat(row["latency_ms"]["p99"])
                if chart is not None:
                    p99[(category, LABELS[side])] = chart
                statuses = ", ".join(f"{code}: {hits.text()}" for code, hits in row["status_counts"].members())
                resources = row["resources"]
                if resources.present:
                    usage = [
                        f"{resources['cpu_cores']['median'].num0():.2f}",
                        f"{resources['loadgen_cpu_cores']['median'].num0():.2f}",
                        mib(resources["memory_max_usage_bytes"]["max"].num()),
                    ]
                else:
                    usage = [f"{row['peak_cpu_percent'].num0():.0f}%", f"{row['loadgen_peak_cpu_percent'].num0():.0f}%", mib(row["peak_memory_bytes"].num())]
                rows.append(
                    [
                        str(level),
                        LABELS[side],
                        row["reps"].text(),
                        spread(row["throughput_rps"], rate),
                        ms(row["latency_ms"]["p50"]["median"].num()),
                        ms(row["latency_ms"]["p90"]["median"].num()),
                        ms(row["latency_ms"]["p99"]["median"].num()),
                        ms(row["latency_ms"]["max"]["max"].num()),
                        f"{int(row['requests'].num0()):,}",
                        f"{int(row['errors'].num0()):,}",
                        statuses,
                        *usage,
                    ]
                )
        categories = [f"c={level}" for level in levels]
        doc.add(Raw(
            '<div class="pair">'
            + svg.grouped_bars(f"{title}: throughput (req/s) by concurrency", categories, styles_for(throughput), throughput, "requests per second", lambda v: rate(v), width=460, left=56)
            + svg.grouped_bars(f"{title}: p99 latency (ms) by concurrency", categories, styles_for(p99), p99, "milliseconds", lambda v: ms(v), width=460, left=56)
            + "</div>"
        ))
        if mine[0]["resources"].present:
            usage_columns = ["Gateway CPU (cores, bracket avg)", "k6 CPU (cores, bracket avg)", "Gateway memory peak"]
            caption = "Latency columns are medians across repetitions; Max is the largest single request. CPU is the cAdvisor average over a bracket around each run, summed over API pods (limit 2 cores per pod); memory is cgroup peak since the operation started."
        else:
            usage_columns = ["Gateway CPU peak", "k6 CPU peak", "Gateway memory peak"]
            caption = "Latency columns are medians across repetitions; Max is the largest single request. CPU peaks are percent of one core (limits: gateway 200%, k6 200%)."
        doc.add(Table(["Concurrency", "Side", "Reps", "Req/s median (min to max)", "p50", "p90", "p99", "Max", "Requests", "Errors", "Statuses", *usage_columns], rows, caption=caption))


def batch_section(doc: Document, results: J, prefix: str = "", level: int = 1, key: str = "batch", title: str = "End-to-end batches", note: str = "The backend is a replay server with zero latency, so these numbers measure gateway, queue and dispatch overhead, not inference.") -> None:
    """End-to-end batch runs."""
    batch = results[key]
    if not batch.present:
        return
    doc.add(Heading(level, title, f"{prefix}{key}"))
    doc.add(Para(note))
    if batch["method"].present:
        doc.add(Para(batch["method"].text()))
    invalid = [run for run in batch["runs"].arr() if not run["valid"].value]
    if invalid:
        doc.add(Para(f"{len(invalid)} runs did not complete with every output line and are excluded from the summary:", "warn"))
        doc.add(Bullets([f"{LABELS.get(r['side'].text(), '')} {r['lines'].text()} lines rep {r['rep'].text()}: status {r['status'].text('none')}, output lines {r['output_lines'].text()}, {r['error'].text()[:300]}" for r in invalid]))
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for row in batch["summary"].arr():
        side = row["side"].text()
        category = f"{int(row['lines'].num0())} lines"
        chart = stat(row["lines_per_s"])
        if chart is not None:
            values[(category, LABELS[side])] = chart
        rows.append([row["lines"].text(), LABELS[side], f"{row['valid_runs'].text()}/{row['runs'].text()}", spread(row["wall_s"], seconds), spread(row["lines_per_s"], lambda v: rate(v)), spread(row["completion_tokens_per_s"], lambda v: rate(v))])
    categories = sorted({k[0] for k in values}, key=lambda c: int(c.split()[0]))
    doc.add(Raw(svg.grouped_bars("End-to-end throughput (lines/s), create to terminal status", categories, styles_for(values), values, "lines per second", lambda v: rate(v))))
    doc.add(Table(["Lines", "Side", "Valid runs", "Wall time median (min to max)", "Lines/s median (min to max)", "Completion tokens/s"], rows))
    run_rows = []
    for run in batch["runs"].arr():
        counts = run["request_counts"]
        run_rows.append([run["lines"].text(), LABELS.get(run["side"].text(), ""), run["rep"].text(), run["status"].text(), f"{run['wall_s'].num0():.2f} s", rate(run["lines_per_s"].num()), f"{counts['completed'].text('0')}/{counts['total'].text('0')}", run["output_lines"].text(), run["error_lines"].text(), ms(run["create_ms"].num())])
    doc.add(Table(["Lines", "Side", "Rep", "Status", "Wall", "Lines/s", "Completed/total", "Output lines", "Error lines", "Create call"], run_rows, caption="Every run"))


def difftest_section(doc: Document, report_path: Path, allowlist_path: Path) -> None:
    """Differential test summary from the runner's JSON report and the allowlist."""
    doc.add(Heading(1, "Differential tests", "difftest"))
    if not report_path.exists():
        doc.add(Para(f"Not available: {report_path} does not exist. Run `just diff-up-rust` then `just difftest` from rust/ and regenerate this report.", "missing"))
        return
    report = J.load(report_path)
    when = datetime.fromtimestamp(report_path.stat().st_mtime, UTC).strftime("%Y-%m-%d %H:%M UTC")
    scenarios = report["scenarios"].arr()
    passed = sum(1 for s in scenarios if s["outcome"].text() == "pass")
    doc.add(Para(f"Go ({report['left'].text()}) on the left, Rust ({report['right'].text()}) on the right; report written {when}. {passed} of {len(scenarios)} scenarios passed; overall {'PASS' if report['passed'].value else 'FAIL'}. Stale allowlist entries: {len(report['stale_allowlist'].arr())}."))
    doc.add(Table(["Scenario", "Outcome", "Attempts", "Differences", "Allowed differences"], [[s["name"].text(), s["outcome"].text(), s["attempts"].text(), str(len(s["differences"].arr())), str(len(s["allowed"].arr()))] for s in scenarios], numeric=False))
    reasons: dict[str, tuple[int, set[str]]] = {}
    for scenario in scenarios:
        for allowed in scenario["allowed"].arr():
            reason = allowed["reason"].text()
            count, names = reasons.get(reason, (0, set()))
            names.add(scenario["name"].text())
            reasons[reason] = (count + 1, names)
    entries = J.load(allowlist_path)["entries"].arr() if allowlist_path.exists() else []
    doc.add(Table(
        ["Reason", "Occurrences", "Scenarios"],
        [[reason, str(count), ", ".join(sorted(names))] for reason, (count, names) in sorted(reasons.items(), key=lambda item: -item[1][0])],
        caption=f"Allowlisted differences grouped by reason ({len(entries)} allowlist entries in {allowlist_path.name})",
        numeric=False,
    ))


def metrics_section(doc: Document, metrics_path: Path) -> None:
    """The metrics fidelity mapping document."""
    doc.add(Heading(1, "Metrics fidelity", "metrics"))
    if not metrics_path.exists():
        doc.add(Para(f"Not available: {metrics_path} does not exist yet. Regenerate this report once it is written.", "missing"))
        return
    text = metrics_path.read_text()
    doc.add(Para(f"Embedded from {metrics_path.name}."), Raw(f'<div class="embedded">{markdown_to_html(text, heading_offset=2)}</div>', text))


def e2e_section(doc: Document, runs: list[tuple[str, Path]]) -> None:
    """The real-hardware acceptance reports, one subsection per labeled run."""
    doc.add(Heading(1, "Real-hardware end-to-end test", "e2e"))
    for index, (label, path) in enumerate(runs):
        if len(runs) > 1:
            doc.add(Heading(2, label, f"e2e-{index + 1}"))
        if not path.exists():
            doc.add(Para(f"Not available: {path} does not exist. Run `just e2e-test CONTEXT NAMESPACE --report {path}` against a deployed stack and regenerate this report.", "missing"))
            continue
        report = J.load(path)
        intro = f"{label}: " if len(runs) == 1 and label else ""
        doc.add(Para(f"{intro}base URL {report['base_url'].text()}, model {report['model'].text()}, started {report['started_at'].text()}, {report['wall_seconds'].num0():.0f} s in total; overall {'PASS' if report['passed'].value else 'FAIL'}."))
        rows = []
        for scenario in report["scenarios"].arr():
            counts = ", ".join(f"{k}: {v.text()}" for k, v in scenario["request_counts"].members())
            rows.append([scenario["name"].text(), "pass" if scenario["passed"].value else "FAIL", scenario["status"].text(), f"{scenario['wall_seconds'].num0():.1f} s", counts, scenario["output_lines"].text(), scenario["error_lines"].text(), scenario["usage"]["completion_tokens"].text(), "; ".join(f.text() for f in scenario["failures"].arr()[:5])])
        doc.add(Table(["Scenario", "Result", "Batch status", "Wall", "Request counts", "Output lines", "Error lines", "Completion tokens", "Failures"], rows, caption=label, numeric=False))


def appendix(doc: Document, paths: list[Path]) -> None:
    """Where the raw data is."""
    doc.add(Heading(1, "Raw data", "raw"))
    items = []
    for path in paths:
        items.append(f"results.json: {path}; k6 summaries per run under {path.parent / 'raw' / 'api'}; batch runs in {path.parent / 'raw' / 'batch' / 'runs.json'}")
    items.append("Startup samples, per-run API records and batch runs are also inline in each results.json (schema in difftest/bench/README.md).")
    doc.add(Bullets(items))
