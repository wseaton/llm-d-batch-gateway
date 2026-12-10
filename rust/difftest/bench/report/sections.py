"""Report sections built from results.json and the optional companion inputs.

Each topic is one chart with its full tables collapsed under it; methodology, environment and per-run
data are collapsed by default.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from html import escape
from pathlib import Path

from report import svg
from report.doc import Block, Bullets, Details, Document, Heading, J, Para, Raw, Table
from report.markdown import to_html as markdown_to_html

SIDES = ("go", "rust")
VARIANT = "rust_go"
MEASURED = (*SIDES, VARIANT)
LABELS = {"go": "Go", "rust": "Rust", VARIANT: "Rust (compat: go)"}
STYLE = {
    "go": svg.SeriesStyle("Go", "s-go"),
    "rust": svg.SeriesStyle("Rust", "s-rust"),
    VARIANT: svg.SeriesStyle(LABELS[VARIANT], "s-rust-go"),
}
STYLES = list(STYLE.values())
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
OP_SHORT = {
    "upload_small": "upload 4 KiB",
    "upload_large": "upload 4 MiB",
    "file_retrieve": "file retrieve",
    "file_list": "file list",
    "file_content": "file content",
    "batch_create": "batch create",
    "batch_retrieve": "batch retrieve",
    "batch_list": "batch list",
    "batch_cancel": "batch cancel",
}
PREFERRED_CONCURRENCY = 32
CHART_OPS = tuple(op for op in OP_TITLES if op != "upload_large")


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
    return svg.Stat(center=median, low=summary["min"].num0(), high=summary["max"].num0(), points=[v.num0() for v in summary["values"].arr()])


def scaled(summary: J) -> J:
    """A byte summarize() object converted to MiB."""

    def conv(v: J) -> float | None:
        n = v.num()
        return None if n is None else n / 1024**2

    return J({"median": conv(summary["median"]), "min": conv(summary["min"]), "max": conv(summary["max"]), "n": summary["n"].value, "values": [conv(v) for v in summary["values"].arr()]})


def single(value: float) -> svg.Stat:
    """A chart value measured once."""
    return svg.Stat(value, value, value)


def mib_label(value: float) -> str:
    """Chart label for a MiB value."""
    return f"{value:.1f} MiB"


def collapsed(summary: str, *blocks: Block) -> Details:
    """Blocks under a closed disclosure."""
    return Details(summary, list(blocks))


@dataclass(frozen=True)
class Headline:
    """One tile: how to read a value per side and which direction is better."""

    title: str
    values: dict[str, float | None]
    fmt: Callable[[float | None], str]
    higher_is_better: bool
    better: str
    worse: str


def headline_tiles(results: J) -> str:
    """Big-number tiles: pull size, cold start, idle memory, batch throughput at 1k and 10k lines, real model."""
    headlines: list[Headline] = []
    registry = results["size"]["registry"]
    if registry.present:
        headlines.append(Headline("Pull size, every role", {s: registry[s]["pull_bytes_all_roles"].num() for s in SIDES}, mib, False, "smaller", "larger"))
    elif results["size"].present:
        headlines.append(Headline("Image size, compressed", {s: results["size"][s]["image_compressed_bytes"].num() for s in SIDES}, mib, False, "smaller", "larger"))
    startup = results["startup"]["results"]
    if startup.present:
        headlines.append(Headline("Cold start to ready", {s: startup[s]["cold"]["ready_ms"]["median"].num() for s in SIDES}, ms, False, "sooner", "later"))
    idle = results["api"]["idle_memory"]
    if idle.present:
        headlines.append(Headline("Idle API pod memory", {s: idle[s]["roles"]["api"]["median"].num() for s in MEASURED}, mib, False, "less", "more"))
    batch = results["batch"]["summary"].arr()
    for lines in (1000, 10000):
        rows = {row["side"].text(): row["lines_per_s"]["median"].num() for row in batch if int(row["lines"].num0()) == lines}
        if rows:
            headlines.append(Headline(f"Batch of {lines:,} lines", rows, lambda v: rate(v, "lines/s"), True, "faster", "slower"))
    real = results["real_model"]["summary"].arr()
    if real:
        lines = int(real[0]["lines"].num0())
        rows = {row["side"].text(): row["completion_tokens_per_s"]["median"].num() for row in real if int(row["lines"].num0()) == lines}
        headlines.append(Headline(f"Real model, {lines} lines", rows, lambda v: rate(v, "tok/s"), True, "faster", "slower"))
    tiles = []
    for headline in headlines:
        values = [svg.TileValue(STYLE[side], headline.fmt(headline.values.get(side))) for side in MEASURED if headline.values.get(side) is not None]
        if len(values) < 2:
            continue
        tiles.append(svg.Tile(headline.title, values, comparison(headline)))
    return svg.tiles(tiles) if tiles else ""


def comparison(headline: Headline) -> str:
    """`Rust 2.6x smaller` style text, in the direction of the difference."""
    go, rust = headline.values.get("go"), headline.values.get("rust")
    if not go or not rust:
        return ""
    factor = rust / go if headline.higher_is_better else go / rust
    if 0.95 <= factor <= 1.05:
        return "Rust and Go within 5%"
    word = headline.better if factor > 1 else headline.worse
    return f"Rust {max(factor, 1 / factor):.1f}x {word}"


def batch_chart(results: J, key: str = "batch", title: str = "Batch throughput by size (lines/s, higher is better)", width: int = svg.WIDTH) -> str:
    """Grouped bars of lines per second by batch size."""
    values: dict[tuple[str, str], svg.Stat] = {}
    for row in results[key]["summary"].arr():
        chart = stat(row["lines_per_s"])
        if chart is not None:
            values[(f"{int(row['lines'].num0()):,} lines", LABELS[row["side"].text()])] = chart
    if not values:
        return ""
    categories = sorted({k[0] for k in values}, key=lambda c: int(c.split()[0].replace(",", "")))
    return svg.grouped_bars(title, categories, styles_for(values), values, "lines per second", lambda v: rate(v), width=width)


def api_levels(results: J) -> list[int]:
    """Concurrency levels of the API phase."""
    return sorted({int(row["concurrency"].num0()) for row in results["api"]["summary"].arr()})


def api_values(results: J, concurrency: int, metric: str) -> dict[tuple[str, str], svg.Stat]:
    """Chart values per (operation, side) at one concurrency; the 4 MiB upload is left to the tables."""
    values: dict[tuple[str, str], svg.Stat] = {}
    for op in CHART_OPS:
        for row in results["api"]["summary"].arr():
            if row["op"].text() != op or int(row["concurrency"].num0()) != concurrency:
                continue
            chart = stat(row["throughput_rps"] if metric == "rps" else row["latency_ms"]["p99"])
            if chart is not None:
                values[(OP_SHORT[op], LABELS[row["side"].text()])] = chart
    return values


def api_chart(results: J, concurrency: int, metric: str, width: int = svg.WIDTH) -> str:
    """Throughput per operation at one concurrency on a shared axis; p99 as one small chart per operation."""
    values = api_values(results, concurrency, metric)
    if not values:
        return ""
    categories = list(dict.fromkeys(k[0] for k in values))
    if metric == "rps":
        return svg.grouped_bars(f"API throughput at concurrency {concurrency} (req/s, higher is better)", categories, styles_for(values), values, "requests per second", lambda v: rate(v), width=width)
    panels = [(category, {side: v for (cat, side), v in values.items() if cat == category}) for category in categories]
    return svg.small_multiples(f"API p99 latency at concurrency {concurrency} (ms, lower is better; each operation on its own scale)", panels, styles_for(values), "ms", lambda v: ms(v))


def api_switcher(results: J, metric: str, name: str) -> str:
    """One API chart per concurrency level behind a switcher, opening at concurrency 32 when measured."""
    levels = api_levels(results)
    if not levels:
        return ""
    selected = levels.index(PREFERRED_CONCURRENCY) if PREFERRED_CONCURRENCY in levels else len(levels) - 1
    return svg.switcher(name, [(f"c={level}", api_chart(results, level, metric)) for level in levels], selected)


def headline_charts(results: J) -> Raw | None:
    """The two charts under the tiles: batch throughput and API throughput at the highest concurrency."""
    charts = [batch_chart(results, width=svg.HALF)]
    levels = api_levels(results)
    if levels:
        charts.append(api_chart(results, levels[-1], "rps", width=svg.HALF))
    charts = [chart for chart in charts if chart]
    if not charts:
        return None
    return Raw('<div class="pair">' + "".join(charts) + "</div>")


def at_a_glance(doc: Document, results: J) -> None:
    """Every headline number as one table, collapsed."""
    rows: list[list[str]] = []
    variant = has_variant(results)
    size = results["size"]
    if size.present and not size["registry"].present:
        for label, key, fmt in (
            ("Image, compressed (gzip layers)", "image_compressed_bytes", mib),
            ("Image, uncompressed", "image_uncompressed_bytes", mib),
            ("Executables, as shipped", "executables_total_bytes", mib),
            ("Executables, after strip --strip-all", "executables_total_stripped_bytes", mib),
        ):
            rows.append(compared(label, {side: size[side][key].num() for side in SIDES}, fmt, variant))
    if size["registry"].present:
        rows.append(compared("Pull size, every role", {side: size["registry"][side]["pull_bytes_all_roles"].num() for side in SIDES}, mib, variant))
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
    for op in OP_TITLES:
        mine = [row for row in summary if row["op"].text() == op]
        if not mine:
            continue
        top = max(int(row["concurrency"].num0()) for row in mine)
        values = {row["side"].text(): row["throughput_rps"]["median"].num() for row in mine if int(row["concurrency"].num0()) == top}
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
        doc.add(collapsed("Every headline number as a table", Table(["Measure", "Go", "Rust", "Rust / Go", *(VARIANT_COLUMNS if variant else [])], rows, caption="Medians. Rust / Go below 1 means Rust is smaller or lower; for throughput, above 1 means Rust is faster.")))


def series_note(results: J) -> str:
    """One sentence on what the third series is, when present."""
    if not has_variant(results):
        return ""
    return f"{LABELS[VARIANT]} is the same Rust image with every option that changes work per request set to Go's behaviour; it shares Rust's image, so size and startup do not measure it."


def read_first(results: J) -> list[Block]:
    """Validity notes for a run: a one-line warning when it is a quick run or stopped early, the rest collapsed."""
    run = results["run"]
    blocks: list[Block] = []
    if results["aborted"].present:
        blocks.append(Para(f"The run stopped early: {results['aborted'].text()}", "warn"))
    if run["mode"].text() == "quick":
        blocks.append(Para("Quick (smoke) run: one repetition and short windows; use it for size, not for conclusions.", "warn"))
    items = [
        results["environment"]["caveat"].text(),
        "Axes start at zero and every side shares one scale per chart. Bars are medians; whiskers span min to max across repetitions; dots are single repetitions. Hover a bar for its range and n.",
        "Go is drawn solid, Rust striped and Rust (compat: go) dotted, so the series stay apart without color.",
    ]
    blocks.append(collapsed("How to read this run", Bullets([item for item in items if item])))
    return blocks


def methodology(results: J) -> Details:
    """Plan, limits, per-section methods and asymmetries, collapsed."""
    plan = results["run"]["plan"]
    blocks: list[Block] = []
    rows = [[key, value.text() if not isinstance(value.value, list) else ", ".join(v.text() for v in value.arr())] for key, value in plan.members()]
    blocks.append(Table(["Plan setting", "Value"], rows, caption=f"Mode: {results['run']['mode'].text()}", numeric=False))
    limit_rows = []
    for role, limit in results["limits"].members():
        memory = limit["memory_bytes"].num()
        limit_rows.append([role, limit["cpus"].text(), mib(memory) if memory is not None else limit["memory"].text()])
    blocks.append(Table(["Container role", "CPUs", "Memory"], limit_rows, caption="Resource limits, identical for every side", numeric=False))
    blocks.append(Para(f"Rust log level (RUST_LOG): {results['run']['rust_log'].text('info')}."))
    for section, title in (("size", "Size"), ("startup", "Startup"), ("api", "API load"), ("batch", "End-to-end batches")):
        method = results[section]["method"]
        if method.present:
            blocks += [Heading(3, f"{title} method"), Para(method.text())]
    if results["memory_method"].present:
        blocks += [Heading(3, "Memory method"), Para(results["memory_method"].text())]
    overrides = results["environment"]["config_overrides"].arr()
    if overrides:
        blocks += [Heading(3, "Bench configuration against the difftest configuration"), Para("The bench configs are copies of the difftest configs with these changes; anything else in the diff means the copies drifted.")]
        for item in overrides:
            diff = item["diff"].text() or "(identical)"
            blocks.append(Raw(f"<pre><code>{escape(diff)}</code></pre>", f"```diff\n{diff}\n```"))
    blocks += [Heading(3, "Known asymmetries"), asymmetries_table(results)]
    return collapsed("Methodology and known asymmetries", *blocks)


def asymmetries_table(results: J) -> Table:
    """Known asymmetries, with the sides each one does not apply to when any entry names them."""
    entries = results["asymmetries"].arr()
    if not any(a["removed_for"].present for a in entries):
        return Table(["Topic", "Difference"], [[a["topic"].text(), a["detail"].text()] for a in entries], numeric=False)
    rows = [[a["topic"].text(), a["detail"].text(), ", ".join(LABELS.get(s.text(), s.text()) for s in a["removed_for"].arr()) or "none"] for a in entries]
    return Table(["Topic", "Difference", "Removed for"], rows, caption="Removed for: sides on which compat: go gives Go's behaviour, so the difference does not apply", numeric=False)


def environment(results: J) -> Details:
    """Machine, runtime, images and source, collapsed."""
    env = results["environment"]
    host, runtime, source = env["host"], env["runtime"], env["source"]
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
    image_rows = []
    for side in (s for s in MEASURED if env["sides"][s].present):
        image = env["sides"][side]["image"]
        digests = ", ".join(d.text() for d in image["repo_digests"].arr())
        image_rows.append([LABELS[side], image["ref"].text(), image["id"].text()[:19], digests, image["created"].text(), image["platform"].text()])
    return collapsed(
        "Environment",
        Table(["", ""], rows, numeric=False),
        Para(source["note"].text()),
        Table(["Side", "Image", "Id", "Digests", "Created", "Platform"], image_rows, caption="Images under test", numeric=False),
    )


def size_section(doc: Document, results: J) -> None:
    """Image and binary sizes."""
    size = results["size"]
    if not size.present:
        return
    doc.add(Heading(2, "Size", "size"))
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
        for side, value in (("go", go), ("rust", rust)):
            if value is not None:
                values[(label, LABELS[side])] = single(value / 1024**2)
    platforms = ", ".join(sorted({size[s]["platform"].text() for s in SIDES}))
    doc.add(Raw(svg.grouped_bars(f"Image and executable size, {platforms} (MiB, lower is better)", [r[0] for r in rows], styles_for(values), values, "MiB", mib_label)))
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
    layer_rows = []
    for side in SIDES:
        for index, layer in enumerate(size[side]["layers"].arr()):
            layer_rows.append([LABELS[side], str(index + 1), mib(layer["uncompressed_bytes"].num()), mib(layer["compressed_bytes"].num())])
    doc.add(
        collapsed(
            "Size tables: totals, binaries, layers",
            Table(["Measure", "Go", "Rust", "Rust / Go"], rows),
            Table(["Side", "Binary", "Kind", "Shipped", "After strip --strip-all", "Shipped stripped", "Linking"], binary_rows, caption="Binaries in each image. Executable totals exclude shared libraries."),
            Table(["Side", "Layer", "Uncompressed", "Compressed"], layer_rows, caption="Image layers"),
        )
    )


def idle_memory(doc: Document, results: J, anchor: str, per_pod: bool) -> None:
    """Idle memory per role as one chart, the table collapsed."""
    sources = [(label, results[key]["idle_memory"]) for label, key in (("API only (api phase)", "api"), ("All roles (batch phase)", "batch"))]
    if not any(source.present for _, source in sources):
        return
    doc.add(Heading(2, "Idle memory", anchor))
    variant = has_variant(results)
    rows = []
    values: dict[tuple[str, str], svg.Stat] = {}
    for label, source in sources:
        if not source.present:
            continue
        for role in ("api", "worker", "gc"):
            go = source["go"]["roles"][role]
            if not go.present:
                continue
            per_side = {side: source[side]["roles"][role] for side in MEASURED}
            cells = [label, role, *([go["pods"].text()] if per_pod else []), spread(go, mib), spread(per_side["rust"], mib), ratio(go["median"].num(), per_side["rust"]["median"].num())]
            if variant:
                cells += [spread(per_side[VARIANT], mib), ratio(go["median"].num(), per_side[VARIANT]["median"].num())]
            rows.append(cells)
            for side, summary in per_side.items():
                chart = stat(scaled(summary))
                if chart is not None:
                    values[(f"{role}, {label.split(' (')[0].lower()}", LABELS[side])] = chart
        if not per_pod:
            totals = {side: source[side]["total_median_bytes"].num() for side in MEASURED}
            rows.append([label, "total", *compared("", totals, mib, variant)[1:]])
    what = "per pod (MiB, cAdvisor working set)" if per_pod else "per container (MiB)"
    doc.add(Raw(svg.grouped_bars(f"Idle memory {what}, lower is better", list(dict.fromkeys(k[0] for k in values)), styles_for(values), values, "MiB", mib_label)))
    pods = ["Pods per side"] if per_pod else []
    unit = " per pod" if per_pod else ""
    headers = ["When", "Role", *pods, f"Go{unit}", f"Rust{unit}", "Rust / Go", *([f"{VARIANT_COLUMNS[0]}{unit}", VARIANT_COLUMNS[1]] if variant else [])]
    doc.add(collapsed("Idle memory table", Table(headers, rows, caption="After the settle time; median over pods and samples (min to max, n)")))


def peak_memory(results: J) -> list[Block]:
    """Peak API memory per operation and per batch, as tables."""
    variant = has_variant(results)
    blocks: list[Block] = []
    api_rows = results["api"]["summary"].arr()
    peak_rows = []
    for op, title in OP_TITLES.items():
        per_side: dict[str, float | None] = {}
        for side in MEASURED:
            mine = [row["peak_memory_bytes"].num0() for row in api_rows if row["op"].text() == op and row["side"].text() == side]
            per_side[side] = max(mine) if mine else None
        if per_side["go"]:
            peak_rows.append(compared(title, per_side, mib, variant))
    if peak_rows:
        blocks.append(Table(["Operation", "Go", "Rust", "Rust / Go", *(VARIANT_COLUMNS if variant else [])], peak_rows, caption="Peak sampled memory of the API container across all concurrency levels and repetitions"))
    batch_rows = []
    for row in results["batch"]["summary"].arr():
        peak = row["peak_memory_bytes"]
        if peak["api"].present:
            batch_rows.append([row["lines"].text(), LABELS.get(row["side"].text(), row["side"].text()), mib(peak["api"].num()), mib(peak["worker"].num()), mib(peak["gc"].num())])
    if batch_rows:
        blocks.append(Table(["Lines", "Side", "api", "worker", "gc"], batch_rows, caption="Peak sampled memory per container during end-to-end batches"))
    return blocks


def memory_section(doc: Document, results: J) -> None:
    """Idle memory chart, with peak memory tables collapsed."""
    idle_memory(doc, results, "memory", per_pod=False)
    peaks = peak_memory(results)
    if peaks:
        doc.add(collapsed("Peak memory under load", *peaks))


def startup_section(doc: Document, results: J, prefix: str = "", level: int = 2, extra: list[Block] | None = None) -> None:
    """Startup samples as a strip chart, the summary table collapsed."""
    startup = results["startup"]
    if not startup.present:
        return
    doc.add(Heading(level, "Startup", f"{prefix}startup"))
    samples: dict[tuple[str, str], list[float]] = defaultdict(list)
    for sample in startup["samples"].arr():
        side = LABELS[sample["side"].text()]
        samples[(f"{sample['mode'].text()}, /health", side)].append(sample["health_ms"].num0())
        samples[(f"{sample['mode'].text()}, /ready", side)].append(sample["ready_ms"].num0())
    rows = []
    for mode in ("cold", "warm"):
        for probe in ("health", "ready"):
            go = startup["results"]["go"][mode][f"{probe}_ms"]
            rust = startup["results"]["rust"][mode][f"{probe}_ms"]
            rows.append([mode, f"/{probe}", spread(go, ms), spread(rust, ms), ms(go["p90"].num()), ms(rust["p90"].num()), ratio(go["median"].num(), rust["median"].num())])
    doc.add(Raw(svg.strip("Process start to first 200 (ms, lower is better); dots are starts, the tick is the median", [f"{m}, /{p}" for m in ("cold", "warm") for p in ("health", "ready")], styles_for(samples), samples, "milliseconds", lambda v: f"{v:.0f} ms")))
    blocks: list[Block] = [Table(["Mode", "Probe", "Go median (min to max, n)", "Rust median (min to max, n)", "Go p90", "Rust p90", "Rust / Go"], rows)]
    if startup["method"].present:
        blocks.append(Para(startup["method"].text()))
    doc.add(collapsed("Startup table and method", *blocks, *(extra or [])))


def api_section(doc: Document, results: J, prefix: str = "", level: int = 2) -> None:
    """API throughput and p99 by operation, one concurrency at a time; per-operation tables collapsed."""
    api = results["api"]
    if not api["summary"].arr():
        return
    doc.add(Heading(level, "API throughput", f"{prefix}api"))
    failed = [run for run in api["runs"].arr() if run["error"].present]
    if failed:
        doc.add(Para(f"{len(failed)} k6 runs failed and are excluded; they are listed in the per-operation data.", "warn"))
    doc.add(Raw(api_switcher(results, "rps", f"{prefix}api-rps")))
    doc.add(Heading(level, "API p99 latency", f"{prefix}api-p99"))
    doc.add(Raw(api_switcher(results, "p99", f"{prefix}api-p99")))
    blocks: list[Block] = []
    if failed:
        blocks.append(Bullets([f"{LABELS.get(r['side'].text(), r['side'].text())} {r['op'].text()} c={r['concurrency'].text()} rep {r['rep'].text()}: {r['error'].text()[:300]}" for r in failed]))
    loadgen = [v for v in (run["loadgen_peak_cpu_percent"].num() for run in api["runs"].arr()) if v is not None]
    if loadgen:
        blocks.append(Para(f"Load generator peak CPU across runs: {max(loadgen):.0f}% of one core (limit {results['limits']['loadgen']['cpus'].text()} CPUs)."))
    blocks += api_tables(results)
    if api["method"].present:
        blocks += [Heading(level + 1, "Method"), Para(api["method"].text())]
    doc.add(collapsed("Per-operation data: every concurrency, latency percentiles, CPU and memory", *blocks))


def api_tables(results: J) -> list[Block]:
    """One table per operation."""
    summary = results["api"]["summary"].arr()
    blocks: list[Block] = []
    for op, title in OP_TITLES.items():
        mine = [row for row in summary if row["op"].text() == op]
        if not mine:
            continue
        rows = []
        for row in sorted(mine, key=lambda r: (int(r["concurrency"].num0()), MEASURED.index(r["side"].text()))):
            statuses = ", ".join(f"{code}: {hits.text()}" for code, hits in row["status_counts"].members())
            resources = row["resources"]
            if resources.present:
                usage = [f"{resources['cpu_cores']['median'].num0():.2f}", f"{resources['loadgen_cpu_cores']['median'].num0():.2f}", mib(resources["memory_max_usage_bytes"]["max"].num())]
            else:
                usage = [f"{row['peak_cpu_percent'].num0():.0f}%", f"{row['loadgen_peak_cpu_percent'].num0():.0f}%", mib(row["peak_memory_bytes"].num())]
            rows.append(
                [
                    row["concurrency"].text(),
                    LABELS[row["side"].text()],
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
        usage_columns = ["Gateway CPU (cores)", "k6 CPU (cores)", "Gateway memory peak"] if mine[0]["resources"].present else ["Gateway CPU peak", "k6 CPU peak", "Gateway memory peak"]
        blocks.append(Table(["Concurrency", "Side", "Reps", "Req/s median (min to max)", "p50", "p90", "p99", "Max", "Requests", "Errors", "Statuses", *usage_columns], rows, caption=title))
    return blocks


def batch_section(
    doc: Document,
    results: J,
    prefix: str = "",
    level: int = 2,
    key: str = "batch",
    title: str = "Batch throughput",
    note: str = "Replay backend with zero latency: this measures gateway, queue and dispatch overhead, not inference.",
    detail: str = "",
) -> None:
    """End-to-end batch throughput by size; summary and every run collapsed."""
    batch = results[key]
    if not batch["summary"].arr():
        return
    doc.add(Heading(level, title, f"{prefix}{key}"))
    doc.add(Para(note, "meta"))
    invalid = [run for run in batch["runs"].arr() if not run["valid"].value]
    if invalid:
        doc.add(Para(f"{len(invalid)} runs did not complete with every output line and are excluded; they are listed in the tables.", "warn"))
    doc.add(Raw(batch_chart(results, key, f"{title} by size (lines/s, higher is better)")))
    rows = []
    for row in batch["summary"].arr():
        rows.append([row["lines"].text(), LABELS[row["side"].text()], f"{row['valid_runs'].text()}/{row['runs'].text()}", spread(row["wall_s"], seconds), spread(row["lines_per_s"], lambda v: rate(v)), spread(row["completion_tokens_per_s"], lambda v: rate(v))])
    run_rows = []
    for run in batch["runs"].arr():
        counts = run["request_counts"]
        run_rows.append([run["lines"].text(), LABELS.get(run["side"].text(), ""), run["rep"].text(), run["status"].text(), f"{run['wall_s'].num0():.2f} s", rate(run["lines_per_s"].num()), f"{counts['completed'].text('0')}/{counts['total'].text('0')}", run["output_lines"].text(), run["error_lines"].text(), ms(run["create_ms"].num())])
    blocks: list[Block] = [Table(["Lines", "Side", "Valid runs", "Wall time median (min to max)", "Lines/s median (min to max)", "Completion tokens/s"], rows)]
    if invalid:
        blocks.append(Bullets([f"{LABELS.get(r['side'].text(), '')} {r['lines'].text()} lines rep {r['rep'].text()}: status {r['status'].text('none')}, output lines {r['output_lines'].text()}, {r['error'].text()[:300]}" for r in invalid]))
    if detail:
        blocks.append(Para(detail))
    if batch["method"].present:
        blocks.append(Para(batch["method"].text()))
    blocks.append(Table(["Lines", "Side", "Rep", "Status", "Wall", "Lines/s", "Completed/total", "Output lines", "Error lines", "Create call"], run_rows, caption="Every run"))
    doc.add(collapsed(f"{title}: summary, method and every run", *blocks))


def before_after(doc: Document, before: J, after: J, label: str, ops: tuple[str, ...] = ("upload_small", "batch_create")) -> None:
    """Rust in an earlier cluster run against Rust in this one, per operation and concurrency."""
    old, new = "Rust before", "Rust after"
    styles = [svg.SeriesStyle(old, "s-before"), svg.SeriesStyle(new, "s-rust")]
    charts = []
    rows = []
    for op in ops:
        values: dict[tuple[str, str], svg.Stat] = {}
        for run, name in ((before, old), (after, new)):
            for row in run["api"]["summary"].arr():
                if row["op"].text() == op and row["side"].text() == "rust":
                    chart = stat(row["throughput_rps"])
                    if chart is not None:
                        values[(f"c={int(row['concurrency'].num0())}", name)] = chart
        if not values:
            continue
        levels = sorted({k[0] for k in values}, key=lambda c: int(c[2:]))
        charts.append(svg.grouped_bars(f"{OP_TITLES[op]}: Rust before and after (req/s, higher is better)", levels, styles, values, "requests per second", lambda v: rate(v), width=svg.HALF))
        for level in levels:
            was, now = values.get((level, old)), values.get((level, new))
            rows.append([OP_TITLES[op], level, rate(was.center) if was else "n/a", rate(now.center) if now else "n/a", ratio(was.center if was else None, now.center if now else None)])
    if not charts:
        return
    doc.add(Heading(2, "Rust before and after", "cluster-before-after"))
    doc.add(Para(f"Before: Rust in an earlier cluster run ({label}). After: Rust in this run. Same operations, concurrency levels and repetitions.", "meta"))
    doc.add(Raw('<div class="pair">' + "".join(charts) + "</div>"))
    doc.add(collapsed("Before and after table", Table(["Operation", "Concurrency", "Rust before", "Rust after", "After / before"], rows, caption="Median req/s over repetitions")))


def difftest_section(doc: Document, report_path: Path, allowlist_path: Path) -> None:
    """Differential test summary: one line, tables collapsed."""
    doc.add(Heading(1, "Differential tests", "difftest"))
    if not report_path.exists():
        doc.add(Para(f"Not available: {report_path} does not exist. Run `just diff-up-rust` then `just difftest` from rust/ and regenerate this report.", "missing"))
        return
    report = J.load(report_path)
    when = datetime.fromtimestamp(report_path.stat().st_mtime, UTC).strftime("%Y-%m-%d %H:%M UTC")
    scenarios = report["scenarios"].arr()
    passed = sum(1 for s in scenarios if s["outcome"].text() == "pass")
    verdict = "PASS" if report["passed"].value else "FAIL"
    doc.add(Para(f"{verdict}: {passed} of {len(scenarios)} scenarios pass with Go ({report['left'].text()}) and Rust ({report['right'].text()}) compared; {len(report['stale_allowlist'].arr())} stale allowlist entries. Report written {when}."))
    reasons: dict[str, tuple[int, set[str]]] = {}
    for scenario in scenarios:
        for allowed in scenario["allowed"].arr():
            reason = allowed["reason"].text()
            count, names = reasons.get(reason, (0, set()))
            names.add(scenario["name"].text())
            reasons[reason] = (count + 1, names)
    entries = J.load(allowlist_path)["entries"].arr() if allowlist_path.exists() else []
    doc.add(
        collapsed(
            "Scenarios and allowlisted differences",
            Table(["Scenario", "Outcome", "Attempts", "Differences", "Allowed differences"], [[s["name"].text(), s["outcome"].text(), s["attempts"].text(), str(len(s["differences"].arr())), str(len(s["allowed"].arr()))] for s in scenarios], numeric=False),
            Table(
                ["Reason", "Occurrences", "Scenarios"],
                [[reason, str(count), ", ".join(sorted(names))] for reason, (count, names) in sorted(reasons.items(), key=lambda item: -item[1][0])],
                caption=f"Allowlisted differences grouped by reason ({len(entries)} allowlist entries in {allowlist_path.name})",
                numeric=False,
            ),
        )
    )


def metrics_section(doc: Document, metrics_path: Path) -> None:
    """The metrics fidelity mapping document, collapsed."""
    doc.add(Heading(1, "Metrics fidelity", "metrics"))
    if not metrics_path.exists():
        doc.add(Para(f"Not available: {metrics_path} does not exist yet. Regenerate this report once it is written.", "missing"))
        return
    text = metrics_path.read_text()
    doc.add(collapsed(f"Metric mapping ({metrics_path.name})", Raw(f'<div class="embedded">{markdown_to_html(text, heading_offset=2)}</div>', text)))


E2E_IMAGE = re.compile(r"image (\S+)")
E2E_TRANSPORT = re.compile(r"(\w+) transport")


@dataclass(frozen=True)
class E2eRun:
    """One acceptance report with the grid coordinates read from its label and contents."""

    label: str
    path: Path
    report: J
    variant: str
    transport: str
    image: str

    @property
    def row(self) -> str:
        """Grid row name."""
        return f"{self.variant}, {self.transport}"


def e2e_run(label: str, path: Path) -> E2eRun:
    """Read one report; variant from the report (or the label), transport and image from the label."""
    report = J.load(path) if path.exists() else J(None)
    kind = report["variant"].text() or ("gateway" if label.lower().startswith("gateway") else "direct")
    variant = "Gateway (EPP flow control)" if kind == "gateway" else "Direct"
    transport = E2E_TRANSPORT.search(label)
    image = E2E_IMAGE.search(label)
    return E2eRun(label, path, report, variant, transport.group(1) if transport else "unknown transport", image.group(1) if image else (label or path.stem))


def e2e_grid(runs: list[E2eRun]) -> Raw:
    """Pass or FAIL per scenario (columns) and run (rows), with the overall result and wall time."""
    scenarios: list[str] = []
    for run in runs:
        for scenario in run.report["scenarios"].arr():
            if scenario["name"].text() not in scenarios:
                scenarios.append(scenario["name"].text())
    head = "".join(f"<th>{escape(name)}</th>" for name in ["Run", "Overall", "Wall", *scenarios])
    body = []
    md_rows = []
    for run in runs:
        results = {s["name"].text(): bool(s["passed"].value) for s in run.report["scenarios"].arr()}
        overall = bool(run.report["passed"].value)
        cells = [cell(overall), f"<td>{run.report['wall_seconds'].num0():.0f} s</td>"] + [cell(results[name]) if name in results else '<td class="none">not run</td>' for name in scenarios]
        body.append(f"<tr><th>{escape(run.row)}</th>{''.join(cells)}</tr>")
        words = [("pass" if results[name] else "FAIL") if name in results else "not run" for name in scenarios]
        md_rows.append("| " + " | ".join([run.row, "pass" if overall else "FAIL", f"{run.report['wall_seconds'].num0():.0f} s", *words]) + " |")
    html = f'<div class="scroll"><table class="grid"><thead><tr>{head}</tr></thead><tbody>{"".join(body)}</tbody></table></div>'
    md_head = "| " + " | ".join(["Run", "Overall", "Wall", *scenarios]) + " |\n|" + "|".join("---" for _ in range(len(scenarios) + 3)) + "|"
    return Raw(html, md_head + "\n" + "\n".join(md_rows))


def cell(passed: bool) -> str:
    """A grid cell that says pass or FAIL in words as well as color."""
    return '<td class="ok">pass</td>' if passed else '<td class="fail">FAIL</td>'


def e2e_section(doc: Document, inputs: list[tuple[str, Path]]) -> None:
    """Acceptance results as a pass/fail grid for the first image given; older images one line each, collapsed."""
    doc.add(Heading(1, "Real-hardware end-to-end test", "e2e"))
    runs = [e2e_run(label, path) for label, path in inputs]
    for run in runs:
        if not run.report.present:
            doc.add(Para(f"Not available: {run.path} does not exist. Run `just e2e-test CONTEXT NAMESPACE --report {run.path}` against a deployed stack and regenerate this report.", "missing"))
    present = [run for run in runs if run.report.present]
    if not present:
        return
    images = list(dict.fromkeys(run.image for run in present))
    newest = [run for run in present if run.image == images[0]]
    first = newest[0].report
    passed = sum(1 for run in newest if run.report["passed"].value)
    doc.add(Para(f"Image {images[0]}: {passed} of {len(newest)} runs pass against {first['model'].text()}.", "meta"))
    doc.add(e2e_grid(newest))
    for image in images[1:]:
        older = [run for run in present if run.image == image]
        ok = sum(1 for run in older if run.report["passed"].value)
        doc.add(collapsed(f"Image {image}: {ok} of {len(older)} runs pass ({'; '.join(run.row for run in older)})", e2e_grid(older)))
    tables: list[Block] = []
    for run in present:
        rows = []
        for scenario in run.report["scenarios"].arr():
            counts = ", ".join(f"{k}: {v.text()}" for k, v in scenario["request_counts"].members())
            rows.append([scenario["name"].text(), "pass" if scenario["passed"].value else "FAIL", scenario["status"].text(), f"{scenario['wall_seconds'].num0():.1f} s", counts, scenario["output_lines"].text(), scenario["error_lines"].text(), scenario["usage"]["completion_tokens"].text(), "; ".join(f.text() for f in scenario["failures"].arr()[:5])])
        report = run.report
        caption = f"{run.label or run.path.name}: base URL {report['base_url'].text()}, started {report['started_at'].text()}, {report['wall_seconds'].num0():.0f} s"
        tables.append(Table(["Scenario", "Result", "Batch status", "Wall", "Request counts", "Output lines", "Error lines", "Completion tokens", "Failures"], rows, caption=caption, numeric=False))
    doc.add(collapsed("Scenario details per run", *tables))


def appendix(doc: Document, paths: list[Path]) -> None:
    """Where the raw data is, collapsed."""
    doc.add(Heading(1, "Raw data", "raw"))
    items = [f"results.json: {path}; k6 summaries per run under {path.parent / 'raw' / 'api'}; batch runs in {path.parent / 'raw' / 'batch' / 'runs.json'}" for path in paths]
    items.append("Startup samples, per-run API records and batch runs are also inline in each results.json (schema in difftest/bench/README.md).")
    doc.add(collapsed("Files behind this report", Bullets(items)))
