"""Command line: `python -m report RESULTS_JSON` writes report.html and report.md next to it."""

from __future__ import annotations

import argparse
import re
import sys
from html import escape
from pathlib import Path

from gwbench.common import public_name
from report import svg
from report.cluster import before_run, build_cluster, with_real_model
from report.conclusions import ConclusionsError, conclusions_section
from report.doc import Document, Heading, J, Para, Raw, to_html_blocks, to_markdown
from report.sections import (
    api_section,
    appendix,
    at_a_glance,
    batch_section,
    difftest_section,
    e2e_section,
    environment,
    headline_charts,
    headline_tiles,
    memory_section,
    methodology,
    metrics_section,
    read_first,
    size_section,
    startup_section,
)

RUST_DIR = Path(__file__).resolve().parents[3]
REPO_DIR = RUST_DIR.parent
LOCAL_PATH = re.compile(r"(/Users|/home|/private/tmp|/var/folders|/tmp)/[^\s<>\"')]*")

CSS = """
:root {
  color-scheme: light;
  --surface: #ffffff; --surface-2: #f6f6f6; --text: #191919; --text-2: #5e5e5e;
  --rule: #dddddd; --grid: #e6e6e6; --go: #257de0; --rust: #e8671f; --rust-go: #7b4fc4; --warn: #a15c00;
  --ok: #1a7f37; --bad: #c62828;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --surface: #191919; --surface-2: #232323; --text: #efefef; --text-2: #a8a8a8;
    --rule: #3a3a3a; --grid: #303030; --go: #4c9af0; --rust: #f07a3a; --rust-go: #b08ef0; --warn: #f2a600;
    --ok: #3fb950; --bad: #ff7b72;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--surface); color: var(--text);
  font: 15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; }
main { max-width: 1120px; margin: 0 auto; padding: 24px 28px 64px; }
nav { font-size: 13px; color: var(--text-2); margin: 8px 0 16px; }
nav a { color: var(--text-2); margin-right: 12px; }
h1 { font-size: 28px; margin: 0 0 4px; }
h2 { font-size: 21px; margin: 44px 0 8px; padding-top: 8px; border-top: 1px solid var(--rule); }
h3 { font-size: 17px; margin: 28px 0 6px; }
h4, h5 { font-size: 15px; margin: 16px 0 6px; }
p.meta { color: var(--text-2); margin: 0 0 8px; }
p.warn { color: var(--warn); font-weight: 600; }
p.missing { color: var(--text-2); font-style: italic; }
code { font: 13px ui-monospace, SFMono-Regular, Menlo, monospace; background: var(--surface-2); padding: 1px 4px; border-radius: 3px; }
pre code { display: block; padding: 10px; overflow-x: auto; }
.scroll { overflow-x: auto; margin: 8px 0 16px; }
table { border-collapse: collapse; font-size: 13px; width: 100%; }
caption { text-align: left; color: var(--text-2); padding: 4px 0; font-size: 13px; }
th, td { border-bottom: 1px solid var(--rule); padding: 5px 8px; text-align: left; vertical-align: top; }
th { font-weight: 600; background: var(--surface-2); }
table.num td { font-variant-numeric: tabular-nums; }
table.grid { width: auto; }
table.grid { font-size: 12px; }
table.grid th, table.grid td { white-space: nowrap; padding: 4px 6px; }
table.grid tbody th { background: none; }
td.ok { color: var(--ok); font-weight: 600; }
td.fail { color: var(--bad); font-weight: 700; }
td.none { color: var(--text-2); }
figure.chart { margin: 8px 0 4px; overflow-x: auto; }
figcaption { font-size: 13px; font-weight: 600; margin-bottom: 2px; }
.pair { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(460px, 100%), 1fr)); gap: 20px; }
.defs { position: absolute; width: 0; height: 0; overflow: hidden; }
.keys { display: flex; flex-wrap: wrap; gap: 14px; font-size: 13px; margin: 2px 0 4px; }
.key { display: inline-flex; align-items: center; gap: 6px; }
.multiples { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(260px, 100%), 1fr)); gap: 4px 18px; }
.multiples figure.chart { margin: 0; }
.multiples figcaption { font-weight: 500; color: var(--text-2); }
.tiles { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(250px, 100%), 1fr)); gap: 12px; margin: 16px 0 20px; }
.tile { background: var(--surface-2); border: 1px solid var(--rule); border-radius: 10px; padding: 10px 14px 12px; }
.t-title { font-size: 12px; color: var(--text-2); text-transform: uppercase; letter-spacing: 0.04em; margin-bottom: 4px; }
.t-row { display: flex; flex-wrap: wrap; align-items: center; gap: 0 7px; line-height: 1.35; }
.t-side { flex: 1; font-size: 13px; color: var(--text-2); white-space: nowrap; }
.t-value { margin-left: auto; font-size: 19px; font-weight: 650; font-variant-numeric: tabular-nums; white-space: nowrap; }
.t-cmp { margin-top: 6px; font-size: 13px; font-weight: 600; }
.swatch { flex: none; }
.cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(300px, 100%), 1fr)); gap: 14px; margin: 8px 0; }
.card { border: 1px solid var(--rule); border-radius: 10px; padding: 2px 16px 8px; }
.card h3 { font-size: 15px; margin: 12px 0 6px; }
.card ul { padding-left: 18px; margin: 0 0 6px; }
.card li { margin: 0 0 7px; font-size: 14px; }
.card p { font-size: 13px; color: var(--text-2); }
details { margin: 6px 0 14px; border: 1px solid var(--rule); border-radius: 8px; padding: 0 12px; }
details > summary { cursor: pointer; padding: 7px 0; font-size: 13px; font-weight: 600; color: var(--text-2); }
details[open] > summary { border-bottom: 1px solid var(--rule); margin-bottom: 8px; }
.switch { margin: 6px 0 4px; }
.switch > input { position: absolute; opacity: 0; pointer-events: none; }
.switch > label { display: inline-block; padding: 2px 11px; margin: 0 4px 4px 0; border: 1px solid var(--rule); border-radius: 999px; font-size: 13px; cursor: pointer; color: var(--text-2); }
.switch > input:checked + label { background: var(--text); color: var(--surface); border-color: var(--text); }
.switch > input:focus-visible + label { outline: 2px solid var(--go); outline-offset: 2px; }
.switch .pane { display: none; }
.switch > input:nth-of-type(1):checked ~ .panes > .pane:nth-child(1),
.switch > input:nth-of-type(2):checked ~ .panes > .pane:nth-child(2),
.switch > input:nth-of-type(3):checked ~ .panes > .pane:nth-child(3),
.switch > input:nth-of-type(4):checked ~ .panes > .pane:nth-child(4),
.switch > input:nth-of-type(5):checked ~ .panes > .pane:nth-child(5),
.switch > input:nth-of-type(6):checked ~ .panes > .pane:nth-child(6),
.switch > input:nth-of-type(7):checked ~ .panes > .pane:nth-child(7),
.switch > input:nth-of-type(8):checked ~ .panes > .pane:nth-child(8) { display: block; }
@media (max-width: 640px) {
  body { font-size: 14px; }
  main { padding: 16px 12px 48px; }
  h1 { font-size: 22px; }
  h2 { font-size: 18px; }
  nav a { display: inline-block; margin: 2px 10px 2px 0; }
}
svg text { font-size: 11px; }
svg .label { fill: var(--text); }
svg .tick, svg .value { fill: var(--text-2); font-variant-numeric: tabular-nums; }
svg .value { fill: var(--text); }
svg .grid { stroke: var(--grid); stroke-width: 1; }
svg .whisker { stroke: var(--text); stroke-width: 1.1; opacity: 0.6; }
svg .point { fill: var(--surface); stroke: var(--text); stroke-width: 0.9; opacity: 0.8; }
svg .median { stroke: var(--text); stroke-width: 2; }
svg .s-go { fill: var(--go); }
svg .s-rust { fill: url(#pat-rust); stroke: var(--rust); stroke-width: 0.8; }
svg .s-rust-go { fill: url(#pat-rust-go); stroke: var(--rust-go); stroke-width: 0.8; }
svg .s-before { fill: var(--surface); stroke: var(--rust); stroke-width: 1.5; stroke-dasharray: 3 2; }
svg .pf-rust { fill: var(--rust); }
svg .pf-rust-go { fill: var(--rust-go); }
svg .pf-mark { fill: var(--surface); opacity: 0.55; }
svg .dot { stroke: var(--surface); stroke-width: 0.8; }
.embedded { border-left: 3px solid var(--rule); padding-left: 16px; }
@media print {
  :root { --surface: #ffffff; --surface-2: #f3f3f3; --text: #000000; --text-2: #444444; --rule: #bbbbbb; --grid: #dddddd; }
  body { font-size: 11pt; }
  main { max-width: none; padding: 0; }
  nav, .switch > label { display: none; }
  .switch .pane { display: block; }
  h2 { break-before: auto; }
  figure.chart, table, tr, .tile, .card { break-inside: avoid; }
  .pair { display: block; }
  .scroll { overflow: visible; }
}
"""


def build(
    results_path: Path | None,
    cluster_path: Path | None,
    conclusions: Path,
    difftest: Path,
    allowlist: Path,
    metrics: Path,
    e2e: list[tuple[str, Path]],
    real_model: Path | None = None,
    before: Path | None = None,
) -> Document:
    """The whole report: headline tiles and charts, conclusions, the cluster run, the local run, then the companion inputs."""
    doc = Document("Batch gateway: Go vs Rust")
    paths = [path for path in (cluster_path, results_path) if path is not None]
    local = J.load(results_path) if results_path is not None else J(None)
    cluster = J.load(cluster_path) if cluster_path is not None else J(None)
    if real_model is not None:
        cluster = with_real_model(cluster, J.load(real_model))
        paths.append(real_model)
    primary = cluster if cluster.present else local
    doc.add(Para(intro(local, cluster), "meta"))
    tiles = headline_tiles(primary)
    if tiles:
        doc.add(Raw(tiles))
    charts = headline_charts(primary)
    if charts is not None:
        doc.add(charts)
    at_a_glance(doc, primary)
    conclusions_section(doc, conclusions, local, cluster)
    if cluster.present:
        earlier = before_run(before) if before is not None else None
        if before is not None:
            paths.append(before)
        build_cluster(doc, cluster, *(earlier if earlier is not None else (None, "")))
    if local.present:
        local_part(doc, local, separate=cluster.present)
    difftest_section(doc, difftest, allowlist)
    metrics_section(doc, metrics)
    e2e_section(doc, e2e)
    appendix(doc, paths)
    return doc


def intro(local: J, cluster: J) -> str:
    """At most two sentences above the first chart."""
    source = cluster if cluster.present else local
    go = source["environment"]["images"]["go_release"]["tag"].text() or "Go"
    where = "a shared Kubernetes cluster, with a laptop run reported apart" if cluster.present and local.present else ("a shared Kubernetes cluster" if cluster.present else "a laptop VM")
    return f"The Go gateway ({go}) against the Rust rewrite on {where}. Tiles and the two charts below come from the {'cluster' if cluster.present else 'local'} run; bars are medians, hover for the range."


def local_part(doc: Document, results: J, separate: bool) -> None:
    """The local run with its own heading when a cluster run leads the report."""
    run = results["run"]
    doc.add(Heading(1, "Local run (laptop VM)" if separate else "Local run", "local"))
    doc.add(Para(f"Run {run['id'].text()} ({run['mode'].text()} mode), commit {results['environment']['source']['git_commit'].text()[:12]}. No chart or table mixes it with the cluster run.", "meta"))
    for block in read_first(results):
        doc.add(block)
    size_section(doc, results)
    memory_section(doc, results)
    startup_section(doc, results)
    api_section(doc, results)
    batch_section(doc, results)
    doc.add(methodology(results), environment(results))


def e2e_run(value: str) -> tuple[str, Path]:
    """`LABEL=PATH` or a bare PATH."""
    label, sep, path = value.partition("=")
    return (label, Path(path)) if sep else ("", Path(value))


def scrub(text: str) -> str:
    """Absolute paths made repo-relative, other local paths replaced, the cluster's internal name dropped."""
    text = text.replace(f"{REPO_DIR}/", "").replace(str(REPO_DIR), ".")
    text = public_name(text)
    return LOCAL_PATH.sub("<local path>", text)


def render_html(doc: Document) -> str:
    """A self-contained HTML page: inline CSS and SVG, no external resources."""
    toc = " ".join(
        f'<a href="#{escape(block.anchor)}">{escape(block.text)}</a>'
        for block in doc.blocks
        if isinstance(block, Heading) and block.level == 1 and block.anchor
    )
    return (
        "<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{escape(doc.title)}</title><style>{CSS}</style></head>"
        f"<body>{svg.PATTERNS}<main><h1>{escape(doc.title)}</h1><nav>{toc}</nav>{to_html_blocks(doc)}</main></body></html>\n"
    )


def main(argv: list[str]) -> int:
    """Write the HTML and Markdown reports."""
    parser = argparse.ArgumentParser(prog="report", description=__doc__)
    parser.add_argument("results", type=Path, help="results.json of a local or a k8s run")
    parser.add_argument("--cluster", type=Path, help="results.json of a k8s run, reported in its own part")
    parser.add_argument("--html", type=Path, help="default: report.html next to results.json")
    parser.add_argument("--md", type=Path, help="default: report.md next to results.json")
    parser.add_argument("--real-model", type=Path, help="results.json of an earlier k8s run whose real-model measurement is reported when the --cluster run has none")
    parser.add_argument("--before", type=Path, help="results.json of an earlier k8s run: Rust before and after for upload_small and batch_create")
    parser.add_argument("--conclusions", type=Path, default=RUST_DIR / "docs" / "conclusions.md")
    parser.add_argument("--difftest", type=Path, default=RUST_DIR / "target" / "difftest" / "report.json")
    parser.add_argument("--allowlist", type=Path, default=RUST_DIR / "difftest" / "allowlist.json")
    parser.add_argument("--metrics-doc", type=Path, default=RUST_DIR / "docs" / "metrics.md")
    parser.add_argument(
        "--e2e",
        type=e2e_run,
        action="append",
        metavar="[LABEL=]PATH",
        help="an e2e acceptance report, repeatable (default: rust/target/e2e/report.json)",
    )
    args = parser.parse_args(argv)
    results: Path = args.results.resolve()
    local: Path | None = results
    cluster: Path | None = args.cluster.resolve() if args.cluster else None
    if J.load(results)["run"]["target"].text("local") == "k8s":
        local, cluster = None, results
    try:
        e2e = args.e2e or [("", RUST_DIR / "target" / "e2e" / "report.json")]
        real_model: Path | None = args.real_model.resolve() if args.real_model else None
        before: Path | None = args.before.resolve() if args.before else None
        doc = build(local, cluster, args.conclusions, args.difftest, args.allowlist, args.metrics_doc, e2e, real_model, before)
    except ConclusionsError as error:
        print(f"report: {error}", file=sys.stderr)
        return 1
    html_path: Path = args.html or results.parent / "report.html"
    md_path: Path = args.md or results.parent / "report.md"
    html = scrub(render_html(doc))
    html_path.write_text(html)
    md_path.write_text(scrub(to_markdown(doc)))
    if len(html.encode()) > 8 * 1024**2:
        print(f"warning: {html_path} is {len(html.encode()) / 1024**2:.1f} MiB", file=sys.stderr)
    print(html_path)
    print(md_path)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
