"""Command line: `python -m report RESULTS_JSON` writes report.html and report.md next to it."""

from __future__ import annotations

import argparse
import re
import sys
from html import escape
from pathlib import Path

from gwbench.common import public_name
from report.cluster import build_cluster, with_real_model
from report.conclusions import ConclusionsError, conclusions_section
from report.doc import Document, Heading, J, Para, to_html_blocks, to_markdown
from report.sections import (
    api_section,
    appendix,
    at_a_glance,
    batch_section,
    difftest_section,
    e2e_section,
    environment,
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
  --surface: #ffffff; --surface-2: #f6f6f6; --text: #191919; --text-2: #666666;
  --rule: #dddddd; --grid: #e6e6e6; --go: #257de0; --rust: #f47230; --rust-go: #7b4fc4; --warn: #a15c00;
}
@media (prefers-color-scheme: dark) {
  :root {
    color-scheme: dark;
    --surface: #191919; --surface-2: #232323; --text: #efefef; --text-2: #9c9c9c;
    --rule: #3a3a3a; --grid: #303030; --go: #338ced; --rust: #e76624; --rust-go: #a07ee6; --warn: #f2a600;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--surface); color: var(--text);
  font: 15px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; }
main { max-width: 1120px; margin: 0 auto; padding: 24px 28px 64px; }
nav { font-size: 13px; color: var(--text-2); margin: 8px 0 24px; }
nav a { color: var(--text-2); margin-right: 12px; }
h1 { font-size: 28px; margin: 0 0 4px; }
h2 { font-size: 21px; margin: 40px 0 8px; padding-top: 8px; border-top: 1px solid var(--rule); }
h3 { font-size: 17px; margin: 28px 0 8px; }
h4, h5 { font-size: 15px; margin: 20px 0 6px; }
p.meta { color: var(--text-2); margin-top: 0; }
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
figure.chart { margin: 12px 0 4px; }
figcaption { font-size: 13px; font-weight: 600; margin-bottom: 4px; }
.pair { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(420px, 100%), 1fr)); gap: 16px; }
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
svg .grid { stroke: var(--grid); stroke-width: 1; }
svg .whisker { stroke: var(--text); stroke-width: 1.2; opacity: 0.75; }
svg .point { fill: var(--surface); stroke: var(--text); stroke-width: 1; }
svg .median { stroke: var(--text); stroke-width: 2; }
svg .s-go { fill: var(--go); }
svg .s-rust { fill: var(--rust); }
svg .s-rust-go { fill: var(--rust-go); }
svg .dot { stroke: var(--surface); stroke-width: 1; fill-opacity: 0.85; }
.embedded { border-left: 3px solid var(--rule); padding-left: 16px; }
@media print {
  :root { --surface: #ffffff; --surface-2: #f3f3f3; --text: #000000; --text-2: #444444; --rule: #bbbbbb; --grid: #dddddd; --go: #257de0; --rust: #f47230; --rust-go: #7b4fc4; }
  body { font-size: 11pt; }
  main { max-width: none; padding: 0; }
  nav { display: none; }
  h2 { break-before: auto; }
  figure.chart, table, tr { break-inside: avoid; }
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
) -> Document:
    """The whole report: conclusions, the local run, then the cluster run, never mixed in one chart or table."""
    doc = Document("Batch gateway: Go vs Rust")
    paths = [path for path in (results_path, cluster_path) if path is not None]
    local = J.load(results_path) if results_path is not None else J(None)
    cluster = J.load(cluster_path) if cluster_path is not None else J(None)
    if real_model is not None:
        cluster = with_real_model(cluster, J.load(real_model))
        paths.append(real_model)
    if results_path is None:
        conclusions_section(doc, conclusions, local, cluster)
    else:
        results = local
        run = results["run"]
        doc.add(Para(f"Local run {run['id'].text()} ({run['mode'].text()} mode), started {run['started_at'].text()}, phases: {', '.join(p.text() for p in run['phases'].arr())}. Commit {results['environment']['source']['git_commit'].text()[:12]}.", "meta"))
        if cluster_path is not None:
            doc.add(Para("Two environments follow: the local run first (laptop VM, relative numbers), then the cluster run (server hardware, absolute numbers) in its own part. No chart or table mixes them.", "meta"))
        read_first(doc, results)
        at_a_glance(doc, results)
        conclusions_section(doc, conclusions, local, cluster)
        methodology(doc, results)
        environment(doc, results)
        size_section(doc, results)
        memory_section(doc, results)
        startup_section(doc, results)
        api_section(doc, results)
        batch_section(doc, results)
    if cluster_path is not None:
        build_cluster(doc, cluster)
    difftest_section(doc, difftest, allowlist)
    metrics_section(doc, metrics)
    e2e_section(doc, e2e)
    appendix(doc, paths)
    return doc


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
        f"<body><main><h1>{escape(doc.title)}</h1><nav>{toc}</nav>{to_html_blocks(doc)}</main></body></html>\n"
    )


def main(argv: list[str]) -> int:
    """Write the HTML and Markdown reports."""
    parser = argparse.ArgumentParser(prog="report", description=__doc__)
    parser.add_argument("results", type=Path, help="results.json of a local or a k8s run")
    parser.add_argument("--cluster", type=Path, help="results.json of a k8s run, reported in its own part")
    parser.add_argument("--html", type=Path, help="default: report.html next to results.json")
    parser.add_argument("--md", type=Path, help="default: report.md next to results.json")
    parser.add_argument("--real-model", type=Path, help="results.json of an earlier k8s run whose real-model measurement is reported when the --cluster run has none")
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
        doc = build(local, cluster, args.conclusions, args.difftest, args.allowlist, args.metrics_doc, e2e, real_model)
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
