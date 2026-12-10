"""The Conclusions section: a checked-in Markdown file whose {{...}} references resolve to measured values."""

from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path

from report.doc import Document, Heading, J, Raw
from report.markdown import inline
from report.markdown import to_html as markdown_to_html
from report.sections import mib, ms, rate, seconds

REFERENCE = re.compile(r"\{\{\s*(.*?)\s*\}\}")
RATIO = re.compile(r"^ratio\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)$")
FILTER = re.compile(r"^(\w+)\[([^\]]+)\]$")
FORMATS: dict[str, Callable[[float], str]] = {
    "mib": lambda v: mib(v),
    "ms": lambda v: ms(v),
    "s": lambda v: seconds(v),
    "rate": lambda v: rate(v),
    "percent": lambda v: f"{v:.0f}%",
    "int": lambda v: f"{v:,.0f}",
    "cores": lambda v: f"{v:.2f}",
    "raw": lambda v: f"{v:g}",
}


class ConclusionsError(Exception):
    """A reference in the conclusions file did not resolve."""


def unit_format(keys: list[str]) -> Callable[[float], str]:
    """The table format for a value reached through `keys`, from the nearest key with a unit."""
    for key in reversed(keys):
        if key.endswith("_bytes") or "_bytes_" in key or key.endswith("memory"):
            return FORMATS["mib"]
        if key.endswith("_ms") or key == "latency_ms" or key in ("p50", "p90", "p99"):
            return FORMATS["ms"]
        if key.endswith("_rps") or key.endswith("_per_s"):
            return FORMATS["rate"]
        if key.endswith("_percent"):
            return FORMATS["percent"]
        if key.endswith("_cores"):
            return FORMATS["cores"]
        if key.endswith("_s"):
            return FORMATS["s"]
    return FORMATS["raw"]


def lookup(roots: dict[str, J], path: str) -> tuple[float, list[str]]:
    """The number at `path` (root.key.key[field=value,...].key) and the keys walked."""
    parts = path.split(".")
    if parts[0] not in roots:
        raise ConclusionsError(f"{{{{{path}}}}}: root must be one of {sorted(roots)}")
    node = roots[parts[0]]
    if not node.present:
        raise ConclusionsError(f"{{{{{path}}}}}: no {parts[0]} results.json was given")
    keys: list[str] = []
    for part in parts[1:]:
        match = FILTER.match(part)
        name = match.group(1) if match else part
        node = node[name]
        keys.append(name)
        if match:
            wanted = dict(item.split("=", 1) for item in match.group(2).split(","))
            rows = [row for row in node.arr() if all(row[k.strip()].text() == v.strip() for k, v in wanted.items())]
            if len(rows) != 1:
                raise ConclusionsError(f"{{{{{path}}}}}: {part} matches {len(rows)} rows, expected 1")
            node = rows[0]
        if not node.present:
            raise ConclusionsError(f"{{{{{path}}}}}: nothing at {'.'.join([parts[0], *keys])}")
    if node["median"].present:
        node = node["median"]
    value = node.num()
    if value is None:
        raise ConclusionsError(f"{{{{{path}}}}}: not a number")
    return value, keys


def resolve(roots: dict[str, J], reference: str) -> str:
    """One {{...}} reference rendered like the tables render it."""
    expression, _, explicit = (piece.strip() for piece in reference.partition("|"))
    ratio = RATIO.match(expression)
    if ratio:
        go, _ = lookup(roots, ratio.group(1))
        rust, _ = lookup(roots, ratio.group(2))
        if go == 0:
            raise ConclusionsError(f"{{{{{reference}}}}}: denominator is zero")
        return f"{rust / go:.2f}x"
    value, keys = lookup(roots, expression)
    if explicit:
        if explicit not in FORMATS:
            raise ConclusionsError(f"{{{{{reference}}}}}: unknown format {explicit!r}, use one of {sorted(FORMATS)}")
        return FORMATS[explicit](value)
    return unit_format(keys)(value)


def substitute(text: str, roots: dict[str, J]) -> str:
    """`text` with every reference resolved; ConclusionsError lists every one that does not."""
    errors: list[str] = []

    def one(match: re.Match[str]) -> str:
        try:
            return resolve(roots, match.group(1))
        except ConclusionsError as error:
            errors.append(str(error))
            return match.group(0)

    out = REFERENCE.sub(one, text)
    if errors:
        raise ConclusionsError("unresolved references in the conclusions file:\n  " + "\n  ".join(errors))
    return out


def conclusions_section(doc: Document, path: Path, local: J, cluster: J) -> None:
    """The Conclusions section, absent when the file is: one card per `##` section of the file."""
    if not path.exists():
        return
    text = substitute(path.read_text(), {"local": local, "cluster": cluster})
    markdown = "\n".join(f"#{line}" if line.startswith("#") else line for line in text.splitlines())
    doc.add(Heading(1, "Conclusions", "conclusions"))
    doc.add(Raw(cards(text), markdown))


def cards(text: str) -> str:
    """Text before the first `##` heading as a lead, then each `##` section as a card."""
    lead: list[str] = []
    sections: list[tuple[str, list[str]]] = []
    for line in text.splitlines():
        if line.startswith("## "):
            sections.append((line[3:].strip(), []))
        elif sections:
            sections[-1][1].append(line)
        else:
            lead.append(line)
    html = markdown_to_html("\n".join(lead), heading_offset=1) if any(line.strip() for line in lead) else ""
    body = "".join(
        f'<section class="card"><h3>{inline(title)}</h3>{markdown_to_html(chr(10).join(lines), heading_offset=2)}</section>'
        for title, lines in sections
    )
    return html + f'<div class="cards">{body}</div>'
