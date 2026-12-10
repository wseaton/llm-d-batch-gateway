"""Document model shared by the HTML and Markdown renderers, and a typed view over loaded JSON."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from html import escape
from pathlib import Path
from typing import Any


class J:
    """Read-only view over a JSON value; missing keys read as null instead of raising."""

    def __init__(self, value: Any) -> None:
        self.value = value

    @classmethod
    def load(cls, path: Path) -> J:
        """Parse a JSON file."""
        return cls(json.loads(path.read_text()))

    def __getitem__(self, key: str | int) -> J:
        if isinstance(key, int) and isinstance(self.value, list) and -len(self.value) <= key < len(self.value):
            return J(self.value[key])
        if isinstance(key, str) and isinstance(self.value, dict):
            return J(self.value.get(key))
        return J(None)

    @property
    def present(self) -> bool:
        """Not null."""
        return self.value is not None

    def num(self) -> float | None:
        """The number, or None."""
        if isinstance(self.value, bool) or not isinstance(self.value, int | float):
            return None
        return float(self.value)

    def num0(self) -> float:
        """The number, or 0."""
        return self.num() or 0.0

    def text(self, default: str = "") -> str:
        """The value as display text."""
        if self.value is None:
            return default
        return str(self.value)

    def arr(self) -> list[J]:
        """Elements of an array, empty otherwise."""
        return [J(item) for item in self.value] if isinstance(self.value, list) else []

    def members(self) -> list[tuple[str, J]]:
        """Members of an object, empty otherwise."""
        return [(str(k), J(v)) for k, v in self.value.items()] if isinstance(self.value, dict) else []


@dataclass(frozen=True)
class Heading:
    """Section heading; `anchor` becomes the HTML id."""

    level: int
    text: str
    anchor: str = ""


@dataclass(frozen=True)
class Para:
    """A paragraph of plain text."""

    text: str
    css: str = ""


@dataclass(frozen=True)
class Bullets:
    """An unordered list of plain text items."""

    items: list[str]


@dataclass(frozen=True)
class Table:
    """A table; every chart in the document has one of these next to it."""

    headers: list[str]
    rows: list[list[str]]
    caption: str = ""
    numeric: bool = True


@dataclass(frozen=True)
class Raw:
    """Pre-rendered HTML with the Markdown to use in its place."""

    html: str
    markdown: str = ""


@dataclass(frozen=True)
class Details:
    """Blocks collapsed under a one-line summary; open by default only when `open`."""

    summary: str
    blocks: list[Block]
    open: bool = False


type Block = Heading | Para | Bullets | Table | Raw | Details


@dataclass
class Document:
    """An ordered list of blocks."""

    title: str
    blocks: list[Block] = field(default_factory=list)

    def add(self, *blocks: Block) -> None:
        """Append blocks."""
        self.blocks.extend(blocks)


def md_cell(text: str) -> str:
    """Escape a Markdown table cell."""
    return text.replace("|", "\\|").replace("\n", " ")


def to_markdown(doc: Document) -> str:
    """The document as GitHub-flavored Markdown; charts are left out, their tables stay."""
    out = [f"# {doc.title}", ""]
    markdown_blocks(doc.blocks, out)
    return "\n".join(out).rstrip() + "\n"


def markdown_blocks(blocks: list[Block], out: list[str]) -> None:
    """Append `blocks` as Markdown; a Details block becomes its summary in bold followed by its blocks."""
    for block in blocks:
        match block:
            case Heading(level=level, text=text):
                out += ["#" * (level + 1) + " " + text, ""]
            case Para(text=text):
                out += [text, ""]
            case Bullets(items=items):
                out += [f"- {item}" for item in items] + [""]
            case Table(headers=headers, rows=rows, caption=caption):
                if caption:
                    out += [f"*{caption}*", ""]
                out.append("| " + " | ".join(md_cell(h) for h in headers) + " |")
                out.append("|" + "|".join("---" for _ in headers) + "|")
                out += ["| " + " | ".join(md_cell(c) for c in row) + " |" for row in rows]
                out.append("")
            case Raw(markdown=markdown):
                if markdown:
                    out += [markdown, ""]
            case Details(summary=summary, blocks=inner):
                out += [f"**{summary}**", ""]
                markdown_blocks(inner, out)


def to_html_blocks(doc: Document) -> str:
    """The document body as HTML."""
    return html_blocks(doc.blocks)


def html_blocks(blocks: list[Block]) -> str:
    """`blocks` as HTML."""
    out = []
    for block in blocks:
        match block:
            case Heading(level=level, text=text, anchor=anchor):
                tag = f"h{min(6, level + 1)}"
                ident = f' id="{escape(anchor)}"' if anchor else ""
                out.append(f"<{tag}{ident}>{escape(text)}</{tag}>")
            case Para(text=text, css=css):
                cls = f' class="{escape(css)}"' if css else ""
                out.append(f"<p{cls}>{escape(text)}</p>")
            case Bullets(items=items):
                out.append("<ul>" + "".join(f"<li>{escape(item)}</li>" for item in items) + "</ul>")
            case Table(headers=headers, rows=rows, caption=caption, numeric=numeric):
                cls = ' class="num"' if numeric else ""
                cap = f"<caption>{escape(caption)}</caption>" if caption else ""
                head = "".join(f"<th>{escape(h)}</th>" for h in headers)
                body = "".join("<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>" for row in rows)
                out.append(f'<div class="scroll"><table{cls}>{cap}<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>')
            case Raw(html=html):
                out.append(html)
            case Details(summary=summary, blocks=inner, open=is_open):
                attribute = " open" if is_open else ""
                out.append(f"<details{attribute}><summary>{escape(summary)}</summary>{html_blocks(inner)}</details>")
    return "\n".join(out)
