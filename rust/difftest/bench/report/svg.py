"""Inline SVG charts (grouped horizontal bars, strip plots), number tiles and a CSS-only chart switcher.

Series differ by fill pattern as well as color: Go is solid, Rust striped, Rust with compat: go dotted,
and a "before" series is a hollow bar with a dashed outline. The patterns are defined once per page
(PATTERNS) and referenced by the CSS classes in report/__main__.py.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass, field
from html import escape

WIDTH = 960
HALF = 540
PANEL = 300
TOP = 38
BAR = 14
BAR_GAP = 3
GROUP_GAP = 14
AXIS = 34
CHAR = 6.4
PATTERNS = (
    '<svg class="defs" aria-hidden="true" focusable="false" width="0" height="0"><defs>'
    '<pattern id="pat-rust" patternUnits="userSpaceOnUse" width="6" height="6" patternTransform="rotate(45)">'
    '<rect class="pf-rust" width="6" height="6"/><rect class="pf-mark" width="2" height="6"/></pattern>'
    '<pattern id="pat-rust-go" patternUnits="userSpaceOnUse" width="6" height="6">'
    '<rect class="pf-rust-go" width="6" height="6"/><circle class="pf-mark" cx="3" cy="3" r="1.4"/></pattern>'
    "</defs></svg>"
)


@dataclass(frozen=True)
class SeriesStyle:
    """One series: display name and the CSS class carrying its fill."""

    name: str
    css: str


@dataclass(frozen=True)
class Stat:
    """A value with its spread: the bar is `center`, the whisker spans `low` to `high`."""

    center: float
    low: float
    high: float
    points: list[float] = field(default_factory=list)

    @property
    def n(self) -> int:
        """Sample count."""
        return len(self.points) if self.points else 1


@dataclass(frozen=True)
class TileValue:
    """One series in a tile."""

    style: SeriesStyle
    text: str


@dataclass(frozen=True)
class Tile:
    """A headline number per series with a one-line comparison."""

    title: str
    values: list[TileValue]
    comparison: str


def nice_scale(value: float) -> tuple[float, float]:
    """Axis top and tick step: the step is 1, 2 or 5 times a power of ten, about four steps to the top."""
    if value <= 0 or math.isnan(value):
        return 1.0, 0.25
    rough = value / 4
    power = 10.0 ** math.floor(math.log10(rough))
    step = next((m * power for m in (1, 2, 5, 10) if m * power >= rough), 10 * power)
    return step * math.ceil(value / step), step


def ticks(top: float, step: float) -> list[float]:
    """Ticks from zero to `top` every `step`."""
    return [step * i for i in range(int(round(top / step)) + 1)]


def compact(value: float) -> str:
    """Short tick label."""
    if value == 0:
        return "0"
    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:g}M"
    if abs(value) >= 1000:
        return f"{value / 1000:g}k"
    if abs(value) < 1:
        return f"{value:.2g}"
    return f"{value:g}"


def text_width(text: str) -> float:
    """Approximate rendered width of `text` at the chart font size."""
    return len(text) * CHAR


def swatch(style: SeriesStyle, size: int = 12) -> str:
    """A small inline SVG square in the series' fill."""
    return f'<svg class="swatch" width="{size}" height="{size}" aria-hidden="true"><rect class="{style.css}" x="0.75" y="0.75" width="{size - 1.5}" height="{size - 1.5}" rx="2"/></svg>'


def legend(series: list[SeriesStyle], y: float, left: float, width: float) -> tuple[str, float]:
    """Swatch and name per series, wrapping at `width`; returns the markup and the y below it."""
    parts = []
    x = left
    for style in series:
        span = 22 + text_width(style.name) + 14
        if x + span > width and x > left:
            x = left
            y += 18
        parts.append(
            f'<rect class="{style.css}" x="{x:.1f}" y="{y - 10}" width="13" height="13" rx="2"/>'
            f'<text class="label" x="{x + 19:.1f}" y="{y + 1}">{escape(style.name)}</text>'
        )
        x += span
    return "".join(parts), y


def axis(top: float, step: float, y0: float, y1: float, scale: Callable[[float], float], unit: str, left: float, right: float) -> str:
    """Vertical grid lines, tick labels and the unit caption."""
    parts = []
    for tick in ticks(top, step):
        x = scale(tick)
        parts.append(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{y0}" y2="{y1}"/>')
        parts.append(f'<text class="tick" x="{x:.1f}" y="{y1 + 14}" text-anchor="middle">{compact(tick)}</text>')
    parts.append(f'<text class="tick" x="{(left + right) / 2:.1f}" y="{y1 + 29}" text-anchor="middle">{escape(unit)}</text>')
    return "".join(parts)


def grouped_bars(
    title: str,
    categories: list[str],
    series: list[SeriesStyle],
    values: dict[tuple[str, str], Stat],
    unit: str,
    fmt: Callable[[float], str],
    width: int = WIDTH,
    show_legend: bool = True,
) -> str:
    """Horizontal bars per category and series on one zero-based axis, whiskers from low to high, dots per sample.

    The value of every bar is printed at its end; the margins are sized from the longest category and
    value label, so nothing is clipped.
    """
    labels = {key: fmt(stat.center) for key, stat in values.items()}
    left = max((text_width(category) for category in categories), default=0.0) + 14
    right = max((text_width(label) for label in labels.values()), default=30.0) + 14
    top, step = nice_scale(max((stat.high for stat in values.values()), default=0.0))
    plot_right = width - right

    def scale(value: float) -> float:
        return left + (plot_right - left) * max(0.0, value) / top

    legend_markup, legend_bottom = legend(series, 16, left, width) if show_legend else ("", 0.0)
    y0 = legend_bottom + TOP - 16 if show_legend else 12
    group_height = len(series) * (BAR + BAR_GAP) - BAR_GAP
    body = [legend_markup]
    y = y0
    for category in categories:
        body.append(f'<text class="label" x="{left - 8:.1f}" y="{y + group_height / 2 + 4:.1f}" text-anchor="end">{escape(category)}</text>')
        for style in series:
            stat = values.get((category, style.name))
            if stat is not None:
                x0, x1, mid = scale(0), scale(stat.center), y + BAR / 2
                spread = f" (range {fmt(stat.low)} to {fmt(stat.high)}, n={stat.n})" if stat.n > 1 else ""
                tip = f"{style.name}, {category}: {fmt(stat.center)}{spread}"
                body.append(
                    f"<g><title>{escape(tip)}</title>"
                    f'<rect class="{style.css} bar" x="{x0:.1f}" y="{y}" width="{max(1.5, x1 - x0):.1f}" height="{BAR}" rx="2"/>'
                )
                end = x1
                if stat.n > 1 and stat.high > stat.low:
                    lo, hi = scale(stat.low), scale(stat.high)
                    end = max(end, hi)
                    body.append(
                        f'<line class="whisker" x1="{lo:.1f}" x2="{hi:.1f}" y1="{mid}" y2="{mid}"/>'
                        f'<line class="whisker" x1="{lo:.1f}" x2="{lo:.1f}" y1="{mid - 4}" y2="{mid + 4}"/>'
                        f'<line class="whisker" x1="{hi:.1f}" x2="{hi:.1f}" y1="{mid - 4}" y2="{mid + 4}"/>'
                    )
                    body.extend(f'<circle class="point" cx="{scale(point):.1f}" cy="{mid}" r="1.8"/>' for point in stat.points)
                body.append(f'<text class="value" x="{end + 5:.1f}" y="{mid + 4}">{escape(labels[(category, style.name)])}</text></g>')
            y += BAR + BAR_GAP
        y += GROUP_GAP - BAR_GAP
    body.insert(1, axis(top, step, y0 - 6, y, scale, unit, left, plot_right))
    return figure(title, width, y + AXIS + 4, body)


def strip(
    title: str,
    rows: list[str],
    series: list[SeriesStyle],
    samples: dict[tuple[str, str], list[float]],
    unit: str,
    fmt: Callable[[float], str],
    width: int = WIDTH,
) -> str:
    """One lane per (row, series) with a dot per sample and a tick at the median, on one zero-based axis."""
    medians = {key: median(points) for key, points in samples.items() if points}
    left = max((text_width(row) for row in rows), default=40.0) + 14
    right = max((text_width(fmt(value)) for value in medians.values()), default=30.0) + 14
    top, step = nice_scale(max((max(points) for points in samples.values() if points), default=0.0))
    plot_right = width - right

    def scale(value: float) -> float:
        return left + (plot_right - left) * max(0.0, value) / top

    lane = 18
    legend_markup, legend_bottom = legend(series, 16, left, width)
    y0 = legend_bottom + TOP - 16
    group_height = len(series) * lane
    body = [legend_markup]
    y = y0
    for row in rows:
        body.append(f'<text class="label" x="{left - 8:.1f}" y="{y + group_height / 2 + 4:.1f}" text-anchor="end">{escape(row)}</text>')
        for style in series:
            points = samples.get((row, style.name), [])
            mid = y + lane / 2
            if points:
                ordered = sorted(points)
                center = medians[(row, style.name)]
                tip = f"{style.name}, {row}: median {fmt(center)}, min {fmt(ordered[0])}, max {fmt(ordered[-1])}, n={len(points)}"
                body.append(f"<g><title>{escape(tip)}</title>")
                for i, point in enumerate(points):
                    offset = ((i * 7) % 9 - 4) * 1.1
                    body.append(f'<rect class="{style.css} dot" x="{scale(point) - 3.5:.1f}" y="{mid + offset - 3.5:.1f}" width="7" height="7" rx="3.5"/>')
                body.append(
                    f'<line class="median" x1="{scale(center):.1f}" x2="{scale(center):.1f}" y1="{mid - 8}" y2="{mid + 8}"/>'
                    f'<text class="value" x="{scale(ordered[-1]) + 7:.1f}" y="{mid + 4}">{escape(fmt(center))}</text></g>'
                )
            y += lane
        y += GROUP_GAP
    body.insert(1, axis(top, step, y0 - 6, y, scale, unit, left, plot_right))
    return figure(title, width, y + AXIS + 4, body)


def median(points: list[float]) -> float:
    """Median of a non-empty list."""
    ordered = sorted(points)
    middle = len(ordered) // 2
    return ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2


def small_multiples(title: str, panels: list[tuple[str, dict[str, Stat]]], series: list[SeriesStyle], unit: str, fmt: Callable[[float], str]) -> str:
    """One small bar chart per panel, each on its own zero-based scale, under one legend."""
    keys = "".join(f'<span class="key">{swatch(style)} {escape(style.name)}</span>' for style in series)
    charts = []
    for name, values in panels:
        present = [style for style in series if style.name in values]
        chart = grouped_bars(name, [""], present, {("", style): stat for style, stat in values.items()}, unit, fmt, width=PANEL, show_legend=False)
        charts.append(chart)
    return f'<figure class="chart"><figcaption>{escape(title)}</figcaption><div class="keys">{keys}</div><div class="multiples">{"".join(charts)}</div></figure>'


def figure(title: str, width: int, height: float, body: list[str]) -> str:
    """Wrap chart elements in an accessible SVG with a caption."""
    return (
        f'<figure class="chart"><figcaption>{escape(title)}</figcaption>'
        f'<svg viewBox="0 0 {width} {height:.0f}" width="100%" style="min-width: {width * 3 // 4}px" role="img" aria-label="{escape(title)}">'
        + "".join(body)
        + "</svg></figure>"
    )


def switcher(name: str, panes: list[tuple[str, str]], selected: int) -> str:
    """Radio buttons that show one pane at a time, with no script; every pane is in the page for print and search."""
    controls = "".join(
        f'<input type="radio" name="{escape(name)}" id="{escape(name)}-{index}"{" checked" if index == selected else ""}>'
        f'<label for="{escape(name)}-{index}">{escape(label)}</label>'
        for index, (label, _) in enumerate(panes)
    )
    return f'<div class="switch">{controls}<div class="panes">' + "".join(f'<div class="pane">{html}</div>' for _, html in panes) + "</div></div>"


def tiles(items: list[Tile]) -> str:
    """A row of number tiles."""
    out = []
    for tile in items:
        rows = "".join(
            f'<div class="t-row">{swatch(value.style)}<span class="t-side">{escape(value.style.name)}</span><span class="t-value">{escape(value.text)}</span></div>'
            for value in tile.values
        )
        out.append(f'<div class="tile"><div class="t-title">{escape(tile.title)}</div>{rows}<div class="t-cmp">{escape(tile.comparison)}</div></div>')
    return '<div class="tiles">' + "".join(out) + "</div>"
