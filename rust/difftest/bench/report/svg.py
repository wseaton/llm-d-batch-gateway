"""Inline SVG charts: grouped horizontal bars with spread, and strip plots of samples."""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass, field
from html import escape

WIDTH = 680
LEFT = 120
RIGHT = 96
TOP = 34
BAR = 13
BAR_GAP = 2
GROUP_GAP = 12
AXIS = 30


@dataclass(frozen=True)
class SeriesStyle:
    """One series: display name and CSS class carrying its color."""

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


def legend(series: list[SeriesStyle], y: float, left: int) -> str:
    """Swatch and name per series, left to right."""
    parts = []
    x = left
    for style in series:
        parts.append(
            f'<rect class="{style.css}" x="{x}" y="{y - 9}" width="12" height="12" rx="3"/>'
            f'<text class="label" x="{x + 17}" y="{y + 1}">{escape(style.name)}</text>'
        )
        x += 30 + 8 * len(style.name)
    return "".join(parts)


def axis(top: float, step: float, y0: float, y1: float, scale: Callable[[float], float], unit: str, width: int, left: int) -> str:
    """Vertical grid lines, tick labels and the unit caption."""
    parts = []
    for tick in ticks(top, step):
        x = scale(tick)
        parts.append(f'<line class="grid" x1="{x:.1f}" x2="{x:.1f}" y1="{y0}" y2="{y1}"/>')
        parts.append(f'<text class="tick" x="{x:.1f}" y="{y1 + 14}" text-anchor="middle">{compact(tick)}</text>')
    parts.append(f'<text class="tick" x="{left + (width - left - RIGHT) / 2:.1f}" y="{y1 + 28}" text-anchor="middle">{escape(unit)}</text>')
    return "".join(parts)


def grouped_bars(
    title: str,
    categories: list[str],
    series: list[SeriesStyle],
    values: dict[tuple[str, str], Stat],
    unit: str,
    fmt: Callable[[float], str],
    width: int = WIDTH,
    left: int = LEFT,
) -> str:
    """Horizontal bars per category and series on one zero-based axis, whiskers from low to high, dots per sample."""
    top, step = nice_scale(max((stat.high for stat in values.values()), default=0.0))
    plot_width = width - left - RIGHT

    def scale(value: float) -> float:
        return left + plot_width * max(0.0, value) / top

    group_height = len(series) * (BAR + BAR_GAP) - BAR_GAP
    height = TOP + len(categories) * (group_height + GROUP_GAP) + AXIS + 12
    body = [legend(series, 16, left)]
    y = TOP
    for category in categories:
        body.append(
            f'<text class="label" x="{left - 8}" y="{y + group_height / 2 + 4:.1f}" text-anchor="end">{escape(category)}</text>'
        )
        for style in series:
            stat = values.get((category, style.name))
            if stat is not None:
                x0 = scale(0)
                x1 = scale(stat.center)
                mid = y + BAR / 2
                tip = f"{style.name}, {category}: {fmt(stat.center)} (range {fmt(stat.low)} to {fmt(stat.high)}, n={stat.n})"
                body.append(
                    f'<g><title>{escape(tip)}</title>'
                    f'<rect class="{style.css}" x="{x0:.1f}" y="{y}" width="{max(1.0, x1 - x0):.1f}" height="{BAR}" rx="3"/>'
                )
                if stat.n > 1:
                    lo = scale(stat.low)
                    hi = scale(stat.high)
                    body.append(
                        f'<line class="whisker" x1="{lo:.1f}" x2="{hi:.1f}" y1="{mid}" y2="{mid}"/>'
                        f'<line class="whisker" x1="{lo:.1f}" x2="{lo:.1f}" y1="{mid - 4}" y2="{mid + 4}"/>'
                        f'<line class="whisker" x1="{hi:.1f}" x2="{hi:.1f}" y1="{mid - 4}" y2="{mid + 4}"/>'
                    )
                    for point in stat.points:
                        body.append(f'<circle class="point" cx="{scale(point):.1f}" cy="{mid}" r="2"/>')
                label_x = max(x1, scale(stat.high)) + 5
                suffix = f" n={stat.n}" if stat.n > 1 else ""
                body.append(f'<text class="value" x="{label_x:.1f}" y="{mid + 4}">{escape(fmt(stat.center))}{suffix}</text></g>')
            y += BAR + BAR_GAP
        y += GROUP_GAP - BAR_GAP
    body.insert(1, axis(top, step, TOP - 6, y, scale, unit, width, left))
    return figure(title, width, height, body)


def strip(
    title: str,
    rows: list[str],
    series: list[SeriesStyle],
    samples: dict[tuple[str, str], list[float]],
    unit: str,
    fmt: Callable[[float], str],
) -> str:
    """One row per (row, series) with a dot per sample and a tick at the median, on one zero-based axis."""
    top, step = nice_scale(max((max(points) for points in samples.values() if points), default=0.0))
    plot_width = WIDTH - LEFT - RIGHT

    def scale(value: float) -> float:
        return LEFT + plot_width * max(0.0, value) / top

    lane = 18
    group_height = len(series) * lane
    height = TOP + len(rows) * (group_height + GROUP_GAP) + AXIS + 12
    body = [legend(series, 16, LEFT)]
    y = TOP
    for row in rows:
        body.append(
            f'<text class="label" x="{LEFT - 8}" y="{y + group_height / 2 + 4:.1f}" text-anchor="end">{escape(row)}</text>'
        )
        for style in series:
            points = samples.get((row, style.name), [])
            mid = y + lane / 2
            if points:
                ordered = sorted(points)
                median = ordered[len(ordered) // 2] if len(ordered) % 2 else (ordered[len(ordered) // 2 - 1] + ordered[len(ordered) // 2]) / 2
                tip = f"{style.name}, {row}: median {fmt(median)}, min {fmt(ordered[0])}, max {fmt(ordered[-1])}, n={len(points)}"
                body.append(f"<g><title>{escape(tip)}</title>")
                for i, point in enumerate(points):
                    offset = ((i * 7) % 9 - 4) * 1.2
                    body.append(f'<circle class="{style.css} dot" cx="{scale(point):.1f}" cy="{mid + offset:.1f}" r="3"/>')
                body.append(
                    f'<line class="median" x1="{scale(median):.1f}" x2="{scale(median):.1f}" y1="{mid - 8}" y2="{mid + 8}"/>'
                    f'<text class="value" x="{scale(ordered[-1]) + 6:.1f}" y="{mid + 4}">{escape(fmt(median))} n={len(points)}</text></g>'
                )
            y += lane
        y += GROUP_GAP
    body.insert(1, axis(top, step, TOP - 6, y, scale, unit, WIDTH, LEFT))
    return figure(title, WIDTH, height, body)


def figure(title: str, width: int, height: float, body: list[str]) -> str:
    """Wrap chart elements in an accessible SVG with a caption."""
    return (
        f'<figure class="chart"><figcaption>{escape(title)}</figcaption>'
        f'<svg viewBox="0 0 {width} {height:.0f}" width="100%" role="img" aria-label="{escape(title)}">'
        + "".join(body)
        + "</svg></figure>"
    )
