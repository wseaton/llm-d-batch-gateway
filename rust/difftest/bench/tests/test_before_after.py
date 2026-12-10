"""An earlier cluster run stopped mid api phase still feeds the before and after chart from its per-run records."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from report.cluster import before_run, recorded_api_summary
from report.doc import Details, Document, J, Raw, Table
from report.sections import before_after

IMAGE = "quay.io/example/batch-gateway-rs@sha256:e377cefe0123456789abcdef"


def record(side: str, op: str, concurrency: int, rep: int, rps: float | None, p99: float, error: str | None = None) -> dict[str, Any]:
    return {
        "plan": {"op": op, "concurrency": concurrency},
        "result": {
            "key": {"side": side, "op": op, "concurrency": concurrency, "rep": rep},
            "error": error,
            "requests": 0 if rps is None else int(rps * 10),
            "throughput_rps": rps,
            "latency_ms": {"p50": p99 / 2, "p99": p99},
        },
    }


def write_run(root: Path, records: list[dict[str, Any]], summary: list[dict[str, Any]] | None = None) -> Path:
    raw = root / "raw" / "api"
    raw.mkdir(parents=True)
    for item in records:
        key = item["result"]["key"]
        (raw / f"{key['op']}-{key['side']}-c{key['concurrency']}-r{key['rep']}.result.json").write_text(json.dumps(item))
    results: dict[str, Any] = {"run": {"id": "20261210T112040Z"}, "environment": {"images": {"rust": IMAGE}}}
    if summary is not None:
        results["api"] = {"summary": summary}
    path = root / "results.json"
    path.write_text(json.dumps(results))
    return path


RECORDS = [
    record("rust", "upload_small", 8, 0, 1600.0, 20.0),
    record("rust", "upload_small", 8, 1, 1700.0, 30.0),
    record("rust", "upload_small", 8, 2, 1650.0, 25.0),
    record("go", "upload_small", 8, 0, 3000.0, 10.0),
    record("rust", "batch_create", 8, 0, 6600.0, 4.0),
    record("rust", "batch_create", 8, 1, None, 0.0, error="connection refused"),
]


class RecordedApiSummary(unittest.TestCase):
    def test_groups_by_op_concurrency_and_side_and_skips_failed_runs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            write_run(Path(tmp), RECORDS)
            rows = {(r["op"].text(), int(r["concurrency"].num0()), r["side"].text()): r for r in map(J, recorded_api_summary(Path(tmp) / "raw" / "api"))}
        self.assertEqual(set(rows), {("upload_small", 8, "rust"), ("upload_small", 8, "go"), ("batch_create", 8, "rust")})
        upload = rows[("upload_small", 8, "rust")]
        self.assertEqual(upload["reps"].num(), 3)
        self.assertEqual(upload["throughput_rps"]["median"].num(), 1650.0)
        self.assertEqual(upload["throughput_rps"]["min"].num(), 1600.0)
        self.assertEqual(upload["throughput_rps"]["max"].num(), 1700.0)
        self.assertEqual(upload["latency_ms"]["p99"]["median"].num(), 25.0)
        self.assertEqual(rows[("batch_create", 8, "rust")]["reps"].num(), 1)

    def test_empty_directory_gives_no_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(recorded_api_summary(Path(tmp)), [])


class BeforeRun(unittest.TestCase):
    def test_rebuilds_a_missing_summary_and_labels_with_run_and_digest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            results, label = before_run(write_run(Path(tmp), RECORDS))
        self.assertEqual(label, "run 20261210T112040Z, image e377cefe")
        self.assertEqual(len(results["api"]["summary"].arr()), 3)

    def test_keeps_a_summary_that_is_present(self) -> None:
        summary = [{"op": "file_list", "concurrency": 1, "side": "rust", "throughput_rps": {"median": 1.0}}]
        with tempfile.TemporaryDirectory() as tmp:
            results, _ = before_run(write_run(Path(tmp), RECORDS, summary))
        self.assertEqual([r["op"].text() for r in results["api"]["summary"].arr()], ["file_list"])


class BeforeAfterSection(unittest.TestCase):
    def test_charts_rust_only_and_tabulates_the_ratio(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            before, label = before_run(write_run(Path(tmp), RECORDS))
        after = J({"api": {"summary": [{"op": "upload_small", "concurrency": 8, "side": "rust", "throughput_rps": {"median": 3300.0, "min": 3200.0, "max": 3400.0, "n": 3}}]}})
        doc = Document("t")
        before_after(doc, before, after, label)
        charts = "".join(b.html for b in doc.blocks if isinstance(b, Raw))
        self.assertIn("Rust before", charts)
        self.assertIn("Rust after", charts)
        self.assertNotIn("3,000", charts, "Go rows must not reach the chart")
        tables = [t for b in doc.blocks if isinstance(b, Details) for t in b.blocks if isinstance(t, Table)]
        self.assertEqual(len(tables), 1)
        rows = {(r[0], r[1]): r[2:] for r in tables[0].rows}
        self.assertEqual(rows[("File upload, 4 KiB", "c=8")], ["1,650", "3,300", "2.00x"])
        self.assertEqual(rows[("Batch create", "c=8")], ["6,600", "n/a", "n/a"])

    def test_adds_nothing_without_rust_rows(self) -> None:
        doc = Document("t")
        empty = J({"api": {"summary": []}})
        before_after(doc, empty, empty, "run x")
        self.assertEqual(doc.blocks, [])


if __name__ == "__main__":
    unittest.main()
