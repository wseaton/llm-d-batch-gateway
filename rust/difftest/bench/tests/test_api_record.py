from __future__ import annotations

import dataclasses
import tempfile
import unittest
from pathlib import Path

from gwbench.api import RunKey, RunResult
from gwbench.cluster_phases import recorded_run, write_record
from gwbench.plan import FULL, QUICK
from gwbench.stack import SideName


class RecordTest(unittest.TestCase):
    def test_round_trip(self) -> None:
        key = RunKey(side=SideName.RUST, op="file_content", concurrency=8, rep=2)
        result = RunResult(
            key=key,
            tenant="bench-rust-file_content-c8-r2-abcd",
            raw="raw/api/file_content-rust-c8-r2.json",
            requests=1234,
            window_s=20.0,
            throughput_rps=61.7,
            latency_ms={"p50": 1.5, "p99": 42.0},
            status_counts={"200": 1234},
            bucket_edges_ms=[1.0, 2.0],
            bucket_counts=[10, 20],
            resources={"cpu_cores": 0.07, "memory_max_usage_bytes": 12345, "pods": ["a", "b"]},
        )
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "raw" / "api").mkdir(parents=True)
            cases = [
                ("same plan", FULL, result),
                ("other plan", QUICK, None),
                ("other key", FULL, None),
            ]
            write_record(out, FULL, result)
            for name, plan, expected in cases:
                with self.subTest(name=name):
                    lookup = dataclasses.replace(key, rep=0) if name == "other key" else key
                    self.assertEqual(recorded_run(out, lookup, plan), expected)


if __name__ == "__main__":
    unittest.main()
