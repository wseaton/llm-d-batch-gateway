from __future__ import annotations

import unittest
from typing import Any

from report.cluster import tenant_note
from report.doc import J


def results(readings: list[dict[str, Any]], gateway_gpu: str | None) -> J:
    return J(
        {
            "environment": {
                "placement": {"gateway": "gw", "loadgen": "lg"},
                "nodes": {
                    "gw": {"gpu_class": gateway_gpu, "gpus_allocatable": 8 if gateway_gpu else 0, "cpu_model": "cpu-x"},
                    "lg": {"gpu_class": None, "gpus_allocatable": 0, "cpu_model": "cpu-y"},
                },
            },
            "tenants": readings,
        }
    )


def reading(at: str, gw: tuple[float, int, int], lg: tuple[float, int, int]) -> dict[str, Any]:
    def node(values: tuple[float, int, int]) -> dict[str, Any]:
        return {"cpu_requested": values[0], "gpus_requested": values[1], "pods": values[2]}

    return {"phase": "api", "at": at, "nodes": {"gw": node(gw), "lg": node(lg)}}


class TenantNoteTest(unittest.TestCase):
    def test_note(self) -> None:
        cases = [
            ("no readings", [], "H200", []),
            (
                "gpu gateway node with a range",
                [reading("2026-01-01T00:00:00+00:00", (17.4, 0, 42), (24.1, 2, 39)), reading("2026-01-01T01:00:00+00:00", (30.0, 8, 50), (24.1, 2, 39))],
                "H200",
                [
                    "The gateway node is a GPU-class node (H200); the gateways ran on its CPUs (cpu-x) and requested no GPU.",
                    "Across 2 readings from 2026-01-01T00:00 to 2026-01-01T01:00 UTC",
                    "other pods on the gateway node (gw) numbered 42 to 50 and requested 17.4 to 30.0 CPUs and 0 to 8 of its 8 H200 GPUs",
                    "other pods on the load generator node (lg) numbered 39 and requested 24.1 CPUs.",
                ],
            ),
            (
                "cpu gateway node",
                [reading("2026-01-01T00:00:00+00:00", (5.0, 0, 10), (6.0, 0, 11))],
                None,
                ["other pods on the gateway node (gw) numbered 10 and requested 5.0 CPUs;"],
            ),
        ]
        for name, readings, gpu, expected in cases:
            with self.subTest(name=name):
                note = tenant_note(results(readings, gpu))
                if not expected:
                    self.assertEqual(note, "")
                for fragment in expected:
                    self.assertIn(fragment, note)
                if gpu is None:
                    self.assertNotIn("GPU", note)


if __name__ == "__main__":
    unittest.main()
