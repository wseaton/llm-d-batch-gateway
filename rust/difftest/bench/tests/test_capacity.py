from __future__ import annotations

import unittest
from typing import Any

from gwbench.cluster import Capacity, is_bench_pod, quantity, requests_of


class QuantityTest(unittest.TestCase):
    def test_units(self) -> None:
        cases = [
            ("500m", 0.5),
            ("2", 2.0),
            ("1.5", 1.5),
            ("1Gi", 1024.0**3),
            ("256Mi", 256 * 1024.0**2),
            ("1000Ki", 1000 * 1024.0),
            ("1G", 1e9),
            ("12345", 12345.0),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertAlmostEqual(quantity(text), expected)


class RequestsOfTest(unittest.TestCase):
    def test_pod_requests(self) -> None:
        cases: list[tuple[str, dict[str, Any], Capacity]] = [
            (
                "containers summed",
                {"containers": [{"resources": {"requests": {"cpu": "2", "memory": "1Gi"}}}, {"resources": {"requests": {"cpu": "500m"}}}]},
                Capacity(cpu=2.5, memory=1024.0**3, pods=1),
            ),
            (
                "native sidecar adds to containers",
                {
                    "containers": [{"resources": {"requests": {"cpu": "2", "memory": "1Gi"}}}],
                    "initContainers": [{"restartPolicy": "Always", "resources": {"requests": {"cpu": "1", "memory": "128Mi"}}}],
                },
                Capacity(cpu=3.0, memory=1024.0**3 + 128 * 1024.0**2, pods=1),
            ),
            (
                "plain init container counts only when larger",
                {
                    "containers": [{"resources": {"requests": {"cpu": "1", "memory": "1Gi"}}}],
                    "initContainers": [{"resources": {"requests": {"cpu": "4", "memory": "512Mi"}}}],
                },
                Capacity(cpu=4.0, memory=1024.0**3, pods=1),
            ),
            ("no requests", {"containers": [{}]}, Capacity(cpu=0.0, memory=0.0, pods=1)),
            (
                "gpus counted",
                {"containers": [{"resources": {"requests": {"cpu": "16", "memory": "96Gi", "nvidia.com/gpu": "2"}}}]},
                Capacity(cpu=16.0, memory=96 * 1024.0**3, pods=1, gpus=2),
            ),
        ]
        for name, spec, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(requests_of(spec), expected)

    def test_capacity_sum(self) -> None:
        total = Capacity(cpu=1.0, memory=2.0, pods=1) + Capacity(cpu=0.5, memory=1.0, pods=2)
        self.assertEqual(total, Capacity(cpu=1.5, memory=3.0, pods=3))
        self.assertEqual(Capacity(cpu=17.0, memory=10 * 1024.0**3, pods=10).describe(), "17.0 CPU, 10.0 GiB, 10 pods")


class IsBenchPodTest(unittest.TestCase):
    def test_labels(self) -> None:
        cases = [
            ("part-of label", {"app.kubernetes.io/part-of": "batch-gateway-bench"}, True),
            ("go release", {"app.kubernetes.io/instance": "bench-go"}, True),
            ("rust release", {"app.kubernetes.io/instance": "bench-rs"}, True),
            ("e2e release", {"app.kubernetes.io/instance": "batch-gateway"}, False),
            ("unlabeled", {}, False),
        ]
        for name, labels, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(is_bench_pod({"metadata": {"labels": labels}}), expected)


if __name__ == "__main__":
    unittest.main()
