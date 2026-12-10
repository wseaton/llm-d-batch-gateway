from __future__ import annotations

import unittest
from typing import Any

from report.cluster import real_model_origin, vllm_placement, with_real_model
from report.conclusions import resolve
from report.doc import J


def run(run_id: str, image: str, gateway: str, loadgen: str, real_model: dict[str, Any] | None) -> dict[str, Any]:
    value: dict[str, Any] = {
        "run": {"id": run_id, "started_at": f"{run_id}-start"},
        "environment": {"images": {"rust": image}, "placement": {"gateway": gateway, "loadgen": loadgen}},
        "api": {"summary": []},
    }
    if real_model is not None:
        value["real_model"] = real_model
    return value


MEASURED = {
    "vllm_nodes": ["old-lg"],
    "summary": [{"side": "rust", "lines": 200, "wall_s": {"median": 41.5}}, {"side": "go", "lines": 200, "wall_s": {"median": 42.0}}],
}


class WithRealModelTest(unittest.TestCase):
    def test_with_real_model(self) -> None:
        cases = [
            {
                "name": "taken from the source when the run has none",
                "results": run("new", "rs@new", "new-gw", "new-lg", None),
                "source": run("old", "rs@old", "old-gw", "old-lg", MEASURED),
                "wall": "41.5",
                "origin": "measured in cluster run old (started old-start) with Rust image rs@old",
                "placement": "the load generator node",
            },
            {
                "name": "the run's own measurement wins",
                "results": run("new", "rs@new", "new-gw", "old-lg", MEASURED),
                "source": run("old", "rs@old", "x", "y", {**MEASURED, "summary": []}),
                "wall": "41.5",
                "origin": "",
                "placement": "the load generator node",
            },
        ]
        for case in cases:
            with self.subTest(case["name"]):
                merged = with_real_model(J(case["results"]), J(case["source"]))
                self.assertEqual(merged["run"]["id"].text(), "new")
                self.assertEqual(merged["environment"]["images"]["rust"].text(), "rs@new")
                self.assertIn(case["wall"], resolve({"cluster": merged}, "cluster.real_model.summary[side=rust,lines=200].wall_s"))
                origin = real_model_origin(merged)
                if case["origin"]:
                    self.assertIn(case["origin"], origin)
                else:
                    self.assertEqual(origin, "")
                self.assertIn(case["placement"], vllm_placement(merged))

    def test_source_without_measurement(self) -> None:
        results = J(run("new", "rs@new", "gw", "lg", None))
        merged = with_real_model(results, J(run("old", "rs@old", "gw", "lg", None)))
        self.assertFalse(merged["real_model"].present)
        self.assertEqual(real_model_origin(merged), "")


if __name__ == "__main__":
    unittest.main()
