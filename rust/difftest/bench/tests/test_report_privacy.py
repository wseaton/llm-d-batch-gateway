"""The rendered report never carries the cluster's internal name or absolute local paths."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from gwbench.common import INTERNAL_CLUSTER_NAME, REPO_DIR, summarize
from report.__main__ import main

CONTEXT = f"coreweave-{INTERNAL_CLUSTER_NAME}"


def cluster_results(home: Path) -> dict[str, object]:
    """A k8s results.json whose run-time strings carry the internal name and local paths."""
    node = {
        "instance_type": "cd-hp-a96-genoa",
        "cpu_model": "AMD_EPYC_9274F_24-Core_Processor",
        "cpu_capacity": "96",
        "memory_capacity": "791115332Ki",
        "kernel": f"6.8.12-{INTERNAL_CLUSTER_NAME.upper()}",
        "container_runtime": "containerd://2.1.4",
    }
    resources = {"requests": {"cpu": "2", "memory": "1Gi"}, "limits": {"cpu": "2", "memory": "1Gi"}}
    limits = {side: {role: {"replicas": 2, "resources": resources} for role in ("api", "worker", "gc")} for side in ("go", "rust")}
    return {
        "schema_version": 1,
        "run": {"id": "test", "target": "k8s", "mode": "quick", "phases": ["startup"], "context": CONTEXT, "plan": {"mode": "quick"}},
        "environment": {
            "target": "k8s",
            "caveat": f"Shared cluster {CONTEXT}.",
            "context": CONTEXT,
            "namespace": "bench",
            "kubernetes_version": "v1.35.11",
            "nodes": {"g80d16c": node},
            "placement": {"gateway": "g80d16c", "loadgen": "gff1776", "deps": {"bench-postgres": "g12241a"}},
            "images": {
                "go": {},
                "go_release": {"tag": "v1.1.0", "commit": "aa4af7c33d99", "chart": "charts/batch-gateway at v1.1.0"},
                "rust": "quay.io/example/batch-gateway-rs@sha256:00",
                "rust_chart": str(REPO_DIR / "rust" / "deploy" / "chart" / "batch-gateway"),
            },
            "source": {"git_commit": "0123456789abcdef"},
            "resource_method": f"Read from {home}/.kube/config for {CONTEXT.upper()}.",
        },
        "limits": limits,
        "asymmetries": [{"topic": "Context", "detail": f"kubectl --context {CONTEXT}"}],
        "startup": {
            "method": "m",
            "results": {
                side: {
                    mode: {"health_ms": summarize([10.0, 12.0]), "ready_ms": summarize([11.0, 13.0])} for mode in ("cold", "warm")
                }
                | {"rollout": {"started_to_ready_s": summarize([1.0]), "created_to_ready_s": summarize([2.0])}}
                for side in ("go", "rust")
            },
            "samples": [
                {"side": side, "mode": mode, "rep": 0, "health_ms": 10.0, "ready_ms": 11.0} for side in ("go", "rust") for mode in ("cold", "warm")
            ],
        },
    }


class ReportPrivacy(unittest.TestCase):
    """Render a cluster report from strings that must not survive."""

    def test_rendered_report_has_no_internal_name_or_local_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            results = root / "results.json"
            results.write_text(json.dumps(cluster_results(Path.home())))
            html, md = root / "report.html", root / "report.md"
            missing = root / "missing"
            conclusions = root / "conclusions.md"
            conclusions.write_text(f"## What the evidence supports\n\nOn {CONTEXT}: {{{{cluster.startup.results.rust.warm.ready_ms}}}}.\n")
            code = main(
                [str(results), "--html", str(html), "--md", str(md), "--difftest", str(missing), "--allowlist", str(missing),
                 "--metrics-doc", str(missing), "--e2e", str(missing), "--conclusions", str(conclusions)]
            )
            self.assertEqual(code, 0)
            for path in (html, md):
                text = path.read_text()
                self.assertNotIn(INTERNAL_CLUSTER_NAME, text.lower(), path.name)
                self.assertNotIn(str(Path.home()), text, path.name)
                self.assertNotIn(str(REPO_DIR), text, path.name)
                self.assertNotIn(tmp, text, path.name)
                self.assertIn("coreweave", text, path.name)
            self.assertIn("11.0 ms", md.read_text())
            self.assertTrue(html.read_text().startswith("<!DOCTYPE html>"))
            self.assertNotIn("<script", html.read_text())

    def test_unresolved_conclusion_fails_the_build(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            results = root / "results.json"
            results.write_text(json.dumps(cluster_results(Path.home())))
            conclusions = root / "conclusions.md"
            conclusions.write_text("## What the evidence supports\n\n{{cluster.api.summary}}\n")
            html = root / "report.html"
            code = main([str(results), "--html", str(html), "--md", str(root / "report.md"), "--conclusions", str(conclusions)])
            self.assertEqual(code, 1)
            self.assertFalse(html.exists())


if __name__ == "__main__":
    unittest.main()
