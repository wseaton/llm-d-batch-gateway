"""References in the conclusions file resolve to table-formatted values or fail the build."""

from __future__ import annotations

import unittest

from gwbench.common import summarize
from report.conclusions import ConclusionsError, substitute
from report.doc import J

LOCAL = J(
    {
        "size": {
            "go": {"image_compressed_bytes": 57_250_000},
            "rust": {"image_compressed_bytes": 23_170_000},
            "registry": {"rust": {"pull_bytes_all_roles": 25_801_700}},
        },
        "startup": {"results": {"rust": {"warm": {"ready_ms": summarize([32.0, 33.0, 34.0])}}}},
        "api": {
            "idle_memory": {"rust": {"roles": {"api": summarize([4_583_420.0])}}},
            "summary": [
                {"op": "file_list", "concurrency": 16, "side": "go", "throughput_rps": summarize([12877.0])},
                {
                    "op": "file_list",
                    "concurrency": 16,
                    "side": "rust",
                    "throughput_rps": summarize([7993.0]),
                    "resources": {"cpu_cores": summarize([1.09041])},
                },
            ]
        },
        "batch": {"summary": [{"lines": 1000, "side": "rust", "wall_s": summarize([1.5])}]},
    }
)
ROOTS = {"local": LOCAL, "cluster": J(None)}


class Substitute(unittest.TestCase):
    """substitute() on real results.json shapes."""

    def test_formats_follow_the_unit_of_the_key(self) -> None:
        cases = {
            "{{local.size.rust.image_compressed_bytes}}": "22.1 MiB",
            "{{local.startup.results.rust.warm.ready_ms}}": "33.0 ms",
            "{{local.api.summary[op=file_list,concurrency=16,side=rust].throughput_rps}}": "7,993",
            "{{local.batch.summary[lines=1000,side=rust].wall_s}}": "1.50 s",
            "{{ ratio(local.size.go.image_compressed_bytes, local.size.rust.image_compressed_bytes) }}": "0.40x",
            "{{local.api.summary[op=file_list,concurrency=16,side=go].throughput_rps | int}}": "12,877",
            "{{local.api.summary[op=file_list,concurrency=16,side=rust].resources.cpu_cores}}": "1.09",
            "{{local.size.registry.rust.pull_bytes_all_roles}}": "24.6 MiB",
            "{{local.api.idle_memory.rust.roles.api}}": "4.4 MiB",
        }
        for reference, expected in cases.items():
            with self.subTest(reference=reference):
                self.assertEqual(substitute(f"a {reference} b", ROOTS), f"a {expected} b")

    def test_text_without_references_is_unchanged(self) -> None:
        text = "## Heading\n\nSee [API load](#api) and `code`.\n"
        self.assertEqual(substitute(text, ROOTS), text)

    def test_unresolved_references_fail_with_every_one_listed(self) -> None:
        bad = [
            "{{local.size.rust.missing_bytes}}",
            "{{cluster.size.registry.go.pull_bytes_all_roles}}",
            "{{elsewhere.size}}",
            "{{local.api.summary[op=file_list].throughput_rps}}",
            "{{local.size.rust.image_compressed_bytes | furlongs}}",
            "{{local.size.rust}}",
        ]
        with self.assertRaises(ConclusionsError) as caught:
            substitute(" ".join(bad), ROOTS)
        message = str(caught.exception)
        for reference in bad:
            with self.subTest(reference=reference):
                self.assertIn(reference.strip("{}").split("|")[0].strip(), message)


if __name__ == "__main__":
    unittest.main()
