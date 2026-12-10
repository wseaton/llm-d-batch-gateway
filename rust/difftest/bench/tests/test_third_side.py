"""The Rust `compat: go` side: its stack, cluster release, asymmetries, aggregation and report columns."""

from __future__ import annotations

import difflib
import json
import unittest

from gwbench import asymmetries
from gwbench.batch import BatchRun, aggregate
from gwbench.cluster import BENCH_RELEASES, K8S_DIR, SECRETS
from gwbench.cluster import SIDES as CLUSTER_SIDES
from gwbench.common import BENCH_DIR, DIFFTEST_DIR, CommandError, summarize
from gwbench.env import CONFIG_PAIRS
from gwbench.stack import IMAGE_SIDES, PORTS, SIDES, Role, SideName, rotated
from report.conclusions import substitute
from report.doc import Block, Details, Document, J, Table
from report.sections import asymmetries_table, at_a_glance


class Order(unittest.TestCase):
    """rotated() gives every side first position in turn."""

    def test_two_sides_alternate_as_before(self) -> None:
        self.assertEqual(rotated(["go", "rust"], 0), ["go", "rust"])
        self.assertEqual(rotated(["go", "rust"], 1), ["rust", "go"])
        self.assertEqual(rotated(["go", "rust"], 2), ["go", "rust"])

    def test_three_sides_each_lead_once_per_cycle(self) -> None:
        sides = ["go", "rust", "rust_go"]
        firsts = [rotated(sides, turn)[0] for turn in range(3)]
        self.assertEqual(sorted(firsts), sorted(sides))
        for turn in range(6):
            self.assertEqual(sorted(rotated(sides, turn)), sorted(sides))

    def test_empty(self) -> None:
        self.assertEqual(rotated([], 3), [])


class LocalStack(unittest.TestCase):
    """The compose side of rust_go has its own services, ports, database, bucket and queues."""

    def test_sides_share_nothing_but_the_rust_image(self) -> None:
        self.assertEqual(IMAGE_SIDES, (SideName.GO, SideName.RUST))
        self.assertEqual(list(SIDES), [SideName.GO, SideName.RUST, SideName.RUST_GO])
        for field in ("database", "bucket", "api_url", "health_url", "worker_ready_url", "migrate"):
            values = [getattr(side, field) for side in SIDES.values() if getattr(side, field) is not None]
            self.assertEqual(len(values), len(set(values)), field)
        services = [service for side in SIDES.values() for service in side.services.values()]
        self.assertEqual(len(services), len(set(services)))
        self.assertEqual(len(PORTS.values()), len(set(PORTS.values())))
        self.assertEqual(SIDES[SideName.RUST_GO].image, SIDES[SideName.RUST].image)

    def test_configs_differ_from_rust_only_in_compat_and_its_own_resources(self) -> None:
        side = SIDES[SideName.RUST_GO]
        for role in Role:
            rust = (BENCH_DIR / "config" / "rust" / f"{role}.yaml").read_text().splitlines()
            rust_go = (BENCH_DIR / "config" / "rust-go" / f"{role}.yaml").read_text().splitlines()
            changed = {line for line in difflib.unified_diff(rust, rust_go, lineterm="", n=0) if line[:1] in "+-" and line[:3] not in ("+++", "---")}
            self.assertEqual(
                changed,
                {
                    "+compat: go",
                    "+",
                    "-  url: postgres://difftest@postgres:5432/rust_gateway",
                    f"+  url: postgres://difftest@postgres:5432/{side.database}",
                    "-    bucket: rust-gateway",
                    f"+    bucket: {side.bucket}",
                    "-gc:",
                    "-  interval: 3600",
                    "-",
                    "-  claim_interval_ms: 500",
                    "+  max_concurrent_batches: 4",
                    "+  claim_interval_ms: 2000",
                    "-        queue: difftest:rust:requests",
                    "+        queue: difftest:rust-go:requests",
                    "-    result_queue: difftest:rust:results",
                    "+    result_queue: difftest:rust-go:results",
                },
                role,
            )
            self.assertIn(f"roles: [{role}]", rust_go)
        pairs = {bench for _, bench in CONFIG_PAIRS}
        self.assertTrue({f"config/rust-go/{role}.yaml" for role in Role} <= pairs)

    def test_compose_transport_and_init_create_what_the_side_uses(self) -> None:
        side = SIDES[SideName.RUST_GO]
        compose = (DIFFTEST_DIR / "compose.bench.yaml").read_text()
        for service in [*side.services.values(), side.migrate]:
            self.assertIn(f"\n  {service}:\n", compose)
        self.assertIn(f"for bucket in go-gateway rust-gateway {side.bucket}; do", compose)
        for port in ("BENCH_RUST_GO_PORT", "BENCH_RUST_GO_OBS_PORT", "BENCH_RUST_GO_WORKER_OBS_PORT"):
            self.assertIn(f"${{{port}:-{PORTS[port]}}}", compose)
        self.assertIn(f"CREATE DATABASE {side.database};", (BENCH_DIR / "config" / "postgres-init.sql").read_text())
        queues = {queue["queue_name"] for queue in json.loads((BENCH_DIR / "config" / "llm-d-async" / "transport.json").read_text())["queues"]}
        self.assertIn("difftest:rust-go:requests", queues)


class ClusterRelease(unittest.TestCase):
    """The rust_go release layers rust-go.yaml on the Rust values and gets its own secret, database, bucket and queues."""

    def test_release_resources_exist(self) -> None:
        side = CLUSTER_SIDES[SideName.RUST_GO]
        self.assertEqual(side.chart_values, (K8S_DIR / "values" / "rust.yaml", K8S_DIR / "values" / "rust-go.yaml"))
        self.assertIn(side.release, BENCH_RELEASES)
        self.assertIn(side.secret, SECRETS)
        values = (K8S_DIR / "values" / "rust-go.yaml").read_text()
        self.assertIn("\ncompat: go\n", values)
        self.assertEqual(values.count(f"secretName: {side.secret},"), 3)
        self.assertIn(f"bucket: {side.bucket}\n", values)
        deps = (K8S_DIR / "manifests" / "deps.yaml").read_text()
        self.assertIn(f"CREATE DATABASE {side.database} OWNER bench;", deps)
        self.assertIn(f"for bucket in bench-go bench-rs {side.bucket}; do", deps)
        queues = {queue["queue_name"] for queue in json.loads((K8S_DIR / "llm-d-async-transport.json").read_text())["queues"]}
        for suffix in ("vcr", "vllm"):
            self.assertIn(f"{side.queue_prefix}.{suffix}", queues)
            self.assertIn(f"queue: {side.queue_prefix}.{suffix}", values)
        for field in ("release", "database", "bucket", "secret", "api_service", "queue_prefix"):
            names = [getattr(s, field) for s in CLUSTER_SIDES.values()]
            self.assertEqual(len(names), len(set(names)), field)

    def test_only_image_sides_have_a_startup_database(self) -> None:
        for name, side in CLUSTER_SIDES.items():
            if name in IMAGE_SIDES:
                self.assertTrue(side.startup_db())
            else:
                with self.assertRaises(CommandError):
                    side.startup_db()


class Asymmetries(unittest.TestCase):
    """Entries that compat: go removes name rust_go, and only those."""

    def test_removed_entries(self) -> None:
        for items, expected in (
            (asymmetries.as_json(), {"Tenant quota", "Batch notifications", "Leases", "Request headers"}),
            (asymmetries.cluster_as_json(), {"Claim wake-ups", "Tenant quota", "Leases", "Request headers"}),
        ):
            removed = {str(item["topic"]) for item in items if isinstance(item, dict) and "removed_for" in item}
            self.assertEqual(removed, expected)
            for item in items:
                assert isinstance(item, dict)
                self.assertIn(item.get("removed_for", ["rust_go"]), (["rust_go"],))
            self.assertEqual(json.loads(json.dumps(items)), items)


def run(side: SideName, lines: int) -> BatchRun:
    """A valid run of `lines` lines in 2 s."""
    return BatchRun(side=side, lines=lines, rep=0, tenant="t", status="completed", wall_s=2.0, output_lines=lines)


class Aggregate(unittest.TestCase):
    """Batch summaries have rows for the sides that ran."""

    def test_three_sides(self) -> None:
        rows = aggregate([run(side, lines) for side in SideName for lines in (10, 100)])
        self.assertEqual([(row["lines"], row["side"]) for row in rows if isinstance(row, dict)], [(lines, side.value) for lines in (10, 100) for side in SideName])

    def test_image_sides_only(self) -> None:
        rows = aggregate([run(side, 10) for side in IMAGE_SIDES])
        self.assertEqual([row["side"] for row in rows if isinstance(row, dict)], ["go", "rust"])


def results(sides: tuple[str, ...]) -> J:
    """A results.json with one API and one batch summary row per side, and one removed asymmetry."""
    return J(
        {
            "api": {
                "summary": [
                    {"op": "file_list", "concurrency": 16, "side": side, "throughput_rps": summarize([1000.0 * (index + 1)])}
                    for index, side in enumerate(sides)
                ]
            },
            "batch": {
                "summary": [{"lines": 100, "side": side, "lines_per_s": summarize([50.0 * (index + 1)])} for index, side in enumerate(sides)]
            },
            "asymmetries": [
                {"topic": "Topology", "detail": "same"},
                *([{"topic": "Tenant quota", "detail": "lock", "removed_for": ["rust_go"]}] if "rust_go" in sides else []),
            ],
        }
    )


def tables(doc: Document) -> list[Table]:
    """The tables of `doc`, including those collapsed under a Details block."""
    found: list[Table] = []

    def walk(blocks: list[Block]) -> None:
        for block in blocks:
            if isinstance(block, Table):
                found.append(block)
            elif isinstance(block, Details):
                walk(block.blocks)

    walk(doc.blocks)
    return found


class Report(unittest.TestCase):
    """The third column appears only when the run measured rust_go; two-side reports are unchanged."""

    def test_two_sides(self) -> None:
        doc = Document("t")
        at_a_glance(doc, results(("go", "rust")))
        doc.add(asymmetries_table(results(("go", "rust"))))
        glance, asym = tables(doc)
        self.assertEqual(glance.headers, ["Measure", "Go", "Rust", "Rust / Go"])
        self.assertEqual(glance.rows[0], ["File list, req/s at concurrency 16", "1,000", "2,000", "2.00x"])
        self.assertEqual(asym.headers, ["Topic", "Difference"])

    def test_three_sides(self) -> None:
        doc = Document("t")
        at_a_glance(doc, results(("go", "rust", "rust_go")))
        doc.add(asymmetries_table(results(("go", "rust", "rust_go"))))
        glance, asym = tables(doc)
        self.assertEqual(glance.headers, ["Measure", "Go", "Rust", "Rust / Go", "Rust (compat: go)", "Rust (compat: go) / Go"])
        self.assertEqual(glance.rows[0], ["File list, req/s at concurrency 16", "1,000", "2,000", "2.00x", "3,000", "3.00x"])
        self.assertEqual(glance.rows[1], ["Batch of 100 lines, lines/s end to end (median)", "50.0", "100", "2.00x", "150", "3.00x"])
        self.assertEqual(asym.headers, ["Topic", "Difference", "Removed for"])
        self.assertEqual([row[2] for row in asym.rows], ["none", "Rust (compat: go)"])

    def test_conclusions_reference_the_new_key(self) -> None:
        roots = {"local": results(("go", "rust", "rust_go")), "cluster": J(None)}
        self.assertEqual(substitute("{{local.batch.summary[lines=100,side=rust_go].lines_per_s}}", roots), "150")
        self.assertEqual(substitute("{{local.batch.summary[lines=100,side=rust].lines_per_s}}", roots), "100")


if __name__ == "__main__":
    unittest.main()
