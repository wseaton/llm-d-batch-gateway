"""Api phase overrides on the command line."""

from __future__ import annotations

import contextlib
import io
import unittest

from gwbench.__main__ import parse_args, plan_for
from gwbench.plan import FULL, OPS, QUICK


class PlanOverrideTest(unittest.TestCase):
    def test_without_overrides_the_named_plan_is_unchanged(self) -> None:
        self.assertEqual(plan_for(parse_args(["api"])), FULL)
        self.assertEqual(plan_for(parse_args(["api", "--quick"])), QUICK)
        self.assertEqual(FULL.ops, OPS)

    def test_overrides_replace_only_their_fields(self) -> None:
        plan = plan_for(
            parse_args(
                [
                    "api", "--quick", "--ops", "upload_small,batch_create", "--concurrency", "1,16",
                    "--warmup", "2", "--duration", "15", "--reps", "3",
                ]
            )
        )
        self.assertEqual(plan.ops, ("upload_small", "batch_create"))
        self.assertEqual(plan.api_concurrency, (1, 16))
        self.assertEqual((plan.api_warmup_s, plan.api_duration_s, plan.api_reps), (2, 15, 3))
        self.assertEqual(plan.batch_sizes, QUICK.batch_sizes)
        self.assertEqual(plan.api_runs(), 2 * 3 * 2 * 2)
        self.assertEqual(plan.to_json()["ops"], ["upload_small", "batch_create"])

    def test_invalid_values_are_rejected(self) -> None:
        for argv in (
            ["api", "--ops", "upload_small,nope"],
            ["api", "--ops", ","],
            ["api", "--concurrency", "0"],
            ["api", "--concurrency", "a"],
        ):
            with self.subTest(argv=argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parse_args(argv)


if __name__ == "__main__":
    unittest.main()
