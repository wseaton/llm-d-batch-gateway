from __future__ import annotations

import contextlib
import io
import tempfile
import unittest
from pathlib import Path

from gwbench.common import INTERNAL_CLUSTER_NAME, log, write_json
from gwbench.kube import announce


class ScrubTest(unittest.TestCase):
    def test_written_and_printed_text(self) -> None:
        context = f"coreweave-{INTERNAL_CLUSTER_NAME}"
        argv = ["kubectl", "--context", context, "get", "pods"]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "results.json"
            write_json(path, {"aborted": f"exit 1: {' '.join(argv)}", context: [context.upper()]})
            written = path.read_text()
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            log(f"stopped: {' '.join(argv)}")
            announce(argv, f"apply to {context}")
        cases = [("results.json", written), ("log and announce", stderr.getvalue())]
        for name, text in cases:
            with self.subTest(name=name):
                self.assertNotIn(INTERNAL_CLUSTER_NAME, text.lower())
                self.assertIn("coreweave", text.lower())


if __name__ == "__main__":
    unittest.main()
