from __future__ import annotations

import unittest

from gwbench.common import NOT_SENT


class NotSentTest(unittest.TestCase):
    def test_classification(self) -> None:
        cases = [
            ("tls handshake", 'Get "https://api.example/api/v1/pods": net/http: TLS handshake timeout', True),
            ("unreachable", "Unable to connect to the server: dial tcp 10.0.0.1:443: i/o timeout", True),
            ("refused", "dial tcp 10.0.0.1:443: connect: connection refused", True),
            ("dns", "dial tcp: lookup api.example on 1.1.1.1:53: no such host", True),
            ("not found", 'Error from server (NotFound): pods "x" not found', False),
            ("invalid", 'The Pod "x" is invalid: spec.containers[0].lifecycle.preStop.sleep: Invalid value: 5', False),
            ("exec exit", "command terminated with exit code 1", False),
            ("mid-stream", "error: unexpected EOF", False),
        ]
        for name, stderr, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(bool(NOT_SENT.search(stderr)), expected)


if __name__ == "__main__":
    unittest.main()
