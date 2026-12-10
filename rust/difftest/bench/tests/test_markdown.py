"""Inline Markdown in embedded docs and the conclusions file."""

from __future__ import annotations

import unittest

from report.markdown import inline


class Inline(unittest.TestCase):
    def test_renders_code_bold_and_links(self) -> None:
        cases = {
            "plain <b> & text": "plain &lt;b&gt; &amp; text",
            "`a < b`": "<code>a &lt; b</code>",
            "**bold** text": "<strong>bold</strong> text",
            "**`compat: go`** turns off": "<strong><code>compat: go</code></strong> turns off",
            "**Batch `create` path** here": "<strong>Batch <code>create</code> path</strong> here",
            "[`#api`](#api)": '<a href="#api"><code>#api</code></a>',
            "`**not bold**`": "<code>**not bold**</code>",
            "`[not](link)`": "<code>[not](link)</code>",
            "two `a` and `b`": "two <code>a</code> and <code>b</code>",
            "stray \x000\x00 slot": "stray 0 slot",
        }
        for source, expected in cases.items():
            with self.subTest(source=source):
                self.assertEqual(inline(source), expected)


if __name__ == "__main__":
    unittest.main()
