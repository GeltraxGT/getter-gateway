"""Web dashboard contract tests (slice C).

The dashboard must consume exactly the binding stats schema from
CONTRACT.md, label demo data as simulated, load with a skeleton
(never blank), and reference no external resources.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"

STATS_KEYS = [
    "requests", "hits", "stale", "misses", "coalesced", "bypass",
    "breaker_rejects", "upstream_fetches", "upstream_errors",
    "prefetches", "prefetch_hits", "invalidations", "cache_entries",
    "cache_bytes", "breaker_state", "hit_ratio", "uptime_s", "recent",
]


class WebFilesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = (WEB / "index.html").read_text(encoding="utf-8")
        cls.css = (WEB / "gateway.css").read_text(encoding="utf-8")
        cls.js = (WEB / "gateway.js").read_text(encoding="utf-8")

    def test_files_exist(self):
        for name in ("index.html", "gateway.css", "gateway.js"):
            self.assertTrue((WEB / name).is_file(), name)

    def test_html_links_local_assets_only(self):
        self.assertIn('href="gateway.css"', self.html)
        self.assertIn('src="gateway.js"', self.html)

    def test_no_external_urls_anywhere(self):
        for label, text in (("html", self.html), ("css", self.css),
                            ("js", self.js)):
            self.assertNotIn("http://", text, label)
            self.assertNotIn("https://", text, label)
            self.assertIsNone(
                re.search(r'(?:src|href)\s*=\s*["\']//', text), label)
            self.assertNotIn("@import", text, label)
            self.assertNotIn("url(", text, label)

    def test_honest_header_present(self):
        self.assertIn(
            "Single-node demo — in-memory cache; "
            "demo data simulated where labelled.", self.html)

    def test_demo_mode_clearly_labelled(self):
        self.assertIn("Demo mode — simulated data", self.js)
        self.assertIn("simulated", self.html.lower())

    def test_loading_skeleton_in_initial_html(self):
        # Skeleton placeholders ship in the HTML itself, so the page is
        # never blank before JS runs or the first fetch resolves.
        self.assertIn("skeleton", self.html)
        self.assertIn("Connecting", self.html)

    def test_all_stats_schema_keys_referenced_in_js(self):
        for key in STATS_KEYS:
            self.assertIn(key, self.js, f"stats key {key!r} not used in gateway.js")

    def test_recent_event_fields_referenced(self):
        for field in ("ts", "path", "outcome", "latency_ms"):
            self.assertIn(f"event.{field}", self.js)

    def test_live_polling_same_origin_every_second(self):
        self.assertIn("/__getter/stats", self.js)
        self.assertIn("POLL_MS = 1000", self.js)
        self.assertIn("fetch(", self.js)

    def test_breaker_states_handled(self):
        for state in ("closed", "open", "half_open"):
            self.assertIn(state, self.js)

    def test_burst_visualisation_present(self):
        self.assertIn('id="burst-button"', self.html)
        self.assertIn("100 identical requests", self.html)
        self.assertIn("99", self.js)  # coalesced count in the burst

    def test_accessibility_hooks(self):
        self.assertIn("prefers-reduced-motion", self.css)
        self.assertIn("prefers-reduced-motion", self.js)
        self.assertIn("aria-live", self.html)
        self.assertIn(":focus-visible", self.css)
        # Outcomes are labelled with text, not colour alone.
        for label in ("Hits", "Stale", "Misses", "Coalesced", "Bypass"):
            self.assertIn(label, self.js)


class SpecContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = (ROOT / "SPEC.md").read_text(encoding="utf-8")

    def test_spec_exists_with_binding_field_names(self):
        for field in ("type", "node_id", "epoch", "seq", "key", "version"):
            self.assertIn(f"`{field}`", self.spec)

    def test_spec_message_types(self):
        for msg in ("INV", "ACK", "HELLO", "PING", "PONG"):
            self.assertIn(msg, self.spec)

    def test_spec_honest_status_and_security(self):
        self.assertIn("transport is specified", self.spec)
        self.assertIn("in-process only", self.spec)
        self.assertIn("no authentication", self.spec)


if __name__ == "__main__":
    unittest.main()
