import unittest

from getter.stats import COUNTER_NAMES, Stats

SCHEMA_KEYS = {
    "requests", "hits", "stale", "misses", "coalesced", "bypass",
    "breaker_rejects", "upstream_fetches", "upstream_errors",
    "prefetches", "prefetch_hits", "invalidations",
    "cache_entries", "cache_bytes", "breaker_state",
    "hit_ratio", "uptime_s", "recent",
}


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestStats(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.wall = FakeClock(start=1700000000.0)
        self.stats = Stats(clock=self.clock, wall_clock=self.wall)

    def test_snapshot_has_exact_schema_keys(self):
        snap = self.stats.snapshot(cache_entries=3, cache_bytes=128,
                                   breaker_state="open")
        self.assertEqual(set(snap.keys()), SCHEMA_KEYS)
        self.assertEqual(snap["cache_entries"], 3)
        self.assertEqual(snap["cache_bytes"], 128)
        self.assertEqual(snap["breaker_state"], "open")
        self.assertEqual(snap["recent"], [])

    def test_all_contract_counters_present_and_zero(self):
        snap = self.stats.snapshot()
        for name in COUNTER_NAMES:
            self.assertEqual(snap[name], 0, name)
        self.assertEqual(set(COUNTER_NAMES), SCHEMA_KEYS - {
            "cache_entries", "cache_bytes", "breaker_state",
            "hit_ratio", "uptime_s", "recent"})

    def test_increment_and_attribute_access(self):
        self.stats.increment("upstream_fetches")
        self.stats.increment("upstream_fetches", 4)
        self.assertEqual(self.stats.upstream_fetches, 5)
        self.assertEqual(self.stats.counter("upstream_fetches"), 5)
        self.assertEqual(self.stats.snapshot()["upstream_fetches"], 5)

    def test_unknown_counter_rejected(self):
        with self.assertRaises(KeyError):
            self.stats.increment("hit")  # typo must not invent a counter
        with self.assertRaises(KeyError):
            self.stats.counter("nope")

    def test_hit_ratio(self):
        self.assertEqual(self.stats.hit_ratio, 0.0)  # no requests yet
        for _ in range(3):
            self.stats.record_request("/a", "HIT", 1.0)
        self.stats.record_request("/b", "MISS", 50.0)
        self.assertAlmostEqual(self.stats.hit_ratio, 0.75)
        self.assertAlmostEqual(self.stats.snapshot()["hit_ratio"], 0.75)

    def test_record_request_counts_outcomes(self):
        for outcome in ("HIT", "STALE", "MISS", "COALESCED", "BYPASS",
                        "BREAKER"):
            self.stats.record_request("/x", outcome, 1.0)
        snap = self.stats.snapshot()
        self.assertEqual(snap["requests"], 6)
        self.assertEqual(snap["hits"], 1)
        self.assertEqual(snap["stale"], 1)
        self.assertEqual(snap["misses"], 1)
        self.assertEqual(snap["coalesced"], 1)
        self.assertEqual(snap["bypass"], 1)
        self.assertEqual(snap["breaker_rejects"], 1)

    def test_record_event_shape_and_no_counter_side_effect(self):
        event = self.stats.record_event("/product/1", "HIT", 2.5)
        self.assertEqual(event, {"ts": 1700000000.0, "path": "/product/1",
                                 "outcome": "HIT", "latency_ms": 2.5})
        self.assertEqual(self.stats.requests, 0)
        self.assertEqual(self.stats.snapshot()["recent"], [event])

    def test_outcome_normalised_and_validated(self):
        event = self.stats.record_event("/a", "hit", 1.0)
        self.assertEqual(event["outcome"], "HIT")
        with self.assertRaises(ValueError):
            self.stats.record_event("/a", "ERROR", 1.0)

    def test_recent_capped_at_50(self):
        for i in range(75):
            self.stats.record_event("/p%d" % i, "MISS", 1.0)
        recent = self.stats.snapshot()["recent"]
        self.assertEqual(len(recent), 50)
        self.assertEqual(recent[0]["path"], "/p25")   # oldest kept
        self.assertEqual(recent[-1]["path"], "/p74")  # newest last

    def test_uptime_uses_monotonic_clock(self):
        self.clock.advance(12.5)
        self.assertAlmostEqual(self.stats.snapshot()["uptime_s"], 12.5)

    def test_snapshot_recent_is_a_copy(self):
        self.stats.record_event("/a", "HIT", 1.0)
        snap = self.stats.snapshot()
        snap["recent"][0]["path"] = "/mutated"
        snap["recent"].append({"ts": 0, "path": "/x",
                                "outcome": "HIT", "latency_ms": 0})
        fresh = self.stats.snapshot()
        self.assertEqual(len(fresh["recent"]), 1)
        self.assertEqual(fresh["recent"][0]["path"], "/a")

    def test_invalid_breaker_state_rejected(self):
        with self.assertRaises(ValueError):
            self.stats.snapshot(breaker_state="tripped")

    def test_reset(self):
        self.stats.record_request("/a", "HIT", 1.0)
        self.clock.advance(5)
        self.stats.reset()
        snap = self.stats.snapshot()
        self.assertEqual(snap["requests"], 0)
        self.assertEqual(snap["recent"], [])
        self.assertEqual(snap["uptime_s"], 0.0)


if __name__ == "__main__":
    unittest.main()
