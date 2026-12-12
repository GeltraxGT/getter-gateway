import unittest

from getter.cache import GetterCache, parse_cache_control


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestFreshness(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.cache = GetterCache(base_ttl=30, min_ttl=2, max_ttl=600,
                                 clock=self.clock)
        self.cache.put("GET /a?", 200, {}, b"hello")

    def test_missing_key(self):
        entry, freshness = self.cache.get("GET /nope?")
        self.assertIsNone(entry)
        self.assertIsNone(freshness)

    def test_fresh_within_ttl(self):
        self.clock.advance(29.999)
        entry, freshness = self.cache.get("GET /a?")
        self.assertEqual(freshness, "fresh")
        self.assertEqual(entry.body, b"hello")

    def test_stale_at_ttl_boundary(self):
        # age == TTL is stale, not fresh (contract: age < TTL is HIT).
        self.clock.advance(30)
        _, freshness = self.cache.get("GET /a?")
        self.assertEqual(freshness, "stale")

    def test_stale_through_swr_window(self):
        # SWR window == TTL, so stale until age 60.
        self.clock.advance(59.999)
        _, freshness = self.cache.get("GET /a?")
        self.assertEqual(freshness, "stale")

    def test_expired_at_ttl_plus_swr(self):
        self.clock.advance(60)
        entry, freshness = self.cache.get("GET /a?")
        self.assertEqual(freshness, "expired")
        # Expired entry is still returned: breaker path may serve it.
        self.assertIsNotNone(entry)
        self.assertFalse(self.cache.is_fresh("GET /a?"))

    def test_is_fresh(self):
        self.assertTrue(self.cache.is_fresh("GET /a?"))
        self.assertFalse(self.cache.is_fresh("GET /missing?"))


class TestCacheControl(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.cache = GetterCache(clock=self.clock)

    def test_parse_directives(self):
        parsed = parse_cache_control({"Cache-Control": "public, max-age=120"})
        self.assertEqual(parsed["max_age"], 120)
        self.assertFalse(parsed["no_store"])
        self.assertFalse(parsed["private"])

    def test_parse_case_insensitive(self):
        parsed = parse_cache_control({"cache-control": "No-Store"})
        self.assertTrue(parsed["no_store"])
        parsed = parse_cache_control("PRIVATE, MAX-AGE=5")
        self.assertTrue(parsed["private"])
        self.assertEqual(parsed["max_age"], 5)

    def test_parse_malformed_max_age_ignored(self):
        self.assertIsNone(parse_cache_control("max-age=abc")["max_age"])
        self.assertIsNone(parse_cache_control("max-age=-5")["max_age"])
        self.assertIsNone(parse_cache_control(None)["max_age"])
        self.assertIsNone(parse_cache_control({})["max_age"])

    def test_no_store_not_cached(self):
        result = self.cache.put("k", 200, {"Cache-Control": "no-store"}, b"x")
        self.assertIsNone(result)
        self.assertNotIn("k", self.cache)

    def test_private_not_cached(self):
        result = self.cache.put(
            "k", 200, {"Cache-Control": "private, max-age=60"}, b"x")
        self.assertIsNone(result)
        self.assertNotIn("k", self.cache)

    def test_no_store_drops_existing_entry(self):
        self.cache.put("k", 200, {}, b"old")
        self.cache.put("k", 200, {"Cache-Control": "no-store"}, b"new")
        self.assertNotIn("k", self.cache)

    def test_max_age_seeds_ttl(self):
        entry = self.cache.put(
            "k", 200, {"Cache-Control": "max-age=10"}, b"x")
        self.assertEqual(entry.ttl, 10)
        self.clock.advance(10)
        self.assertEqual(self.cache.get("k")[1], "stale")
        self.clock.advance(10)
        self.assertEqual(self.cache.get("k")[1], "expired")

    def test_max_age_capped_at_max_ttl(self):
        entry = self.cache.put(
            "k", 200, {"Cache-Control": "max-age=99999"}, b"x")
        self.assertEqual(entry.ttl, 600)

    def test_max_age_zero_immediately_expired(self):
        entry = self.cache.put(
            "k", 200, {"Cache-Control": "max-age=0"}, b"x")
        self.assertEqual(entry.ttl, 0)
        self.assertEqual(self.cache.get("k")[1], "expired")

    def test_only_200_cached(self):
        for status in (201, 301, 404, 500):
            self.assertIsNone(self.cache.put("k%d" % status, status, {}, b"x"))
        self.assertEqual(len(self.cache), 0)

    def test_explicit_ttl_wins_over_max_age(self):
        entry = self.cache.put(
            "k", 200, {"Cache-Control": "max-age=10"}, b"x", ttl=45)
        self.assertEqual(entry.ttl, 45)


class TestAdaptiveTtl(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.cache = GetterCache(base_ttl=30, min_ttl=2, max_ttl=600,
                                 clock=self.clock)

    def test_grows_when_unchanged(self):
        self.cache.put("k", 200, {}, b"x")
        self.assertEqual(self.cache.note_revalidation("k", changed=False), 45)
        self.assertEqual(self.cache.peek("k").ttl, 45)

    def test_shrinks_when_changed(self):
        self.cache.put("k", 200, {}, b"x")
        self.assertEqual(self.cache.note_revalidation("k", changed=True), 15)

    def test_growth_capped_at_max_ttl(self):
        self.cache.put("k", 200, {}, b"x", ttl=500)
        self.assertEqual(self.cache.note_revalidation("k", changed=False), 600)
        self.assertEqual(self.cache.note_revalidation("k", changed=False), 600)

    def test_shrink_floored_at_min_ttl(self):
        self.cache.put("k", 200, {}, b"x", ttl=3)
        self.assertEqual(self.cache.note_revalidation("k", changed=True), 2)
        self.assertEqual(self.cache.note_revalidation("k", changed=True), 2)

    def test_adapted_ttl_survives_reststore(self):
        # Revalidation flow: note first, then store the fetched body.
        self.cache.put("k", 200, {}, b"v1")
        self.cache.note_revalidation("k", changed=False)  # 30 -> 45
        entry = self.cache.put("k", 200, {}, b"v1")
        self.assertEqual(entry.ttl, 45)

    def test_note_without_entry_uses_base(self):
        self.assertEqual(
            self.cache.note_revalidation("new", changed=False), 45)
        entry = self.cache.put("new", 200, {}, b"x")
        self.assertEqual(entry.ttl, 45)


class TestCacheBookkeeping(unittest.TestCase):
    def setUp(self):
        self.cache = GetterCache(clock=FakeClock())

    def test_invalidate_returns_bool(self):
        self.cache.put("k", 200, {}, b"x")
        self.assertTrue(self.cache.invalidate("k"))
        self.assertFalse(self.cache.invalidate("k"))
        self.assertNotIn("k", self.cache)

    def test_entries_and_bytes(self):
        self.cache.put("a", 200, {}, b"12345")
        self.cache.put("b", 200, {}, b"123")
        self.assertEqual(self.cache.entries, 2)
        self.assertEqual(len(self.cache), 2)
        self.assertEqual(self.cache.total_bytes, 8)
        self.cache.invalidate("a")
        self.assertEqual(self.cache.total_bytes, 3)

    def test_version_increments_on_reststore(self):
        first = self.cache.put("k", 200, {}, b"v1")
        second = self.cache.put("k", 200, {}, b"v2")
        self.assertEqual(first.version, 1)
        self.assertEqual(second.version, 2)

    def test_prefetched_flag(self):
        entry = self.cache.put("k", 200, {}, b"x", prefetched=True)
        self.assertTrue(entry.prefetched)
        entry = self.cache.put("j", 200, {}, b"x")
        self.assertFalse(entry.prefetched)

    def test_headers_copied_not_aliased(self):
        headers = {"X-Test": "1"}
        entry = self.cache.put("k", 200, headers, b"x")
        headers["X-Test"] = "mutated"
        self.assertEqual(entry.headers["X-Test"], "1")

    def test_invalid_config_rejected(self):
        with self.assertRaises(ValueError):
            GetterCache(base_ttl=0)
        with self.assertRaises(ValueError):
            GetterCache(min_ttl=10, max_ttl=5)


if __name__ == "__main__":
    unittest.main()
