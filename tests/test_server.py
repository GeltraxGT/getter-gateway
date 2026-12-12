"""Real-socket tests for getter/server.py + getter/upstream.py.

Slice A core modules are injected as tests/fakes.py doubles implementing
the assumed contract interfaces, so this suite passes standalone.
"""

import asyncio
import json
import unittest

from getter.server import GatewayServer
from getter.upstream import DemoUpstream
from tests.fakes import FakeBreaker, FakeCache, FakeClock, FakePredictor, FakeStats


async def http_request(port, method, path, headers=None, body=b""):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    lines = [f"{method} {path} HTTP/1.1", "Host: 127.0.0.1"]
    for name, value in (headers or {}).items():
        lines.append(f"{name}: {value}")
    if body or method in ("POST", "PUT", "PATCH"):
        lines.append(f"Content-Length: {len(body)}")
    lines.append("Connection: close")
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode())
    if body:
        writer.write(body)
    await writer.drain()
    raw = await asyncio.wait_for(reader.read(), timeout=10)
    writer.close()
    await writer.wait_closed()
    head, _, resp_body = raw.partition(b"\r\n\r\n")
    head_lines = head.decode("iso-8859-1").split("\r\n")
    status = int(head_lines[0].split(" ", 2)[1])
    resp_headers = {}
    for line in head_lines[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            resp_headers[name.strip().lower()] = value.strip()
    return status, resp_headers, resp_body


def outcome(headers):
    return headers.get("x-getter-cache")


class GatewayFixture(unittest.IsolatedAsyncioTestCase):
    base_ttl = 30.0
    min_ttl = 0.05
    failure_threshold = 5
    prefetch_enabled = False
    upstream_timeout = 5.0

    async def asyncSetUp(self):
        self.clock = FakeClock()
        self.upstream = await DemoUpstream("127.0.0.1", 0).start()
        self.cache = FakeCache(
            base_ttl=self.base_ttl, min_ttl=self.min_ttl,
            max_ttl=600.0, clock=self.clock,
        )
        self.breaker = FakeBreaker(
            failure_threshold=self.failure_threshold,
            cooldown_s=10.0, clock=self.clock,
        )
        self.predictor = FakePredictor()
        self.fake_stats = FakeStats()
        self.gateway = GatewayServer(
            self.upstream.url,
            "127.0.0.1",
            0,
            cache=self.cache,
            breaker=self.breaker,
            predictor=self.predictor,
            stats=self.fake_stats,
            base_ttl=self.base_ttl,
            min_ttl=self.min_ttl,
            prefetch_enabled=self.prefetch_enabled,
            upstream_timeout=self.upstream_timeout,
            clock=self.clock,
        )
        await self.gateway.start()
        self.port = self.gateway.port

    async def asyncTearDown(self):
        await self.gateway.stop()
        await self.upstream.stop()

    async def get(self, path, headers=None):
        return await http_request(self.port, "GET", path, headers)

    async def upstream_stats(self):
        _, _, body = await http_request(
            self.upstream.port, "GET", "/__upstream/stats"
        )
        return json.loads(body)


class TestCoalescingAndCache(GatewayFixture):
    async def test_100_concurrent_identical_one_upstream_fetch(self):
        results = await asyncio.gather(*[
            self.get("/slow?ms=250") for _ in range(100)
        ])
        outcomes = [outcome(h) for _, h, _ in results]
        self.assertTrue(all(s == 200 for s, _, _ in results))
        self.assertEqual(outcomes.count("MISS"), 1)
        self.assertEqual(outcomes.count("COALESCED"), 99)
        stats = await self.upstream_stats()
        self.assertEqual(stats["hits"]["/slow"], 1)
        snap = self.gateway.stats_snapshot()
        self.assertEqual(snap["coalesced"], 99)
        self.assertEqual(snap["upstream_fetches"], 1)

    async def test_second_request_is_hit(self):
        s1, h1, b1 = await self.get("/count")
        s2, h2, b2 = await self.get("/count")
        self.assertEqual((s1, outcome(h1)), (200, "MISS"))
        self.assertEqual((s2, outcome(h2)), (200, "HIT"))
        self.assertEqual(json.loads(b1), {"count": 1})
        self.assertEqual(b1, b2)
        stats = await self.upstream_stats()
        self.assertEqual(stats["hits"]["/count"], 1)

    async def test_query_is_part_of_key(self):
        await self.get("/item/1?x=1")
        _, h, _ = await self.get("/item/1?x=2")
        self.assertEqual(outcome(h), "MISS")
        _, h, _ = await self.get("/item/1?x=1")
        self.assertEqual(outcome(h), "HIT")

    async def test_no_store_and_private_not_cached(self):
        for path in ("/thing?no_store=1", "/other?private=1"):
            _, h1, _ = await self.get(path)
            _, h2, _ = await self.get(path)
            self.assertEqual(outcome(h1), "MISS")
            self.assertEqual(outcome(h2), "MISS")

    async def test_only_200_cached(self):
        await http_request(self.upstream.port, "POST", "/flaky?fail=1")
        s1, h1, _ = await self.get("/flaky")
        s2, h2, _ = await self.get("/flaky")
        self.assertEqual(s1, 500)
        self.assertEqual(outcome(h1), "MISS")
        self.assertEqual(s2, 200)
        self.assertEqual(outcome(h2), "MISS")  # 500 was not cached

    async def test_max_age_seeds_ttl(self):
        await self.get("/thing?max_age=5")
        entry = self.cache.get("GET /thing?max_age=5")
        self.assertIsNotNone(entry)
        self.assertEqual(entry.ttl, 5.0)


class TestStaleWhileRevalidate(GatewayFixture):
    base_ttl = 0.2

    async def test_stale_served_then_revalidation_updates(self):
        _, h1, b1 = await self.get("/count")
        self.assertEqual(outcome(h1), "MISS")
        self.assertEqual(json.loads(b1), {"count": 1})

        self.clock.advance(0.3)  # past TTL, inside SWR window (= TTL)
        _, h2, b2 = await self.get("/count")
        self.assertEqual(outcome(h2), "STALE")
        self.assertEqual(json.loads(b2), {"count": 1})  # stale body served

        await self.gateway.wait_idle()
        _, h3, b3 = await self.get("/count")
        self.assertEqual(outcome(h3), "HIT")
        self.assertEqual(json.loads(b3), {"count": 2})  # revalidated
        stats = await self.upstream_stats()
        self.assertEqual(stats["hits"]["/count"], 2)  # exactly one revalidation

    async def test_expired_past_swr_is_foreground_miss(self):
        await self.get("/count")
        self.clock.advance(10)  # way past TTL + SWR
        _, h, b = await self.get("/count")
        self.assertEqual(outcome(h), "MISS")
        self.assertEqual(json.loads(b), {"count": 2})


class TestBypassAndInvalidation(GatewayFixture):
    async def test_post_bypass_and_invalidates(self):
        _, _, b1 = await self.get("/item/7")
        self.assertEqual(json.loads(b1)["value"], "item-7")
        _, h, _ = await self.get("/item/7")
        self.assertEqual(outcome(h), "HIT")

        status, h, _ = await http_request(
            self.port, "POST", "/item/7",
            {"Content-Type": "application/json"},
            json.dumps({"value": "new"}).encode(),
        )
        self.assertEqual(status, 200)
        self.assertEqual(outcome(h), "BYPASS")

        _, h, b2 = await self.get("/item/7")
        self.assertEqual(outcome(h), "MISS")
        self.assertEqual(json.loads(b2)["value"], "new")
        self.assertEqual(self.gateway.stats_snapshot()["invalidations"], 1)

    async def test_failed_post_does_not_invalidate(self):
        await self.get("/item/8")
        status, h, _ = await http_request(
            self.port, "POST", "/item/8",
            {"X-Demo-Status": "500"}, b'{"value": "nope"}',
        )
        self.assertEqual(status, 500)
        self.assertEqual(outcome(h), "BYPASS")
        _, h, body = await self.get("/item/8")
        self.assertEqual(outcome(h), "HIT")
        self.assertEqual(json.loads(body)["value"], "item-8")


class TestBreaker(GatewayFixture):
    failure_threshold = 3
    base_ttl = 0.2

    async def _open_breaker(self):
        await http_request(self.upstream.port, "POST", "/flaky?fail=10")
        for _ in range(3):
            status, _, _ = await self.get("/flaky")
            self.assertEqual(status, 500)
        self.assertEqual(self.breaker.state, "open")

    async def test_breaker_open_503_without_upstream_hit(self):
        await self._open_breaker()
        before = (await self.upstream_stats())["hits"]["/flaky"]
        status, h, body = await self.get("/never-seen")
        self.assertEqual(status, 503)
        self.assertEqual(outcome(h), "BREAKER")
        after = (await self.upstream_stats())["hits"].get("/never-seen", 0)
        self.assertEqual(after, 0)
        self.assertEqual(before, 4)  # 1 arm POST + 3 failing GETs
        snap = self.gateway.stats_snapshot()
        self.assertEqual(snap["breaker_rejects"], 1)
        self.assertEqual(snap["breaker_state"], "open")

    async def test_breaker_open_serves_stale(self):
        await self.get("/item/9")  # cache it
        self.clock.advance(10)  # expire well past SWR
        await self._open_breaker()
        status, h, body = await self.get("/item/9")
        self.assertEqual(status, 200)
        self.assertEqual(outcome(h), "STALE")
        self.assertEqual(json.loads(body)["value"], "item-9")

    async def test_half_open_probe_success_closes(self):
        await self._open_breaker()
        await http_request(self.upstream.port, "POST", "/flaky?fail=0")
        self.clock.advance(11)  # past cooldown -> half_open
        self.assertEqual(self.breaker.state, "half_open")
        status, h, _ = await self.get("/flaky")
        self.assertEqual(status, 200)
        self.assertEqual(outcome(h), "MISS")
        self.assertEqual(self.breaker.state, "closed")


class TestUpstreamFailure(GatewayFixture):
    upstream_timeout = 0.1

    async def test_timeout_502_coalesced_waiters_share_outcome(self):
        results = await asyncio.gather(*[
            self.get("/slow?ms=600") for _ in range(10)
        ])
        self.assertTrue(all(s == 502 for s, _, _ in results))
        outcomes = [outcome(h) for _, h, _ in results]
        self.assertEqual(outcomes.count("MISS"), 1)
        self.assertEqual(outcomes.count("COALESCED"), 9)
        snap = self.gateway.stats_snapshot()
        self.assertEqual(snap["upstream_fetches"], 1)
        self.assertEqual(snap["upstream_errors"], 1)
        self.assertEqual(snap["cache_entries"], 0)  # nothing cached
        self.assertEqual(self.breaker.failures, 1)


class TestConnectError(unittest.IsolatedAsyncioTestCase):
    async def test_connect_error_502_nothing_cached(self):
        clock = FakeClock()
        breaker = FakeBreaker(clock=clock)
        gateway = GatewayServer(
            "http://127.0.0.1:1", "127.0.0.1", 0,
            cache=FakeCache(clock=clock), breaker=breaker,
            predictor=FakePredictor(), prefetch_enabled=False,
            upstream_timeout=1.0, clock=clock,
        )
        await gateway.start()
        try:
            status, h, _ = await http_request(gateway.port, "GET", "/x")
            self.assertEqual(status, 502)
            self.assertEqual(outcome(h), "MISS")
            self.assertEqual(gateway.stats_snapshot()["cache_entries"], 0)
            self.assertEqual(breaker.failures, 1)
        finally:
            await gateway.stop()


class TestGatewayEndpoints(GatewayFixture):
    async def test_health(self):
        status, h, body = await self.get("/__getter/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"status": "ok", "breaker": "closed"})
        self.assertNotIn("x-getter-cache", h)

    async def test_stats_schema(self):
        await self.get("/count")
        await self.get("/count")
        status, _, body = await self.get("/__getter/stats")
        self.assertEqual(status, 200)
        snap = json.loads(body)
        for key in (
            "requests", "hits", "stale", "misses", "coalesced", "bypass",
            "breaker_rejects", "upstream_fetches", "upstream_errors",
            "prefetches", "prefetch_hits", "invalidations", "cache_entries",
            "cache_bytes", "breaker_state", "hit_ratio", "uptime_s", "recent",
        ):
            self.assertIn(key, snap)
        self.assertEqual(snap["requests"], 2)  # gateway endpoints not counted
        self.assertEqual(snap["hits"], 1)
        self.assertEqual(snap["misses"], 1)
        self.assertAlmostEqual(snap["hit_ratio"], 0.5)
        self.assertEqual(snap["cache_entries"], 1)
        self.assertGreater(snap["cache_bytes"], 0)
        self.assertLessEqual(len(snap["recent"]), 50)
        self.assertEqual(snap["recent"][-1]["outcome"], "HIT")
        self.assertEqual(snap["recent"][-1]["path"], "/count")
        for event in snap["recent"]:
            self.assertEqual(
                set(event), {"ts", "path", "outcome", "latency_ms"}
            )

    async def test_dashboard_placeholder_or_real_and_traversal_safe(self):
        status, h, body = await self.get("/__getter/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", h["content-type"])
        self.assertIn(b"Getter", body)
        for evil in ("/__getter/../CONTRACT.md",
                     "/__getter/%2e%2e%2fCONTRACT.md",
                     "/__getter/..%2f..%2fCONTRACT.md"):
            status, _, body = await self.get(evil)
            self.assertEqual(status, 404, evil)
            self.assertNotIn(b"Binding Contract", body)


class TestHeaders(GatewayFixture):
    async def test_hop_by_hop_stripped_both_ways(self):
        status, h, body = await self.get("/echo", headers={
            "Proxy-Authorization": "Basic secret",
            "TE": "trailers",
            "Keep-Alive": "timeout=9",
            "X-Custom": "kept",
        })
        self.assertEqual(status, 200)
        echoed = json.loads(body)["headers"]
        self.assertNotIn("proxy-authorization", echoed)
        self.assertNotIn("te", echoed)
        self.assertNotIn("keep-alive", echoed)
        self.assertEqual(echoed.get("x-custom"), "kept")
        # Upstream sent Keep-Alive; gateway must strip it from the response.
        self.assertNotIn("keep-alive", h)
        self.assertEqual(int(h["content-length"]), len(body))

    async def test_head_request(self):
        status, h, body = await http_request(self.port, "HEAD", "/count")
        self.assertEqual(status, 200)
        self.assertEqual(outcome(h), "MISS")
        self.assertEqual(body, b"")


class TestPrefetch(GatewayFixture):
    prefetch_enabled = True

    async def test_prefetch_after_serve_and_prefetch_hit(self):
        await self.get("/a")
        await self.get("/b")   # learn a -> b
        await self.get("/a")   # HIT; b fresh, no prefetch
        await self.get("/b")   # HIT
        self.assertEqual(self.gateway.stats_snapshot()["prefetches"], 0)

        # Evict /b via a mutating request, then /a should prefetch it.
        await http_request(self.port, "POST", "/b", body=b"{}")
        _, h, _ = await self.get("/a")
        self.assertEqual(outcome(h), "HIT")
        await self.gateway.wait_idle()
        snap = self.gateway.stats_snapshot()
        self.assertEqual(snap["prefetches"], 1)

        _, h, _ = await self.get("/b")
        self.assertEqual(outcome(h), "HIT")
        snap = self.gateway.stats_snapshot()
        self.assertEqual(snap["prefetch_hits"], 1)
        stats = await self.upstream_stats()
        # /b upstream: initial GET + POST bypass + prefetch GET = 3
        self.assertEqual(stats["hits"]["/b"], 3)


class TestDemoUpstream(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.upstream = await DemoUpstream("127.0.0.1", 0).start()

    async def asyncTearDown(self):
        await self.upstream.stop()

    async def test_endpoints(self):
        port = self.upstream.port
        _, _, body = await http_request(port, "GET", "/count")
        self.assertEqual(json.loads(body), {"count": 1})
        _, _, body = await http_request(port, "GET", "/count")
        self.assertEqual(json.loads(body), {"count": 2})

        _, _, body = await http_request(port, "GET", "/item/3")
        self.assertEqual(json.loads(body), {"id": "3", "value": "item-3"})
        await http_request(
            port, "POST", "/item/3",
            {"Content-Type": "application/json"}, b'{"value": 42}',
        )
        _, _, body = await http_request(port, "GET", "/item/3")
        self.assertEqual(json.loads(body), {"id": "3", "value": 42})

        await http_request(port, "POST", "/flaky?fail=2")
        statuses = []
        for _ in range(3):
            status, _, _ = await http_request(port, "GET", "/flaky")
            statuses.append(status)
        self.assertEqual(statuses, [500, 500, 200])

        _, _, body = await http_request(port, "GET", "/slow?ms=10")
        self.assertEqual(json.loads(body), {"ok": True, "ms": 10.0})

        _, _, body = await http_request(port, "GET", "/__upstream/stats")
        stats = json.loads(body)
        self.assertEqual(stats["hits"]["/count"], 2)
        self.assertEqual(stats["hits"]["/flaky"], 4)  # 1 arm POST + 3 GETs
        self.assertNotIn("/__upstream/stats", stats["hits"])


if __name__ == "__main__":
    unittest.main()
