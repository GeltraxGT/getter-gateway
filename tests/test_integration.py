"""Integration: real slice-A core + slice-B server + demo upstream.

Regression guard: GetterCache.get returns (entry, freshness); the server
adapter must unpack it (a tuple treated as an entry served empty HITs).
"""
import asyncio
import json
import unittest

from getter.server import create_gateway
from getter.upstream import DemoUpstream


async def http_get(port, path):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n"
                     "Connection: close\r\n\r\n".encode())
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), 10)
    finally:
        writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ")[1])
    headers = {}
    for line in head.split(b"\r\n")[1:]:
        if b":" in line:
            k, v = line.split(b":", 1)
            headers[k.strip().lower().decode()] = v.strip().decode()
    return status, headers, body


class TestRealCoreIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.upstream = await DemoUpstream().start()
        self.gateway = create_gateway(
            f"http://127.0.0.1:{self.upstream.port}", port=0)
        await self.gateway.start()

    async def asyncTearDown(self):
        await self.gateway.stop()
        await self.upstream.stop()

    async def test_miss_then_hit_with_real_body(self):
        s1, h1, b1 = await http_get(self.gateway.port, "/count")
        s2, h2, b2 = await http_get(self.gateway.port, "/count")
        self.assertEqual((s1, h1["x-getter-cache"]), (200, "MISS"))
        self.assertEqual((s2, h2["x-getter-cache"]), (200, "HIT"))
        self.assertTrue(b1)
        self.assertEqual(b1, b2)
        self.assertEqual(json.loads(b1)["count"], 1)

    async def test_100_concurrent_identical_one_upstream_fetch(self):
        results = await asyncio.gather(*(
            http_get(self.gateway.port, "/slow?ms=100") for _ in range(100)))
        outcomes = [h["x-getter-cache"] for _, h, _ in results]
        self.assertTrue(all(s == 200 for s, _, _ in results))
        self.assertEqual(outcomes.count("MISS"), 1)
        self.assertEqual(outcomes.count("COALESCED"), 99)
        self.assertEqual(len({b for _, _, b in results}), 1)
        _, _, stats_body = await http_get(self.gateway.port, "/__getter/stats")
        stats = json.loads(stats_body)
        self.assertEqual(stats["upstream_fetches"], 1)
        self.assertEqual(stats["coalesced"], 99)


if __name__ == "__main__":
    unittest.main()
