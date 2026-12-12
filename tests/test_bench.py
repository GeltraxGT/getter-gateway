"""Benchmark harness unit tests (slice C). Kept fast: the only
network test uses 5 ms upstream latency and 10 requests."""

import asyncio
import unittest

from bench.benchmark import (
    DemoUpstream,
    NaiveProxy,
    format_report,
    getter_available,
    percentile,
    run_workload,
    zipf_paths,
)


class PercentileTest(unittest.TestCase):
    def test_empty_is_zero(self):
        self.assertEqual(percentile([], 50), 0.0)

    def test_single_value(self):
        self.assertEqual(percentile([7], 50), 7.0)
        self.assertEqual(percentile([7], 95), 7.0)

    def test_median_and_extremes(self):
        values = [1, 2, 3, 4, 5]
        self.assertEqual(percentile(values, 0), 1.0)
        self.assertEqual(percentile(values, 50), 3.0)
        self.assertEqual(percentile(values, 100), 5.0)

    def test_interpolation_and_unsorted_input(self):
        # rank = 0.95 * 9 = 8.55 -> 9 + 0.55 * (10 - 9)
        self.assertAlmostEqual(percentile(list(range(10, 0, -1)), 95), 9.55)

    def test_out_of_range_rejected(self):
        with self.assertRaises(ValueError):
            percentile([1, 2], 101)


class ZipfPathsTest(unittest.TestCase):
    def test_deterministic_for_same_seed(self):
        self.assertEqual(zipf_paths(200, seed=42), zipf_paths(200, seed=42))

    def test_different_seed_differs(self):
        self.assertNotEqual(zipf_paths(200, seed=1), zipf_paths(200, seed=2))

    def test_shape_and_range(self):
        paths = zipf_paths(500, distinct=20, seed=7)
        self.assertEqual(len(paths), 500)
        for path in paths:
            self.assertTrue(path.startswith("/item/"))
            self.assertIn(int(path.rsplit("/", 1)[1]), range(20))

    def test_hot_key_dominates_cold_key(self):
        paths = zipf_paths(5000, distinct=20, seed=1234)
        self.assertGreater(paths.count("/item/0"), paths.count("/item/19") * 3)

    def test_invalid_arguments(self):
        with self.assertRaises(ValueError):
            zipf_paths(-1)
        with self.assertRaises(ValueError):
            zipf_paths(10, distinct=0)


class NaiveProxyTest(unittest.TestCase):
    def test_naive_proxy_has_no_coalescing_or_cache(self):
        """10 concurrent identical GETs through the naive proxy must
        become 10 upstream hits — that absence is the baseline."""
        async def scenario():
            upstream = await DemoUpstream(latency_ms=5).start()
            naive = await NaiveProxy(upstream.port).start()
            try:
                result = await run_workload(
                    naive.port, ["/same"] * 10, concurrency=10,
                    upstream=upstream)
                # A second, sequential request also goes upstream:
                # no cache either.
                again = await run_workload(
                    naive.port, ["/same"], concurrency=1, upstream=upstream)
                return result, again
            finally:
                await naive.stop()
                await upstream.stop()

        result, again = asyncio.run(scenario())
        self.assertEqual(result.requests, 10)
        self.assertEqual(result.upstream_hits, 10)
        self.assertEqual(result.errors, 0)
        self.assertEqual(again.upstream_hits, 1)


class ReportTest(unittest.TestCase):
    def test_getter_availability_probe_returns_bool(self):
        self.assertIsInstance(getter_available(), bool)

    def test_format_report_includes_methodology_and_caveat(self):
        result = {"requests": 100, "upstream_hits": 100, "wall_s": 0.5,
                  "p50_ms": 51.0, "p95_ms": 60.0, "errors": 0}
        report = {
            "config": {"requests": 100, "concurrency": 20,
                       "latency_ms": 50, "seed": 1234,
                       "mixed_distinct_paths": 20, "mixed_rounds": 5},
            "getter_available": False,
            "getter_note": "Getter column unavailable: test note.",
            "methodology": "Methodology: test.",
            "caveat": "Caveat: localhost numbers.",
            "workloads": {
                "burst": {"naive": result, "getter": None},
                "mixed": {"naive": result, "getter": None},
            },
        }
        text = format_report(report)
        self.assertIn("naive", text)
        self.assertIn("unavailable", text)
        self.assertIn("Methodology", text)
        self.assertIn("localhost", text)


if __name__ == "__main__":
    unittest.main()
