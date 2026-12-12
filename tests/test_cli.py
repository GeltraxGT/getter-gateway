"""CLI tests for getter/cli.py (argparse, exit codes, bench delegation)."""

import asyncio
import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

from getter import cli
from getter.server import GatewayServer
from tests.fakes import FakeBreaker, FakeCache, FakeClock, FakePredictor
from tests.test_server import http_request

REPO_ROOT = Path(__file__).resolve().parent.parent


def fake_gateway_factory(upstream_url, **kwargs):
    clock = FakeClock()
    kwargs.pop("upstream_timeout", None)
    return GatewayServer(
        upstream_url,
        cache=FakeCache(clock=clock),
        breaker=FakeBreaker(clock=clock),
        predictor=FakePredictor(),
        clock=clock,
        **kwargs,
    )


class TestParsing(unittest.TestCase):
    def test_serve_defaults(self):
        args = cli.build_parser().parse_args(
            ["serve", "--upstream", "http://127.0.0.1:9000"]
        )
        self.assertEqual(args.port, 8787)
        self.assertEqual(args.host, "127.0.0.1")
        self.assertEqual(args.base_ttl, 30.0)
        self.assertEqual(args.min_ttl, 2.0)
        self.assertEqual(args.max_ttl, 600.0)
        self.assertFalse(args.no_prefetch)

    def test_demo_and_bench_defaults(self):
        parser = cli.build_parser()
        self.assertEqual(parser.parse_args(["demo"]).port, 8787)
        bench = parser.parse_args(["bench"])
        self.assertGreater(bench.requests, 0)
        self.assertGreater(bench.concurrency, 0)

    def test_no_command_exit_2(self):
        with redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main([]), 2)

    def test_unknown_flag_exit_2(self):
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                cli.main(["serve", "--upstream", "http://x", "--bogus"])
        self.assertEqual(ctx.exception.code, 2)

    def test_bad_upstream_exit_2(self):
        with redirect_stderr(io.StringIO()):
            self.assertEqual(
                cli.main(["serve", "--upstream", "ftp://example.com"]), 2
            )
            self.assertEqual(cli.main(["serve", "--upstream", "nope"]), 2)

    def test_bad_ttl_range_exit_2(self):
        with redirect_stderr(io.StringIO()):
            self.assertEqual(
                cli.main([
                    "serve", "--upstream", "http://127.0.0.1:9000",
                    "--min-ttl", "100", "--max-ttl", "10",
                ]),
                2,
            )


class TestBenchDelegation(unittest.TestCase):
    def test_bench_missing_script_exit_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            err = io.StringIO()
            with redirect_stderr(err):
                code = cli.main(
                    ["bench", "--requests", "10"],
                    bench_search_roots=[Path(tmp)],
                )
            self.assertEqual(code, 2)
            self.assertIn("bench/benchmark.py not found", err.getvalue())

    def test_bench_delegates_and_propagates_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            bench_dir = Path(tmp) / "bench"
            bench_dir.mkdir()
            (bench_dir / "benchmark.py").write_text(
                "import sys\n"
                "print('bench args:', ' '.join(sys.argv[1:]))\n"
                "sys.exit(7)\n"
            )
            code = cli.main(
                ["bench", "--requests", "12", "--concurrency", "3"],
                bench_search_roots=[Path(tmp)],
            )
            self.assertEqual(code, 7)


class TestServeAndDemo(unittest.IsolatedAsyncioTestCase):
    async def test_demo_starts_upstream_and_gateway(self):
        args = cli.build_parser().parse_args(["demo", "--port", "0"])
        captured = {}

        def factory(upstream_url, **kwargs):
            gateway = fake_gateway_factory(upstream_url, **kwargs)
            captured["gateway"] = gateway
            captured["upstream_url"] = upstream_url
            return gateway

        task = asyncio.create_task(cli._demo_async(args, factory))
        try:
            for _ in range(100):
                if "gateway" in captured and captured["gateway"].port:
                    break
                await asyncio.sleep(0.02)
            gateway = captured["gateway"]
            status, headers, body = await http_request(
                gateway.port, "GET", "/count"
            )
            self.assertEqual(status, 200)
            self.assertEqual(headers["x-getter-cache"], "MISS")
            self.assertEqual(json.loads(body), {"count": 1})
            status, _, body = await http_request(
                gateway.port, "GET", "/__getter/health"
            )
            self.assertEqual(json.loads(body)["status"], "ok")
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_serve_starts_gateway(self):
        from getter.upstream import DemoUpstream

        upstream = await DemoUpstream("127.0.0.1", 0).start()
        args = cli.build_parser().parse_args(
            ["serve", "--upstream", upstream.url, "--port", "0"]
        )
        captured = {}

        def factory(upstream_url, **kwargs):
            gateway = fake_gateway_factory(upstream_url, **kwargs)
            captured["gateway"] = gateway
            return gateway

        task = asyncio.create_task(cli._serve_async(args, factory))
        try:
            for _ in range(100):
                if "gateway" in captured and captured["gateway"].port:
                    break
                await asyncio.sleep(0.02)
            status, _, body = await http_request(
                captured["gateway"].port, "GET", "/item/1"
            )
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body)["value"], "item-1")
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            await upstream.stop()


class TestEntrypoints(unittest.TestCase):
    def test_module_help(self):
        result = subprocess.run(
            [sys.executable, "-m", "getter", "--help"],
            cwd=REPO_ROOT, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("serve", result.stdout)

    def test_bin_getter_help_and_executable(self):
        script = REPO_ROOT / "bin" / "getter"
        self.assertTrue(script.exists())
        result = subprocess.run(
            [sys.executable, str(script), "--help"],
            cwd="/tmp", capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("demo", result.stdout)

    def test_bench_without_script_in_repo_exit_2_or_delegates(self):
        # Before slice C merges there is no bench/benchmark.py: exit 2.
        # After it merges, delegation runs it; only assert the pre-merge
        # contract when the script is genuinely absent.
        if cli.find_benchmark([REPO_ROOT]) is None:
            with redirect_stderr(io.StringIO()):
                self.assertEqual(
                    cli.main(["bench"], bench_search_roots=[REPO_ROOT]), 2
                )


if __name__ == "__main__":
    unittest.main()
