"""Getter Gateway CLI.

- ``getter serve --upstream http://host:port [--port 8787] [--host 127.0.0.1]
  [--base-ttl 30] [--min-ttl 2] [--max-ttl 600] [--no-prefetch]``
- ``getter demo [--port 8787]`` — demo upstream + gateway in front of it
- ``getter bench [--requests N] [--concurrency C]`` — delegates to
  ``bench/benchmark.py`` (slice C); clear error, exit 2, when absent

Exit codes: 0 ok, 2 usage/refusal, 1 runtime error.
"""

from __future__ import annotations

import argparse
import asyncio
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

from .server import create_gateway
from .upstream import DemoUpstream


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="getter",
        description="Getter Gateway — a smart API gateway that makes "
                    "fetching fast (coalescing, SWR cache, predictive "
                    "prefetch, adaptive TTL, circuit breaker).",
    )
    sub = parser.add_subparsers(dest="command")

    serve = sub.add_parser("serve", help="run the gateway in front of an upstream")
    serve.add_argument("--upstream", required=True,
                       help="upstream origin, e.g. http://127.0.0.1:9000")
    serve.add_argument("--port", type=int, default=8787)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--base-ttl", type=float, default=30.0)
    serve.add_argument("--min-ttl", type=float, default=2.0)
    serve.add_argument("--max-ttl", type=float, default=600.0)
    serve.add_argument("--no-prefetch", action="store_true",
                       help="disable predictive prefetch")
    serve.add_argument("--upstream-timeout", type=float, default=5.0,
                       help="upstream fetch timeout in seconds (default 5)")

    demo = sub.add_parser(
        "demo", help="start the built-in demo upstream plus the gateway"
    )
    demo.add_argument("--port", type=int, default=8787)
    demo.add_argument("--host", default="127.0.0.1")
    demo.add_argument("--base-ttl", type=float, default=30.0)
    demo.add_argument("--min-ttl", type=float, default=2.0)
    demo.add_argument("--max-ttl", type=float, default=600.0)
    demo.add_argument("--no-prefetch", action="store_true")

    bench = sub.add_parser("bench", help="run bench/benchmark.py")
    bench.add_argument("--requests", type=int, default=200)
    bench.add_argument("--concurrency", type=int, default=50)
    return parser


def _validate_serve_args(args) -> str | None:
    split = urlsplit(args.upstream)
    if split.scheme != "http" or not split.hostname:
        return f"--upstream must be an http:// URL, got {args.upstream!r}"
    return _validate_common(args)


def _validate_common(args) -> str | None:
    if not (0 <= args.port <= 65535):
        return f"--port out of range: {args.port}"
    if args.min_ttl <= 0 or args.base_ttl <= 0 or args.max_ttl <= 0:
        return "TTLs must be positive"
    if args.min_ttl > args.max_ttl:
        return "--min-ttl must not exceed --max-ttl"
    return None


def find_benchmark(search_roots=None) -> Path | None:
    """Locate bench/benchmark.py (cwd first, then the repo root)."""
    if search_roots is None:
        search_roots = [Path.cwd(), Path(__file__).resolve().parent.parent]
    for root in search_roots:
        candidate = Path(root) / "bench" / "benchmark.py"
        if candidate.is_file():
            return candidate
    return None


def run_bench(args, search_roots=None) -> int:
    if args.requests <= 0 or args.concurrency <= 0:
        print("getter bench: --requests and --concurrency must be positive",
              file=sys.stderr)
        return 2
    script = find_benchmark(search_roots)
    if script is None:
        print(
            "getter bench: bench/benchmark.py not found "
            "(looked in ./bench and the getter package's repo root); "
            "the benchmark ships with the surface slice",
            file=sys.stderr,
        )
        return 2
    completed = subprocess.run(
        [sys.executable, str(script),
         "--requests", str(args.requests),
         "--concurrency", str(args.concurrency)],
        check=False,
    )
    return completed.returncode


def _make_gateway(factory, upstream_url, args):
    return factory(
        upstream_url,
        host=args.host,
        port=args.port,
        base_ttl=args.base_ttl,
        min_ttl=args.min_ttl,
        max_ttl=args.max_ttl,
        prefetch_enabled=not args.no_prefetch,
        **({"upstream_timeout": args.upstream_timeout}
           if hasattr(args, "upstream_timeout") else {}),
    )


async def _serve_async(args, factory) -> int:
    gateway = _make_gateway(factory, args.upstream, args)
    await gateway.start()
    print(f"getter gateway listening on {gateway.url} "
          f"-> upstream {args.upstream}", flush=True)
    print(f"dashboard: {gateway.url}/__getter/  "
          f"stats: {gateway.url}/__getter/stats", flush=True)
    try:
        await gateway.serve_forever()
    finally:
        await gateway.stop()
    return 0


async def _demo_async(args, factory) -> int:
    upstream = await DemoUpstream(args.host, 0).start()
    gateway = _make_gateway(factory, upstream.url, args)
    try:
        await gateway.start()
        print(f"demo upstream listening on {upstream.url}", flush=True)
        print(f"getter gateway listening on {gateway.url} "
              f"-> upstream {upstream.url}", flush=True)
        print(f"try: {gateway.url}/slow?ms=200  {gateway.url}/count  "
              f"{gateway.url}/item/1", flush=True)
        print(f"dashboard: {gateway.url}/__getter/  "
              f"stats: {gateway.url}/__getter/stats", flush=True)
        await gateway.serve_forever()
    finally:
        await gateway.stop()
        await upstream.stop()
    return 0


def main(argv=None, *, gateway_factory=None, bench_search_roots=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)  # argparse exits 2 on usage errors
    if args.command is None:
        parser.print_usage(sys.stderr)
        return 2
    factory = gateway_factory or create_gateway
    try:
        if args.command == "serve":
            error = _validate_serve_args(args)
            if error:
                print(f"getter serve: {error}", file=sys.stderr)
                return 2
            return asyncio.run(_serve_async(args, factory))
        if args.command == "demo":
            error = _validate_common(args)
            if error:
                print(f"getter demo: {error}", file=sys.stderr)
                return 2
            return asyncio.run(_demo_async(args, factory))
        if args.command == "bench":
            return run_bench(args, search_roots=bench_search_roots)
    except KeyboardInterrupt:
        return 0
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"getter: {exc}", file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
