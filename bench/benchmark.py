#!/usr/bin/env python3
"""Getter Gateway benchmark: Getter vs a naive pass-through proxy.

Methodology
-----------
Both contenders sit in front of the *same* inline upstream, on the
same machine, over loopback, with the same fixed artificial upstream
latency (default 50 ms). The naive proxy is included in this harness
and uses the same asyncio stack as the gateway, but has no cache and
no request coalescing: every request it receives becomes an upstream
fetch. Getter is the real gateway, started through its contract CLI
(``python3 -m getter serve --upstream ...``) when ``getter.server``
is available in this checkout.

Workloads:

(a) burst  -- N concurrent identical GETs. Coalescing should turn
    this into exactly 1 upstream fetch for Getter, N for naive.
(b) mixed  -- Zipf-ish paths over a small set of distinct keys,
    issued in repeated rounds (a barrier between rounds, so each
    round after the first can be served from cache). Deterministic:
    the path sequence comes from a seeded RNG (``--seed``).

Reported per workload and contender: upstream hits (counted at the
upstream, not self-reported), p50/p95 client latency, wall time.

Honest caveats
--------------
These are localhost numbers. Loopback has no real network latency,
no TLS, no packet loss, and the upstream latency is a fixed sleep,
not real work. The numbers show the *shape* of the win (upstream
hits avoided, latency collapsed to cache speed), not production
throughput. Run it yourself: ``python3 bench/benchmark.py``.

If ``getter.server`` is not present in this checkout (for example on
the surface slice branch before the core/server slices merge), the
harness still runs the upstream, the naive proxy, both workloads and
the reporting, and prints a clear message in place of the Getter
column. After the merge, the same command produces the real
comparison with no changes.

Stdlib only. Exit codes: 0 ok, 2 usage error, 1 runtime error.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import importlib.util
import json
import math
import os
import random
import socket
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
# Running as `python3 bench/benchmark.py` puts bench/ on sys.path, not the
# repo root, so `getter.server` would not be found. Add the root explicitly.
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _detect_loopback():
    """Prefer IPv6 loopback (::1); fall back to 127.0.0.1.

    Some sandboxed environments transparently intercept IPv4 TCP --
    including 127.0.0.1 -- which adds tens of milliseconds per hop
    and would swamp the artificial upstream latency being measured.
    IPv6 loopback is not intercepted there, and is plain loopback
    everywhere else.
    """
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as sock:
            sock.bind(("::1", 0))
        return "::1"
    except OSError:
        return "127.0.0.1"


LOOPBACK = _detect_loopback()


def _host_header(port):
    return f"[{LOOPBACK}]:{port}" if ":" in LOOPBACK else f"{LOOPBACK}:{port}"
DEFAULT_SEED = 1234
MIXED_DISTINCT_PATHS = 20
MIXED_ROUNDS = 5

METHODOLOGY = (
    "Methodology: same inline upstream (fixed artificial latency), same "
    "loopback interface (IPv6 ::1 preferred; some sandboxes intercept "
    "IPv4 loopback), naive proxy and Getter both run as subprocesses on "
    "the same asyncio stack; upstream hits counted at the upstream. "
    "Burst = N concurrent identical GETs. Mixed = Zipf-ish paths over "
    "20 keys in 5 rounds (barrier between rounds), seeded RNG. "
    "Connection-per-request (no keep-alive), so absolute latencies "
    "include connection churn; upstream-hit counts are the headline."
)
CAVEAT = (
    "Caveat: localhost numbers. No real network, no TLS, upstream latency "
    "is a fixed sleep. Read these as the shape of the win (upstream hits "
    "avoided), not as production throughput."
)


# ---------------------------------------------------------------------------
# Small pure helpers (unit-tested)
# ---------------------------------------------------------------------------

def percentile(values, p):
    """Return the p-th percentile (0..100) of *values*.

    Linear interpolation between closest ranks (the common
    "inclusive" definition). Empty input returns 0.0.
    """
    if not values:
        return 0.0
    if not 0 <= p <= 100:
        raise ValueError("percentile p must be within 0..100")
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (p / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return float(ordered[int(rank)])
    fraction = rank - low
    return float(ordered[low] * (1 - fraction) + ordered[high] * fraction)


def zipf_paths(count, distinct=MIXED_DISTINCT_PATHS, seed=DEFAULT_SEED,
               exponent=1.0, prefix="/item/"):
    """Deterministic Zipf-ish path sequence.

    Path ``/item/0`` is hottest, ``/item/<distinct-1>`` coldest, with
    weights proportional to ``1 / (rank + 1) ** exponent``. The same
    seed always produces the same sequence.
    """
    if count < 0:
        raise ValueError("count must be >= 0")
    if distinct < 1:
        raise ValueError("distinct must be >= 1")
    rng = random.Random(seed)
    population = [f"{prefix}{rank}" for rank in range(distinct)]
    weights = [1.0 / (rank + 1) ** exponent for rank in range(distinct)]
    return rng.choices(population, weights=weights, k=count)


def getter_available():
    """True if the real gateway (getter.server) is in this checkout."""
    try:
        return importlib.util.find_spec("getter.server") is not None
    except (ImportError, ValueError):
        return False


# ---------------------------------------------------------------------------
# Minimal HTTP/1.1 plumbing (shared by upstream, naive proxy, client)
# ---------------------------------------------------------------------------

async def _read_message(reader):
    """Read one HTTP request/response head + Content-Length body.

    Returns (first_line, headers_dict_lowercased, body_bytes).
    Raises ConnectionError on a closed/empty stream.
    """
    head = await reader.readuntil(b"\r\n\r\n")
    lines = head.decode("iso-8859-1").split("\r\n")
    first_line = lines[0]
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
    length = int(headers.get("content-length", "0") or "0")
    body = await reader.readexactly(length) if length > 0 else b""
    return first_line, headers, body


def _response(status, body, content_type="application/json", extra_headers=()):
    reason = {200: "OK", 404: "Not Found", 502: "Bad Gateway"}.get(status, "Status")
    lines = [
        f"HTTP/1.1 {status} {reason}",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    lines.extend(extra_headers)
    return ("\r\n".join(lines) + "\r\n\r\n").encode("iso-8859-1") + body


def _nodelay(writer):
    """Disable Nagle: tiny request/response pairs on loopback otherwise
    eat a delayed-ACK stall (~40 ms) per hop and swamp the 50 ms
    artificial upstream latency being measured."""
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


class _Server:
    """Tiny asyncio HTTP server base: subclasses implement handle()."""

    def __init__(self):
        self._server = None
        self.port = None

    async def start(self):
        self._server = await asyncio.start_server(self._on_client, LOOPBACK, 0, backlog=512)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _on_client(self, reader, writer):
        _nodelay(writer)
        try:
            first_line, headers, body = await _read_message(reader)
            response = await self.handle(first_line, headers, body)
            writer.write(response)
            await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            # close() only: awaiting wait_closed() here stalls the
            # response behind a delayed-ACK timeout on loopback.
            writer.close()

    async def handle(self, first_line, headers, body):  # pragma: no cover
        raise NotImplementedError


class DemoUpstream(_Server):
    """Inline upstream: fixed latency, counts every hit.

    The response body embeds the hit number, so a cached/coalesced
    response is visibly identical while naive responses differ.
    """

    def __init__(self, latency_ms=50):
        super().__init__()
        self.latency_s = latency_ms / 1000.0
        self.hits = 0
        self.hits_by_path = {}

    async def handle(self, first_line, headers, body):
        parts = first_line.split(" ")
        path = parts[1] if len(parts) >= 2 else "/"
        self.hits += 1
        hit_number = self.hits
        self.hits_by_path[path] = self.hits_by_path.get(path, 0) + 1
        if self.latency_s > 0:
            await asyncio.sleep(self.latency_s)
        payload = json.dumps({"path": path, "upstream_hit": hit_number}).encode()
        return _response(200, payload)


class NaiveProxy(_Server):
    """Pass-through proxy: no cache, no coalescing, same asyncio stack.

    Every request it receives becomes exactly one upstream fetch.
    This is the honest baseline Getter is compared against.
    """

    def __init__(self, upstream_port):
        super().__init__()
        self.upstream_port = upstream_port
        self.proxied = 0

    async def handle(self, first_line, headers, body):
        parts = first_line.split(" ")
        method = parts[0] if parts else "GET"
        path = parts[1] if len(parts) >= 2 else "/"
        self.proxied += 1
        try:
            reader, writer = await asyncio.open_connection(
                LOOPBACK, self.upstream_port)
            _nodelay(writer)
        except OSError:
            return _response(502, b'{"error":"upstream unreachable"}')
        try:
            request = (
                f"{method} {path} HTTP/1.1\r\n"
                f"Host: {_host_header(self.upstream_port)}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("iso-8859-1") + body
            writer.write(request)
            await writer.drain()
            status_line, resp_headers, resp_body = await _read_message(reader)
            status = int(status_line.split(" ")[1])
            return _response(
                status, resp_body,
                content_type=resp_headers.get("content-type", "application/json"))
        except (ConnectionError, asyncio.IncompleteReadError, ValueError, IndexError):
            return _response(502, b'{"error":"upstream read failed"}')
        finally:
            writer.close()


# ---------------------------------------------------------------------------
# Workload client
# ---------------------------------------------------------------------------

@dataclass
class WorkloadResult:
    requests: int
    upstream_hits: int
    wall_s: float
    p50_ms: float
    p95_ms: float
    errors: int


async def http_get(port, path):
    """One GET; returns (status, body). Raises on connection failure."""
    reader, writer = await asyncio.open_connection(LOOPBACK, port)
    _nodelay(writer)
    try:
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: {_host_header(port)}\r\n"
            "Connection: close\r\n\r\n".encode("iso-8859-1"))
        await writer.drain()
        status_line, _headers, body = await _read_message(reader)
        return int(status_line.split(" ")[1]), body
    finally:
        writer.close()


async def run_workload(port, paths, concurrency, upstream, rounds=1):
    """Issue GETs for *paths* against the proxy/gateway on *port*.

    With rounds > 1 the path list is split into that many sequential
    rounds with a barrier between them (cache can fill in round 1 and
    serve later rounds). Upstream hits are the delta of the
    upstream's own counter over the run.
    """
    semaphore = asyncio.Semaphore(max(1, concurrency))
    latencies_ms = []
    errors = 0

    async def one(path):
        nonlocal errors
        async with semaphore:
            started = time.perf_counter()
            try:
                status, _body = await http_get(port, path)
                if status != 200:
                    errors += 1
            except (OSError, ConnectionError, ValueError, IndexError,
                    asyncio.IncompleteReadError):
                errors += 1
            latencies_ms.append((time.perf_counter() - started) * 1000.0)

    if rounds > 1 and paths:
        chunk = math.ceil(len(paths) / rounds)
        batches = [paths[i:i + chunk] for i in range(0, len(paths), chunk)]
    else:
        batches = [paths]

    hits_before = upstream.hits
    started = time.perf_counter()
    for batch in batches:
        await asyncio.gather(*(one(path) for path in batch))
    wall_s = time.perf_counter() - started

    return WorkloadResult(
        requests=len(paths),
        upstream_hits=upstream.hits - hits_before,
        wall_s=round(wall_s, 4),
        p50_ms=round(percentile(latencies_ms, 50), 2),
        p95_ms=round(percentile(latencies_ms, 95), 2),
        errors=errors,
    )


# ---------------------------------------------------------------------------
# Getter subprocess (contract CLI), when getter.server exists
# ---------------------------------------------------------------------------

def _free_port():
    family = socket.AF_INET6 if ":" in LOOPBACK else socket.AF_INET
    with socket.socket(family, socket.SOCK_STREAM) as sock:
        sock.bind((LOOPBACK, 0))
        return sock.getsockname()[1]


class NaiveProcess:
    """The naive proxy as a subprocess, on the same footing as Getter.

    Running it in-process would make it share an event loop (and CPU
    contention) with the workload client and upstream, while Getter
    runs as its own process -- a latency bias against the baseline.
    The hidden ``--serve-naive`` mode of this same file is the entry
    point; the NaiveProxy class itself is unchanged.
    """

    def __init__(self, upstream_port):
        self.upstream_port = upstream_port
        self.port = _free_port()
        self._proc = None

    async def start(self, timeout_s=15.0):
        self._proc = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()),
             "--serve-naive", "--upstream-port", str(self.upstream_port),
             "--port", str(self.port)],
            cwd=str(REPO_ROOT),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                raise RuntimeError(
                    f"naive proxy exited early (code {self._proc.returncode})")
            try:
                _reader, writer = await asyncio.open_connection(LOOPBACK, self.port)
                writer.close()
                return self
            except OSError:
                await asyncio.sleep(0.05)
        await self.stop()
        raise RuntimeError("naive proxy did not start in time")

    async def stop(self):
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait(timeout=5)
        self._proc = None


class GetterProcess:
    """The real gateway, launched via ``python3 -m getter serve``."""

    def __init__(self, upstream_port):
        self.upstream_port = upstream_port
        self.port = _free_port()
        self._proc = None

    async def start(self, timeout_s=15.0):
        # Importing getter.server here (not just probing for it) keeps
        # the "import if available" contract explicit and surfaces a
        # broken server module as a clear benchmark error.
        importlib.import_module("getter.server")
        env = dict(os.environ)
        env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        self._proc = subprocess.Popen(
            [sys.executable, "-m", "getter", "serve",
             "--upstream", f"http://{_host_header(self.upstream_port)}",
             "--host", LOOPBACK, "--port", str(self.port)],
            cwd=str(REPO_ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                output = ""
                if self._proc.stdout is not None:
                    output = self._proc.stdout.read() or ""
                raise RuntimeError(
                    f"getter exited early (code {self._proc.returncode}): {output.strip()}")
            try:
                status, _body = await http_get(self.port, "/__getter/health")
                if status == 200:
                    return self
            except (OSError, ConnectionError, ValueError, IndexError,
                    asyncio.IncompleteReadError):
                pass
            await asyncio.sleep(0.1)
        await self.stop()
        raise RuntimeError("getter did not become healthy within "
                           f"{timeout_s:.0f}s on port {self.port}")

    async def stop(self):
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait(timeout=5)
        self._proc = None


# ---------------------------------------------------------------------------
# Benchmark driver + reporting
# ---------------------------------------------------------------------------

async def run_benchmark(requests=100, concurrency=20, latency_ms=50,
                        seed=DEFAULT_SEED):
    """Run both workloads against naive (always) and Getter (if present)."""
    if requests < 1:
        raise ValueError("requests must be >= 1")
    if concurrency < 1:
        raise ValueError("concurrency must be >= 1")
    if latency_ms < 0:
        raise ValueError("latency_ms must be >= 0")

    burst_paths = ["/burst"] * requests
    mixed_paths = zipf_paths(requests, seed=seed)
    workloads = {
        "burst": (burst_paths, requests, 1),          # all concurrent
        "mixed": (mixed_paths, concurrency, MIXED_ROUNDS),
    }

    upstream = await DemoUpstream(latency_ms=latency_ms).start()
    naive = await NaiveProcess(upstream.port).start()
    getter = None
    note = None
    results = {"burst": {}, "mixed": {}}
    try:
        for name, (paths, conc, rounds) in workloads.items():
            results[name]["naive"] = asdict(
                await run_workload(naive.port, paths, conc, upstream, rounds))

        if getter_available():
            getter = GetterProcess(upstream.port)
            await getter.start()
            try:
                for name, (paths, conc, rounds) in workloads.items():
                    results[name]["getter"] = asdict(
                        await run_workload(getter.port, paths, conc, upstream, rounds))
            finally:
                await getter.stop()
                getter = None
        else:
            note = ("Getter column unavailable: getter.server is not present "
                    "in this checkout yet (core/server slices not merged). "
                    "Naive-proxy numbers above are real; re-run "
                    "`python3 bench/benchmark.py` after the merge for the "
                    "full comparison.")
            for name in workloads:
                results[name]["getter"] = None
    finally:
        if getter is not None:
            await getter.stop()
        await naive.stop()
        await upstream.stop()

    return {
        "config": {
            "requests": requests,
            "concurrency": concurrency,
            "latency_ms": latency_ms,
            "seed": seed,
            "mixed_distinct_paths": MIXED_DISTINCT_PATHS,
            "mixed_rounds": MIXED_ROUNDS,
            "loopback": LOOPBACK,
        },
        "getter_available": getter_available(),
        "getter_note": note,
        "methodology": METHODOLOGY,
        "caveat": CAVEAT,
        "workloads": results,
    }


def format_report(report):
    cfg = report["config"]
    lines = [
        "Getter Gateway benchmark — Getter vs naive pass-through proxy",
        f"requests={cfg['requests']} concurrency={cfg['concurrency']} "
        f"upstream_latency={cfg['latency_ms']}ms seed={cfg['seed']}",
        "",
    ]
    titles = {
        "burst": f"(a) burst: {cfg['requests']} concurrent identical GETs",
        "mixed": (f"(b) mixed: Zipf-ish paths over "
                  f"{cfg['mixed_distinct_paths']} keys, "
                  f"{cfg['mixed_rounds']} rounds"),
    }
    for name in ("burst", "mixed"):
        lines.append(titles[name])
        lines.append(
            f"  {'contender':<10} {'upstream hits':>13} {'p50 ms':>9} "
            f"{'p95 ms':>9} {'wall s':>8} {'errors':>7}")
        for contender in ("naive", "getter"):
            result = report["workloads"][name].get(contender)
            if result is None:
                lines.append(f"  {contender:<10} {'unavailable':>13}")
                continue
            lines.append(
                f"  {contender:<10} {result['upstream_hits']:>13} "
                f"{result['p50_ms']:>9.2f} {result['p95_ms']:>9.2f} "
                f"{result['wall_s']:>8.3f} {result['errors']:>7}")
        lines.append("")
    if report.get("getter_note"):
        lines.append(report["getter_note"])
        lines.append("")
    lines.append(report["methodology"])
    lines.append(report["caveat"])
    return "\n".join(lines)


def _serve_naive(upstream_port, port):
    """Entry point for the naive-proxy subprocess (see NaiveProcess)."""
    async def serve():
        proxy = NaiveProxy(upstream_port)
        proxy._server = await asyncio.start_server(
            proxy._on_client, LOOPBACK, port, backlog=512)
        proxy.port = port
        await proxy._server.serve_forever()
    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="benchmark.py",
        description="Getter Gateway vs naive pass-through proxy benchmark.")
    parser.add_argument("--requests", type=int, default=100,
                        help="requests per workload (default 100)")
    parser.add_argument("--concurrency", type=int, default=20,
                        help="mixed-workload concurrency (default 20); "
                             "the burst is always fully concurrent")
    parser.add_argument("--latency-ms", type=float, default=50,
                        help="fixed artificial upstream latency (default 50)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED,
                        help=f"RNG seed for the mixed workload (default {DEFAULT_SEED})")
    parser.add_argument("--serve-naive", action="store_true",
                        help=argparse.SUPPRESS)
    parser.add_argument("--upstream-port", type=int, default=None,
                        help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, default=None,
                        help=argparse.SUPPRESS)
    parser.add_argument("--json", action="store_true",
                        help="emit the full report as JSON instead of a table")
    args = parser.parse_args(argv)

    if args.serve_naive:
        if not args.upstream_port or not args.port:
            parser.error("--serve-naive needs --upstream-port and --port")
        return _serve_naive(args.upstream_port, args.port)

    if args.requests < 1 or args.concurrency < 1 or args.latency_ms < 0:
        parser.error("--requests and --concurrency must be >= 1 and "
                     "--latency-ms must be >= 0")

    try:
        report = asyncio.run(run_benchmark(
            requests=args.requests, concurrency=args.concurrency,
            latency_ms=args.latency_ms, seed=args.seed))
    except (RuntimeError, ValueError) as exc:
        print(f"benchmark failed: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(format_report(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
