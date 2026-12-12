"""Getter Gateway reverse-proxy server (stdlib asyncio only).

Implements the binding HTTP behaviour in CONTRACT.md: request coalescing,
stale-while-revalidate, predictive prefetch, circuit breaker, gateway
endpoints and the stats schema.

Slice A core modules (cache/breaker/predict/stats) are injected as objects
so this module can be tested standalone with fakes. The interfaces assumed
from slice A (duck-typed; small adapters tolerate naming variants):

- ``GetterCache(base_ttl=, min_ttl=, max_ttl=)``
  ``get(key) -> entry|None`` where entry has ``status``, ``headers``
  (list of pairs or dict), ``body`` (bytes), ``stored_at`` (monotonic
  seconds) and ``ttl``; ``put(key, status, headers, body, ttl=None)``
  (adaptive-TTL adjustment on revalidation lives in the cache);
  ``invalidate(key) -> bool``; ``__len__``; optional ``total_bytes``.
- ``CircuitBreaker(...)`` with ``state`` in ``closed|open|half_open``,
  ``allow_request() -> bool`` (half-open admits one probe),
  ``record_success()``, ``record_failure()``.
- ``MarkovPredictor()`` with ``observe(path)`` (records the transition from
  the previously observed path) and ``predict(path) -> (next_path, prob)``
  or ``None``.
- ``Stats()`` notified via ``record(path, outcome, latency_ms)`` /
  ``increment(name)`` when present. The stats endpoint is built from the
  server's own counters so the binding schema holds regardless.

Default construction (``create_gateway``) imports the real slice A modules
lazily; there are no competing implementations here.
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import time
from dataclasses import dataclass, field
from http.client import responses as STATUS_REASONS
from pathlib import Path
from urllib.parse import unquote, urlsplit

HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "trailers",
    "upgrade",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
}

MAX_HEADER_BYTES = 64 * 1024
MAX_BODY_BYTES = 32 * 1024 * 1024
PREFETCH_MIN_PROBABILITY = 0.5

PLACEHOLDER_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>Getter Gateway</title></head><body>
<h1>Getter Gateway</h1>
<p>Dashboard pending: the <code>web/</code> dashboard is not present in
this build yet. Live data: <a href="/__getter/stats">/__getter/stats</a>
and <a href="/__getter/health">/__getter/health</a>.</p>
</body></html>
"""


def _is_hop_by_hop(name: str) -> bool:
    lowered = name.lower()
    return lowered in HOP_BY_HOP or lowered.startswith("proxy-")


def strip_hop_by_hop(headers):
    """Drop hop-by-hop headers (and Content-Length, which is recomputed)."""
    return [
        (name, value)
        for name, value in headers
        if not _is_hop_by_hop(name) and name.lower() != "content-length"
    ]


def _header_value(headers, name: str):
    for key, value in headers:
        if key.lower() == name:
            return value
    return None


def _parse_cache_control(headers) -> dict:
    directives: dict[str, str | None] = {}
    raw = _header_value(headers, "cache-control")
    if raw:
        for part in raw.split(","):
            part = part.strip().lower()
            if not part:
                continue
            if "=" in part:
                key, value = part.split("=", 1)
                directives[key.strip()] = value.strip().strip('"')
            else:
                directives[part] = None
    return directives


@dataclass
class FetchResult:
    status: int
    headers: list = field(default_factory=list)
    body: bytes = b""
    error: bool = False  # connect error / timeout (gateway-generated 502)


@dataclass
class _EntryView:
    status: int
    headers: list
    body: bytes
    stored_at: float | None
    ttl: float | None
    prefetched: bool = False


def _entry_view(entry) -> _EntryView | None:
    # Slice A GetterCache.get returns (entry, freshness); unpack it.
    if isinstance(entry, tuple) and len(entry) == 2:
        entry = entry[0]
    if entry is None:
        return None
    if isinstance(entry, dict):
        get = entry.get
    else:
        get = lambda name, default=None: getattr(entry, name, default)  # noqa: E731
    headers = get("headers") or []
    if isinstance(headers, dict):
        headers = list(headers.items())
    body = get("body") or b""
    if isinstance(body, str):
        body = body.encode("utf-8")
    stored_at = get("stored_at")
    if stored_at is None:
        stored_at = get("created_at", get("timestamp"))
    return _EntryView(
        status=int(get("status", 200)),
        headers=list(headers),
        body=body,
        stored_at=stored_at,
        ttl=get("ttl"),
        prefetched=bool(get("prefetched", False)),
    )


class GatewayServer:
    """asyncio HTTP/1.1 reverse proxy with coalescing + SWR + prefetch."""

    def __init__(
        self,
        upstream_url: str,
        host: str = "127.0.0.1",
        port: int = 8787,
        *,
        cache=None,
        breaker=None,
        predictor=None,
        stats=None,
        base_ttl: float = 30.0,
        min_ttl: float = 2.0,
        max_ttl: float = 600.0,
        prefetch_enabled: bool = True,
        upstream_timeout: float = 5.0,
        clock=time.monotonic,
        wall_clock=time.time,
        web_dir=None,
    ):
        split = urlsplit(upstream_url)
        if split.scheme != "http" or not split.hostname:
            raise ValueError(
                f"upstream must be an http:// URL, got {upstream_url!r}"
            )
        self.upstream_url = upstream_url.rstrip("/")
        self.upstream_host = split.hostname
        self.upstream_port = split.port or 80
        self.upstream_base_path = split.path.rstrip("/")
        self.host = host
        self.port = port
        self.cache = cache
        self.breaker = breaker
        self.predictor = predictor
        self.stats = stats
        self.base_ttl = float(base_ttl)
        self.min_ttl = float(min_ttl)
        self.max_ttl = float(max_ttl)
        self.prefetch_enabled = prefetch_enabled
        self.upstream_timeout = float(upstream_timeout)
        self._clock = clock
        self._wall_clock = wall_clock
        self.web_dir = (
            Path(web_dir)
            if web_dir is not None
            else Path(__file__).resolve().parent.parent / "web"
        )
        self._server: asyncio.AbstractServer | None = None
        self._inflight: dict[str, asyncio.Future] = {}
        self._background: set[asyncio.Task] = set()
        self._client_tasks: set[asyncio.Task] = set()
        self._prefetched_keys: set[str] = set()
        self._last_observed_path: str | None = None
        self._started_at = clock()
        self._counters = {
            "requests": 0,
            "hits": 0,
            "stale": 0,
            "misses": 0,
            "coalesced": 0,
            "bypass": 0,
            "breaker_rejects": 0,
            "upstream_fetches": 0,
            "upstream_errors": 0,
            "prefetches": 0,
            "prefetch_hits": 0,
            "invalidations": 0,
        }
        self._recent: list[dict] = []

    # -- lifecycle -----------------------------------------------------------

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    async def start(self) -> "GatewayServer":
        if self.cache is None or self.breaker is None or self.predictor is None:
            raise RuntimeError(
                "GatewayServer needs injected cache/breaker/predictor; "
                "use create_gateway() for the real slice A modules"
            )
        self._started_at = self._clock()
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for task in list(self._background) + list(self._client_tasks):
            task.cancel()
        pending = list(self._background) + list(self._client_tasks)
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    close = stop

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def wait_idle(self, timeout: float = 5.0) -> None:
        """Wait for background revalidation/prefetch tasks (tests, bench)."""
        deadline = self._clock() + timeout
        while self._background and self._clock() < deadline:
            await asyncio.gather(
                *list(self._background), return_exceptions=True
            )

    # -- slice A adapters ------------------------------------------------------

    def _cache_get(self, key: str) -> _EntryView | None:
        get = getattr(self.cache, "get", None) or getattr(
            self.cache, "lookup", None
        )
        if get is None:
            return None
        return _entry_view(get(key))

    def _cache_put(self, key, status, headers, body, ttl=None, prefetched=False):
        put = (
            getattr(self.cache, "put", None)
            or getattr(self.cache, "store", None)
            or getattr(self.cache, "set", None)
        )
        if put is None:
            return None
        attempts = [
            lambda: put(key, status, headers, body, ttl=ttl,
                        prefetched=prefetched),
            lambda: put(key, status, headers, body, ttl=ttl),
            lambda: put(key, status, headers, body),
            lambda: put(key, body, headers=headers, status=status, ttl=ttl),
        ]
        last_error = None
        for attempt in attempts:
            try:
                return attempt()
            except TypeError as exc:  # signature variant; try the next shape
                last_error = exc
        raise last_error  # type: ignore[misc]

    def _cache_invalidate(self, key: str) -> bool:
        for name in ("invalidate", "delete", "remove", "pop", "evict"):
            fn = getattr(self.cache, name, None)
            if fn is not None:
                result = fn(key)
                # Unknown return shape: assume something was dropped only
                # when the caller already knew an entry existed.
                return True if result is None else bool(result)
        return False

    def _cache_entries(self) -> int:
        try:
            return len(self.cache)  # type: ignore[arg-type]
        except TypeError:
            for name in ("entries", "size", "count"):
                value = getattr(self.cache, name, None)
                if value is not None:
                    return int(value() if callable(value) else value)
            return 0

    def _cache_bytes(self) -> int:
        for name in ("total_bytes", "cache_bytes", "size_bytes", "bytes"):
            value = getattr(self.cache, name, None)
            if value is not None and not isinstance(value, (dict, list)):
                try:
                    return int(value() if callable(value) else value)
                except (TypeError, ValueError):
                    pass
        entries = getattr(self.cache, "_entries", None) or getattr(
            self.cache, "entries", None
        )
        if isinstance(entries, dict):
            total = 0
            for entry in entries.values():
                view = _entry_view(entry)
                if view is not None:
                    total += len(view.body)
            return total
        return 0

    def breaker_state(self) -> str:
        state = getattr(self.breaker, "state", "closed")
        if callable(state):
            state = state()
        value = getattr(state, "value", state)
        text = str(getattr(value, "name", value)).lower().replace("-", "_")
        if text not in ("closed", "open", "half_open"):
            text = "half_open" if "half" in text else text
        return text

    def _breaker_allow(self) -> bool:
        for name in ("allow_request", "allow", "can_request", "can_execute"):
            fn = getattr(self.breaker, name, None)
            if fn is not None:
                return bool(fn())
        return self.breaker_state() != "open"

    def _breaker_success(self) -> None:
        fn = getattr(self.breaker, "record_success", None) or getattr(
            self.breaker, "on_success", None
        )
        if fn is not None:
            fn()

    def _breaker_failure(self) -> None:
        fn = getattr(self.breaker, "record_failure", None) or getattr(
            self.breaker, "on_failure", None
        )
        if fn is not None:
            fn()

    def _predictor_observe(self, path: str) -> None:
        if self.predictor is None:
            return
        previous = self._last_observed_path
        self._last_observed_path = path
        fn = (
            getattr(self.predictor, "observe", None)
            or getattr(self.predictor, "record", None)
            or getattr(self.predictor, "observe_path", None)
            or getattr(self.predictor, "observe_transition", None)
            or getattr(self.predictor, "record_transition", None)
        )
        if fn is None:
            return
        try:
            fn(path)
        except TypeError:
            # Two-argument variant: observe(previous_path, path).
            if previous is not None:
                try:
                    fn(previous, path)
                except TypeError:
                    pass

    def _predictor_predict(self, path: str):
        """Return (next_path, probability) or None."""
        if self.predictor is None:
            return None
        for name in ("predict", "top_prediction", "predict_next", "next_path"):
            fn = getattr(self.predictor, name, None)
            if fn is None:
                continue
            try:
                result = fn(path)
            except TypeError:
                continue
            if not result:
                return None
            if isinstance(result, (list, tuple)):
                if result and isinstance(result[0], (list, tuple)):
                    result = result[0]  # ranked list of (path, prob)
                if len(result) >= 2:
                    return str(result[0]), float(result[1])
                if len(result) == 1:
                    return str(result[0]), 1.0
                return None
            if isinstance(result, dict):
                nxt = result.get("path") or result.get("next")
                prob = result.get("probability", result.get("prob", 0))
                if nxt:
                    return str(nxt), float(prob)
                return None
            return str(result), 1.0
        return None

    # -- stats -----------------------------------------------------------------

    def _record(self, path: str, outcome: str, latency_ms: float) -> None:
        self._recent.append({
            "ts": self._wall_clock(),
            "path": path,
            "outcome": outcome,
            "latency_ms": round(latency_ms, 3),
        })
        del self._recent[:-50]
        if self.stats is not None:
            record = getattr(self.stats, "record", None)
            if record is not None:
                try:
                    record(path, outcome, latency_ms)
                except TypeError:
                    try:
                        record(outcome)
                    except TypeError:
                        pass

    def stats_snapshot(self) -> dict:
        requests = self._counters["requests"]
        snapshot = dict(self._counters)
        snapshot.update({
            "cache_entries": self._cache_entries(),
            "cache_bytes": self._cache_bytes(),
            "breaker_state": self.breaker_state(),
            "hit_ratio": (self._counters["hits"] / requests) if requests else 0.0,
            "uptime_s": max(0.0, self._clock() - self._started_at),
            "recent": list(self._recent[-50:]),
        })
        return snapshot

    # -- client handling ---------------------------------------------------------

    async def _handle_client(self, reader, writer):
        task = asyncio.current_task()
        if task is not None:
            self._client_tasks.add(task)
        started = self._clock()
        try:
            request = await self._read_request(reader)
            if request is None:
                return
            method, target, headers, body = request
            status, resp_headers, resp_body, outcome = await self._dispatch(
                method, target, headers, body
            )
            await self._write_response(
                writer, method, status, resp_headers, resp_body, outcome
            )
            if outcome is not None:
                path = urlsplit(target).path
                query = urlsplit(target).query
                full = path + (f"?{query}" if query else "")
                self._record(
                    full, outcome, (self._clock() - started) * 1000.0
                )
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:
            try:
                await self._write_response(
                    writer, "GET", 500,
                    [("Content-Type", "application/json")],
                    b'{"error":"gateway internal error"}', None,
                )
            except Exception:
                pass
        finally:
            if task is not None:
                self._client_tasks.discard(task)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _read_request(self, reader):
        try:
            head = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"), timeout=30
            )
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError,
                asyncio.TimeoutError):
            return None
        if len(head) > MAX_HEADER_BYTES:
            return None
        lines = head.decode("iso-8859-1").split("\r\n")
        parts = lines[0].split(" ", 2)
        if len(parts) != 3:
            return None
        method, target = parts[0].upper(), parts[1]
        # Absolute-form targets (proxy style) -> origin-form.
        if target.startswith(("http://", "https://")):
            split = urlsplit(target)
            target = split.path or "/"
            if split.query:
                target += "?" + split.query
        headers: list[tuple[str, str]] = []
        for line in lines[1:]:
            if not line or ":" not in line:
                continue
            name, value = line.split(":", 1)
            headers.append((name.strip(), value.strip()))
        header_map = {k.lower(): v for k, v in headers}
        body = b""
        if "chunked" in header_map.get("transfer-encoding", "").lower():
            body = await self._read_chunked(reader)
        else:
            try:
                length = int(header_map.get("content-length") or 0)
            except ValueError:
                return None
            if length > MAX_BODY_BYTES:
                return None
            if length:
                body = await reader.readexactly(length)
        return method, target, headers, body

    async def _read_chunked(self, reader) -> bytes:
        chunks = []
        total = 0
        while True:
            line = await reader.readline()
            if not line:
                break
            size = int(line.strip().split(b";")[0] or b"0", 16)
            if size == 0:
                while True:
                    trailer = await reader.readline()
                    if trailer in (b"\r\n", b"\n", b""):
                        break
                break
            total += size
            if total > MAX_BODY_BYTES:
                raise ValueError("body too large")
            chunks.append(await reader.readexactly(size))
            await reader.readexactly(2)
        return b"".join(chunks)

    async def _write_response(self, writer, method, status, headers, body,
                              outcome):
        reason = STATUS_REASONS.get(status, "")
        lines = [f"HTTP/1.1 {status} {reason}"]
        for name, value in strip_hop_by_hop(headers):
            if name.lower() == "x-getter-cache":
                continue  # gateway owns this header
            lines.append(f"{name}: {value}")
        if outcome is not None:
            lines.append(f"X-Getter-Cache: {outcome}")
        lines.append(f"Content-Length: {len(body)}")
        lines.append("Connection: close")
        writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("iso-8859-1"))
        if method != "HEAD" and body and status not in (204, 304):
            writer.write(body)
        await writer.drain()

    # -- dispatch ------------------------------------------------------------------

    async def _dispatch(self, method, target, headers, body):
        split = urlsplit(target)
        path = split.path or "/"
        path_query = path + (f"?{split.query}" if split.query else "")

        if path == "/__getter" or path.startswith("/__getter/"):
            return self._gateway_endpoint(method, path)

        self._counters["requests"] += 1
        if method in ("GET", "HEAD"):
            return await self._handle_cacheable(
                method, path_query, headers, body
            )
        return await self._handle_bypass(method, path_query, headers, body)

    def _gateway_endpoint(self, method, path):
        if method not in ("GET", "HEAD"):
            return 405, [("Content-Type", "application/json")], \
                b'{"error":"method not allowed"}', None
        if path == "/__getter/health":
            payload = {"status": "ok", "breaker": self.breaker_state()}
            return 200, [("Content-Type", "application/json")], \
                json.dumps(payload).encode(), None
        if path == "/__getter/stats":
            return 200, [("Content-Type", "application/json")], \
                json.dumps(self.stats_snapshot()).encode(), None
        # Static dashboard under /__getter/ -> web/
        rel = path[len("/__getter/"):] if path.startswith("/__getter/") else ""
        rel = unquote(rel)
        if rel in ("", "/"):
            rel = "index.html"
        web_root = self.web_dir.resolve()
        candidate = (web_root / rel).resolve()
        if candidate != web_root and web_root not in candidate.parents:
            return 404, [("Content-Type", "application/json")], \
                b'{"error":"not found"}', None
        if candidate.is_dir():
            candidate = candidate / "index.html"
        if candidate.is_file():
            content_type = (
                mimetypes.guess_type(str(candidate))[0]
                or "application/octet-stream"
            )
            return 200, [("Content-Type", content_type)], \
                candidate.read_bytes(), None
        if rel == "index.html":
            return 200, [("Content-Type", "text/html; charset=utf-8")], \
                PLACEHOLDER_HTML.encode(), None
        return 404, [("Content-Type", "application/json")], \
            b'{"error":"not found"}', None

    # -- cacheable path ---------------------------------------------------------------

    def _freshness(self, entry: _EntryView):
        """Return 'fresh' | 'stale' | 'expired' for a cache entry."""
        if entry.stored_at is None:
            return "fresh"
        ttl = entry.ttl if entry.ttl is not None else self.base_ttl
        age = self._clock() - entry.stored_at
        if age < ttl:
            return "fresh"
        if age < ttl + ttl:  # SWR window = TTL (contract)
            return "stale"
        return "expired"

    async def _handle_cacheable(self, method, path_query, headers, body):
        key = f"{method} {path_query}"
        self._predictor_observe(path_query)
        entry = self._cache_get(key)
        freshness = self._freshness(entry) if entry is not None else None

        if entry is not None and freshness == "fresh":
            self._counters["hits"] += 1
            if key in self._prefetched_keys or entry.prefetched:
                self._counters["prefetch_hits"] += 1
                self._prefetched_keys.discard(key)
            result = FetchResult(entry.status, list(entry.headers), entry.body)
            self._maybe_prefetch(path_query)
            return result.status, result.headers, result.body, "HIT"

        if entry is not None and freshness == "stale":
            self._counters["stale"] += 1
            self._maybe_revalidate(key, method, path_query, headers)
            result = FetchResult(entry.status, list(entry.headers), entry.body)
            self._maybe_prefetch(path_query)
            return result.status, result.headers, result.body, "STALE"

        # Miss / expired: join an in-flight fetch if there is one.
        inflight = self._inflight.get(key)
        if inflight is not None:
            self._counters["coalesced"] += 1
            result = await asyncio.shield(inflight)
            self._maybe_prefetch(path_query)
            return result.status, result.headers, result.body, "COALESCED"

        if not self._breaker_allow():
            if entry is not None:  # breaker open: stale beats failing
                self._counters["stale"] += 1
                return entry.status, list(entry.headers), entry.body, "STALE"
            self._counters["breaker_rejects"] += 1
            return 503, [("Content-Type", "application/json")], \
                b'{"error":"circuit breaker open"}', "BREAKER"

        self._counters["misses"] += 1
        result = await self._fetch_coalesced(
            key, method, path_query, headers, body
        )
        self._maybe_prefetch(path_query)
        return result.status, result.headers, result.body, "MISS"

    async def _handle_bypass(self, method, path_query, headers, body):
        if not self._breaker_allow():
            self._counters["breaker_rejects"] += 1
            return 503, [("Content-Type", "application/json")], \
                b'{"error":"circuit breaker open"}', "BREAKER"
        self._counters["bypass"] += 1
        result = await self._fetch_upstream(method, path_query, headers, body)
        if 200 <= result.status < 400 and not result.error:
            for cached_method in ("GET", "HEAD"):
                key = f"{cached_method} {path_query}"
                existed = self._cache_get(key) is not None
                if self._cache_invalidate(key) and existed:
                    self._counters["invalidations"] += 1
                self._prefetched_keys.discard(key)
        return result.status, result.headers, result.body, "BYPASS"

    # -- fetching ------------------------------------------------------------------------

    def _register_inflight(self, key: str) -> asyncio.Future:
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._inflight[key] = future

        def _cleanup(_fut, _key=key):
            if self._inflight.get(_key) is _fut:
                del self._inflight[_key]

        future.add_done_callback(_cleanup)
        return future

    async def _fetch_coalesced(self, key, method, path_query, headers, body,
                               *, prefetched=False) -> FetchResult:
        """Leader fetch: registers the in-flight future waiters share."""
        future = self._register_inflight(key)
        try:
            result = await self._fetch_and_store(
                key, method, path_query, headers, body, prefetched=prefetched
            )
        except asyncio.CancelledError:
            if not future.done():
                future.cancel()
            raise
        except Exception:
            result = FetchResult(
                502, [("Content-Type", "application/json")],
                b'{"error":"upstream fetch failed"}', error=True,
            )
        if not future.done():
            future.set_result(result)
        return result

    async def _fetch_and_store(self, key, method, path_query, headers, body,
                               *, prefetched=False) -> FetchResult:
        existing = self._cache_get(key)
        result = await self._fetch_upstream(method, path_query, headers, body)
        if result.error or result.status != 200:
            return result
        directives = _parse_cache_control(result.headers)
        if "no-store" in directives or "private" in directives:
            if existing is not None:
                self._cache_invalidate(key)
                self._prefetched_keys.discard(key)
            return result
        ttl = None
        if existing is None and "max-age" in directives:
            try:
                ttl = float(directives["max-age"])  # seeds initial TTL
            except (TypeError, ValueError):
                ttl = None
        # On revalidation ttl=None lets the cache adapt TTL (contract:
        # unchanged x1.5 cap max, changed x0.5 floor min).
        self._cache_put(
            key, result.status, strip_hop_by_hop(result.headers),
            result.body, ttl=ttl, prefetched=prefetched,
        )
        if prefetched:
            self._prefetched_keys.add(key)
        return result

    async def _fetch_upstream(self, method, path_query, headers, body
                              ) -> FetchResult:
        self._counters["upstream_fetches"] += 1
        try:
            result = await asyncio.wait_for(
                self._fetch_upstream_inner(method, path_query, headers, body),
                timeout=self.upstream_timeout,
            )
        except (OSError, asyncio.TimeoutError, ConnectionError,
                asyncio.IncompleteReadError, ValueError):
            self._counters["upstream_errors"] += 1
            self._breaker_failure()
            return FetchResult(
                502, [("Content-Type", "application/json")],
                b'{"error":"upstream unavailable"}', error=True,
            )
        if result.status >= 500:
            self._counters["upstream_errors"] += 1
            self._breaker_failure()
        else:
            self._breaker_success()
        return result

    async def _fetch_upstream_inner(self, method, path_query, headers, body
                                    ) -> FetchResult:
        reader, writer = await asyncio.open_connection(
            self.upstream_host, self.upstream_port
        )
        try:
            forward = [
                (name, value)
                for name, value in strip_hop_by_hop(headers)
                if name.lower() != "host"
            ]
            host_header = self.upstream_host
            if ":" in host_header and not host_header.startswith("["):
                host_header = f"[{host_header}]"
            lines = [
                f"{method} {self.upstream_base_path}{path_query} HTTP/1.1",
                f"Host: {host_header}:{self.upstream_port}",
            ]
            lines += [f"{name}: {value}" for name, value in forward]
            if body or method in ("POST", "PUT", "PATCH"):
                lines.append(f"Content-Length: {len(body)}")
            lines.append("Connection: close")
            writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("iso-8859-1"))
            if body:
                writer.write(body)
            await writer.drain()

            head = await reader.readuntil(b"\r\n\r\n")
            head_lines = head.decode("iso-8859-1").split("\r\n")
            status = int(head_lines[0].split(" ", 2)[1])
            resp_headers: list[tuple[str, str]] = []
            for line in head_lines[1:]:
                if line and ":" in line:
                    name, value = line.split(":", 1)
                    resp_headers.append((name.strip(), value.strip()))
            header_map = {k.lower(): v for k, v in resp_headers}
            if method == "HEAD" or status in (204, 304):
                resp_body = b""
            elif "chunked" in header_map.get("transfer-encoding", "").lower():
                resp_body = await self._read_chunked(reader)
            elif "content-length" in header_map:
                length = int(header_map["content-length"])
                resp_body = await reader.readexactly(length) if length else b""
            else:
                resp_body = await reader.read()
            return FetchResult(status, resp_headers, resp_body)
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    # -- background work ---------------------------------------------------------------------

    def _spawn_background(self, coro) -> asyncio.Task:
        task = asyncio.get_running_loop().create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    def _maybe_revalidate(self, key, method, path_query, headers) -> None:
        if key in self._inflight:
            return  # single-flight: one revalidation per key
        if self.breaker_state() != "closed":
            return  # respect the breaker; stale keeps being served
        if not self._breaker_allow():
            return
        self._spawn_background(
            self._fetch_coalesced(key, method, path_query, headers, b"")
        )

    def _maybe_prefetch(self, path_query: str) -> None:
        if not self.prefetch_enabled or self.predictor is None:
            return
        if self.breaker_state() != "closed":
            return  # prefetch respects the breaker, never consumes a probe
        prediction = self._predictor_predict(path_query)
        if prediction is None:
            return
        next_path, probability = prediction
        if probability < PREFETCH_MIN_PROBABILITY or next_path == path_query:
            return
        if not next_path.startswith("/"):
            next_path = "/" + next_path
        if next_path.startswith("/__getter/"):
            return
        key = f"GET {next_path}"
        if key in self._inflight:
            return
        entry = self._cache_get(key)
        if entry is not None and self._freshness(entry) == "fresh":
            return
        if not self._breaker_allow():
            return
        self._counters["prefetches"] += 1
        self._spawn_background(
            self._fetch_coalesced(key, "GET", next_path, [], b"",
                                  prefetched=True)
        )


def _construct(cls, **kwargs):
    """Construct a slice A class tolerating kwarg-name variants."""
    try:
        return cls(**kwargs)
    except TypeError:
        pass
    positional = list(kwargs.values())
    for count in range(len(positional), -1, -1):
        try:
            return cls(*positional[:count])
        except TypeError:
            continue
    return cls()


def create_gateway(
    upstream_url: str,
    host: str = "127.0.0.1",
    port: int = 8787,
    *,
    base_ttl: float = 30.0,
    min_ttl: float = 2.0,
    max_ttl: float = 600.0,
    prefetch_enabled: bool = True,
    upstream_timeout: float = 5.0,
    web_dir=None,
) -> GatewayServer:
    """Build a gateway with the real slice A core modules (lazy import)."""
    try:
        from .breaker import CircuitBreaker
        from .cache import GetterCache
        from .predict import MarkovPredictor
    except ImportError as exc:
        raise RuntimeError(
            "Getter core modules (getter.cache / getter.breaker / "
            f"getter.predict) are not available yet: {exc}"
        ) from exc
    try:
        from .stats import Stats
        stats = _construct(Stats)
    except ImportError:
        stats = None
    cache = _construct(
        GetterCache, base_ttl=base_ttl, min_ttl=min_ttl, max_ttl=max_ttl
    )
    return GatewayServer(
        upstream_url,
        host,
        port,
        cache=cache,
        breaker=_construct(CircuitBreaker),
        predictor=_construct(MarkovPredictor),
        stats=stats,
        base_ttl=base_ttl,
        min_ttl=min_ttl,
        max_ttl=max_ttl,
        prefetch_enabled=prefetch_enabled,
        upstream_timeout=upstream_timeout,
        web_dir=web_dir,
    )

