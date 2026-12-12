"""Built-in demo upstream for Getter Gateway (stdlib asyncio only).

Deterministic, no external calls. Endpoints:

- ``GET /slow?ms=N``        sleep N ms, then ``{"ok": true, "ms": N}``
- ``GET /count``            increments a counter, ``{"count": n}``
- ``GET /item/<id>``        ``{"id": ..., "value": ...}``
- ``POST /item/<id>``       set value (JSON ``{"value": ...}`` or raw text)
- ``POST /flaky?fail=N``    arm: next N ``GET /flaky`` return 500
  (also ``POST /__upstream/flaky`` with JSON ``{"fail": N}`` or ``?fail=N``)
- ``GET /flaky``            500 while armed failures remain, else 200
- ``GET /echo``             reflects request method/path/headers/body as JSON
- ``GET /__upstream/stats`` ``{"hits": {path: n}, "total": n, "count": n}``
  (the stats endpoint itself is not counted, so reads are stable)
- any other ``GET /<path>`` 200 JSON ``{"ok": true, "path": ..., "hits": n}``
  (handy for prefetch/cache demos); ``?ms=N`` adds latency anywhere.

Header knob: ``X-Demo-Status: 500`` forces that response status
(without mutating state), handy for breaker/invalidation demos.
Cache-control knobs for demos/tests on JSON responses: ``?no_store=1``,
``?private=1``, ``?max_age=<seconds>``.
"""

from __future__ import annotations

import asyncio
import json
from http.client import responses as STATUS_REASONS
from urllib.parse import parse_qs, unquote, urlsplit

MAX_HEADER_BYTES = 64 * 1024
MAX_BODY_BYTES = 16 * 1024 * 1024


def _json_body(obj) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


class DemoUpstream:
    """A tiny deterministic HTTP/1.1 upstream server."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0):
        self.host = host
        self.port = port
        self.hits: dict[str, int] = {}
        self.count = 0
        self.items: dict[str, object] = {}
        self.flaky_remaining = 0
        self.flaky_attempts = 0
        self._server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task] = set()

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    async def start(self) -> "DemoUpstream":
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]
        return self

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

    close = stop

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    # -- HTTP plumbing -----------------------------------------------------

    async def _handle_client(self, reader, writer):
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        try:
            request = await self._read_request(reader)
            if request is None:
                return
            method, target, headers, body = request
            status, resp_headers, resp_body = await self._dispatch(
                method, target, headers, body
            )
            await self._write_response(
                writer, method, status, resp_headers, resp_body
            )
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception:  # never take the demo upstream down on one request
            try:
                await self._write_response(
                    writer, "GET", 500,
                    [("Content-Type", "application/json")],
                    _json_body({"error": "upstream internal error"}),
                )
            except Exception:
                pass
        finally:
            if task is not None:
                self._tasks.discard(task)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _read_request(self, reader):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            return None
        if len(head) > MAX_HEADER_BYTES:
            return None
        lines = head.decode("iso-8859-1").split("\r\n")
        parts = lines[0].split(" ", 2)
        if len(parts) != 3:
            return None
        method, target = parts[0].upper(), parts[1]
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
            length = int(header_map.get("content-length") or 0)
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
            size = int(line.strip().split(b";")[0] or b"0", 16)
            if size == 0:
                # consume trailers up to blank line
                while True:
                    trailer = await reader.readline()
                    if trailer in (b"\r\n", b"\n", b""):
                        break
                break
            total += size
            if total > MAX_BODY_BYTES:
                raise ValueError("body too large")
            chunks.append(await reader.readexactly(size))
            await reader.readexactly(2)  # CRLF
        return b"".join(chunks)

    async def _write_response(self, writer, method, status, headers, body):
        reason = STATUS_REASONS.get(status, "")
        lines = [f"HTTP/1.1 {status} {reason}"]
        for name, value in headers:
            if name.lower() in ("content-length", "connection"):
                continue
            lines.append(f"{name}: {value}")
        lines.append(f"Content-Length: {len(body)}")
        lines.append("Connection: close")
        head = ("\r\n".join(lines) + "\r\n\r\n").encode("iso-8859-1")
        writer.write(head)
        if method != "HEAD" and body:
            writer.write(body)
        await writer.drain()

    # -- endpoints ----------------------------------------------------------

    async def _dispatch(self, method, target, headers, body):
        split = urlsplit(target)
        path = unquote(split.path) or "/"
        query = parse_qs(split.query)

        def q(name, default=None):
            values = query.get(name)
            return values[0] if values else default

        if path != "/__upstream/stats":
            self.hits[path] = self.hits.get(path, 0) + 1

        ms = q("ms")
        if ms is not None and path != "/__upstream/stats":
            try:
                delay = max(0.0, min(float(ms), 60_000.0)) / 1000.0
            except ValueError:
                delay = 0.0
            if delay:
                await asyncio.sleep(delay)

        forced = {k.lower(): v for k, v in headers}.get("x-demo-status")
        if forced is not None:
            try:
                code = int(forced)
            except ValueError:
                code = 500
            return (
                code,
                [("Content-Type", "application/json"),
                 ("X-Upstream-Path", path)],
                _json_body({"ok": False, "forced_status": code}),
            )

        extra_headers: list[tuple[str, str]] = [("X-Upstream-Path", path)]
        if q("no_store") in ("1", "true"):
            extra_headers.append(("Cache-Control", "no-store"))
        elif q("private") in ("1", "true"):
            extra_headers.append(("Cache-Control", "private"))
        elif q("max_age") is not None:
            extra_headers.append(("Cache-Control", f"max-age={q('max_age')}"))

        def respond(status, obj, more_headers=()):
            return (
                status,
                [("Content-Type", "application/json")]
                + extra_headers
                + list(more_headers),
                _json_body(obj),
            )

        if path == "/__upstream/stats" and method in ("GET", "HEAD"):
            return respond(200, {
                "hits": dict(self.hits),
                "total": sum(self.hits.values()),
                "count": self.count,
                "flaky_remaining": self.flaky_remaining,
            })

        if path in ("/flaky", "/__upstream/flaky") and method == "POST":
            fail = q("fail")
            if fail is None and body:
                try:
                    fail = json.loads(body).get("fail")
                except (ValueError, AttributeError):
                    fail = None
            try:
                self.flaky_remaining = max(0, int(fail)) if fail is not None else 0
            except (TypeError, ValueError):
                return respond(400, {"error": "fail must be an integer"})
            return respond(200, {"armed": self.flaky_remaining})

        if path == "/flaky" and method in ("GET", "HEAD"):
            self.flaky_attempts += 1
            if self.flaky_remaining > 0:
                self.flaky_remaining -= 1
                return respond(500, {
                    "ok": False,
                    "error": "flaky failure",
                    "attempt": self.flaky_attempts,
                    "remaining": self.flaky_remaining,
                })
            return respond(200, {"ok": True, "attempt": self.flaky_attempts})

        if path == "/slow" and method in ("GET", "HEAD"):
            return respond(200, {"ok": True, "ms": float(ms) if ms else 0})

        if path == "/count" and method in ("GET", "HEAD"):
            self.count += 1
            return respond(200, {"count": self.count})

        if path.startswith("/item/"):
            item_id = path[len("/item/"):]
            if method in ("GET", "HEAD"):
                value = self.items.get(item_id, f"item-{item_id}")
                return respond(200, {"id": item_id, "value": value})
            if method in ("POST", "PUT", "PATCH"):
                value: object = body.decode("utf-8", "replace")
                if body:
                    try:
                        parsed = json.loads(body)
                    except ValueError:
                        parsed = None
                    if isinstance(parsed, dict) and "value" in parsed:
                        value = parsed["value"]
                self.items[item_id] = value
                return respond(200, {"id": item_id, "value": value})
            if method == "DELETE":
                self.items.pop(item_id, None)
                return respond(200, {"id": item_id, "deleted": True})

        if path == "/echo":
            return respond(
                200,
                {
                    "method": method,
                    "path": path,
                    "query": split.query,
                    "headers": {k.lower(): v for k, v in headers},
                    "body": body.decode("utf-8", "replace"),
                },
                # Hop-by-hop on purpose: a correct gateway strips this.
                more_headers=[("Keep-Alive", "timeout=5")],
            )

        if path == "/" and method in ("GET", "HEAD"):
            return respond(200, {
                "ok": True,
                "service": "getter-demo-upstream",
                "endpoints": [
                    "/slow?ms=N", "/count", "/item/<id>", "/flaky",
                    "/echo", "/__upstream/stats",
                ],
            })

        if method in ("GET", "HEAD"):
            return respond(200, {
                "ok": True, "path": path, "hits": self.hits.get(path, 0),
            })
        return respond(200, {"ok": True, "method": method, "path": path})


async def run_demo_upstream(host: str = "127.0.0.1", port: int = 0) -> DemoUpstream:
    """Start a demo upstream and return it (caller stops it)."""
    return await DemoUpstream(host, port).start()
