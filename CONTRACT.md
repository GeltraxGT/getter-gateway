# Getter Gateway — Binding Contract

Crazy Concepts "Future Stack". GeltraxGT only. Python stdlib only (asyncio),
no third-party dependencies. Honest labelling everywhere: single-node demo,
in-memory cache, localhost benchmark numbers.

## Product

A smart API gateway that makes fetching fast, sitting as a reverse proxy in
front of one upstream HTTP origin:

1. **Request coalescing** — N concurrent identical cacheable requests cause
   exactly 1 upstream fetch; the rest wait and share the response.
2. **Stale-while-revalidate (SWR) cache** — fresh entries served from cache;
   stale entries served immediately while one background revalidation runs.
3. **Predictive prefetch** — a first-order Markov model over observed request
   paths predicts likely next paths and prefetches them into cache.
4. **Adaptive TTL** — per-key TTL adapts to observed change rate and hit
   rate, bounded by configured min/max.
5. **Circuit breaker** — after consecutive upstream failures the breaker
   opens, requests fail fast (or serve stale if available), half-open probe
   after cooldown.

Plus `SPEC.md`: an RFC-style specification of the Getter Cache-Coherence
Protocol (GCP/1.0) — invalidation messages between gateway nodes — with a
small tested in-process implementation of the message codec and node logic.
Multi-node transport is specified, not shipped; say so plainly.

## HTTP behaviour (binding)

- Cacheable: `GET` and `HEAD` only. Other methods are proxied uncached
  (`X-Getter-Cache: BYPASS`) and invalidate the same path's cached entry on
  2xx/3xx upstream response.
- Cache key: `METHOD + path + "?" + query` (path/query verbatim).
- Every proxied response carries `X-Getter-Cache` with exactly one of:
  `HIT` (fresh cache), `STALE` (stale served, revalidation running),
  `MISS` (fetched upstream by this request), `COALESCED` (waited on an
  in-flight identical fetch), `BYPASS` (uncacheable method),
  `BREAKER` (circuit open, no stale available, gateway-generated 503).
- Only upstream 200 responses are cached. `Cache-Control: no-store` /
  `private` from upstream is honoured (not cached). Upstream `max-age`
  seeds the initial TTL when present.
- Gateway endpoints (never proxied, never cached):
  - `GET /__getter/health` → `{"status":"ok","breaker":<state>}`
  - `GET /__getter/stats` → stats JSON (schema below)
  - `GET /__getter/` → dashboard (`web/index.html`); static assets under
    `/__getter/` map to `web/`.
- Hop-by-hop headers (`Connection`, `Keep-Alive`, `Transfer-Encoding`,
  `TE`, `Trailer`, `Upgrade`, `Proxy-*`) are stripped both ways.
  `Content-Length` is recomputed. Request bodies are forwarded verbatim.

## Stats schema (binding)

`GET /__getter/stats` returns JSON with at least:
`requests`, `hits`, `stale`, `misses`, `coalesced`, `bypass`, `breaker_rejects`,
`upstream_fetches`, `upstream_errors`, `prefetches`, `prefetch_hits`,
`invalidations`, `cache_entries`, `cache_bytes`, `breaker_state`
(`closed|open|half_open`), `hit_ratio` (0..1), `uptime_s`, and
`recent` (list of last ≤50 events: `{ts, path, outcome, latency_ms}`).
Dashboard consumes exactly this; demo mode (GitHub Pages, no gateway) uses
clearly-labelled simulated data with the same schema.

## Core semantics (binding)

- **Coalescing:** in-flight map key → asyncio.Future. First requester
  fetches; identical concurrent requesters await the same future and are
  counted `coalesced`. A failed fetch propagates the same error outcome to
  all waiters and caches nothing.
- **SWR:** entry age < TTL → HIT. TTL ≤ age < TTL+SWR window → STALE +
  exactly one background revalidation per key (coalesced with foreground
  fetches). Age ≥ TTL+SWR → treated as miss (foreground fetch, coalesced).
- **Adaptive TTL:** on revalidation, if body unchanged TTL grows ×1.5
  (cap `max_ttl`); if changed TTL shrinks ×0.5 (floor `min_ttl`).
  Defaults: base 30s, min 2s, max 600s, SWR window = TTL.
- **Circuit breaker:** opens after 5 consecutive upstream errors
  (connect error, timeout, or 5xx). Open: serve STALE if any entry exists
  (even past SWR), else 503 `BREAKER`. After 10s cooldown, half-open:
  one probe allowed; success closes, failure re-opens. All thresholds
  configurable.
- **Prefetch:** Markov transitions path→path counted on cacheable requests;
  after serving, if top predicted next path has probability ≥ 0.5 and is
  not fresh in cache and not in flight, prefetch it in background
  (counted; a later HIT on a prefetched entry counts `prefetch_hits`).
  Prefetch never blocks the triggering response and respects the breaker.
- **Coherence (GCP/1.0):** message types `INV` (invalidate key, with
  version), `ACK`, `HELLO` (node join, with epoch), `PING`/`PONG`.
  JSON-lines encoding, one message per line, fields per SPEC.md.
  `getter/coherence.py` implements codec + `CoherenceNode` (apply INV →
  drop entry if version newer; emit INV on local invalidation) tested
  in-process with two nodes wired by an in-memory bus. No network
  transport shipped.

## CLI (binding)

- `getter serve --upstream http://host:port [--port 8787] [--host 127.0.0.1]
  [--base-ttl 30] [--min-ttl 2] [--max-ttl 600] [--no-prefetch]`
- `getter demo [--port 8787]` — starts a built-in demo upstream (slow,
  counting, mutable endpoints) plus the gateway in front of it.
- `getter bench [--requests N] [--concurrency C]` — runs the benchmark
  (also runnable as `python3 bench/benchmark.py`).
- Exit codes: 0 ok, 2 usage/refusal, 1 runtime error.
- `bin/getter` executable wrapper; `python3 -m getter` equivalent.

## Benchmark (binding, honest)

`bench/benchmark.py` compares Getter vs a naive pass-through proxy
(included in the harness, same asyncio stack, no cache/coalescing) against
the same local upstream with fixed artificial latency (default 50 ms):
workloads (a) burst: 100 concurrent identical GETs; (b) mixed: Zipf-ish
paths, repeated rounds. Reports upstream hits, p50/p95 latency, wall time,
for both. Methodology + localhost caveat printed and in README. Numbers in
README must come from an actual run on the recording machine, labelled as
such. Reproducible via one command.

## Slice ownership

- **A (core):** `getter/cache.py`, `getter/breaker.py`, `getter/predict.py`,
  `getter/coherence.py`, `getter/stats.py`, tests for each.
- **B (server):** `getter/server.py`, `getter/upstream.py` (demo upstream),
  `getter/cli.py`, `getter/__main__.py`, `bin/getter`, server/CLI tests.
- **C (surface):** `web/` dashboard, `SPEC.md`, `bench/benchmark.py`,
  web/bench contract tests.

Workers branch from main in clones `~/workspace/getter-gateway-a/-b/-c`,
commit locally as GeltraxGT; coordinator pushes via GT API helper, opens
PRs, merges only after green CI (Python 3.10 + 3.12, unittest), closes
issues on merge. Integration PR: benchmark results, screenshots/GIF,
full README, Pages deploy.

## Verification bar

Fresh clone: full unittest suite green; `getter demo` smoke (coalescing:
100 concurrent identical → 1 upstream hit, asserted); benchmark runs and
prints both columns; dashboard error-free in headless Chromium (live mode
against local gateway + demo mode static); CI green on final main;
Pages 200. Honest limits in README: single-node, in-memory, HTTP/1.1,
no TLS termination, no auth, localhost numbers, coherence transport
specified not shipped.
