# Getter Gateway

**Fetching, coalesced.** A smart API gateway that makes fetching fast:
100 identical requests become **1 upstream fetch**. Python stdlib asyncio,
zero dependencies.

Crazy Concepts "Future Stack" — GeltraxGT. Live dashboard (demo mode,
simulated data labelled): https://geltraxgt.github.io/getter-gateway/

![Dashboard, live mode against a local gateway](docs/screenshots/dashboard-live.png)
![Request coalescing visualised](docs/screenshots/coalescing-burst.gif)

## What it does

Getter sits as a reverse proxy in front of one upstream HTTP origin and
applies five ideas that production gateways and CDNs use, in one small
readable codebase:

1. **Request coalescing** — concurrent identical cacheable requests share
   one in-flight upstream fetch. The leader is `MISS`, waiters are
   `COALESCED`, everyone gets the same response. A failed fetch shares the
   same error outcome and caches nothing.
2. **Stale-while-revalidate cache** — fresh entries serve from cache
   (`HIT`); stale entries serve immediately (`STALE`) while exactly one
   background revalidation refreshes them.
3. **Predictive prefetch** — a first-order Markov model over observed
   request paths prefetches the likely next path when its probability is
   ≥ 0.5, so the real request lands on a warm cache.
4. **Adaptive TTL** — per-key TTL grows ×1.5 when revalidation finds the
   body unchanged, shrinks ×0.5 when it changed (bounded 2s–600s by
   default; upstream `max-age` seeds it, `no-store`/`private` honoured).
5. **Circuit breaker** — after 5 consecutive upstream failures the breaker
   opens: stale is served if available, otherwise fast 503 `BREAKER`
   instead of piling onto a dying upstream. Half-open probe after 10s.

Every response carries `X-Getter-Cache: HIT|STALE|MISS|COALESCED|BYPASS|BREAKER`
so clients can see exactly what happened. Only `GET`/`HEAD` 200s are
cached; writes bypass and invalidate the same path on success.

Plus **[SPEC.md](SPEC.md)**: an RFC-style specification of the Getter
Cache-Coherence Protocol (GCP/1.0) — `INV`/`ACK`/`HELLO`/`PING`/`PONG`
invalidation messages between gateway nodes, with versioning, epoch-on-
restart rules and retransmit. The message codec and node logic ship as a
tested in-process implementation (`getter/coherence.py`); multi-node
transport is specified, not shipped. It says so plainly, in the spec.

## Quickstart

```bash
git clone https://github.com/GeltraxGT/getter-gateway.git
cd getter-gateway

# Demo: built-in slow/counting upstream + gateway in front of it
python3 -m getter demo --port 8787
#   dashboard: http://127.0.0.1:8787/__getter/
#   stats:     http://127.0.0.1:8787/__getter/stats
curl -i http://127.0.0.1:8787/count   # MISS, then HIT

# Real upstream
python3 -m getter serve --upstream http://127.0.0.1:9000 --port 8787

# Benchmark vs a naive pass-through proxy
python3 bench/benchmark.py
```

## Benchmark — Getter vs naive proxy

One run on the recording machine (this VM), `python3 bench/benchmark.py`,
100 requests, upstream fixed 50 ms latency, IPv6 loopback:

| Workload | Contender | Upstream hits | p50 | p95 | Wall |
| --- | --- | ---: | ---: | ---: | ---: |
| Burst: 100 concurrent identical GETs | naive | 100 | 410 ms | 496 ms | 0.62 s |
| | **getter** | **1** | 683 ms | 767 ms | 0.99 s |
| Mixed: Zipf paths, 20 keys, 5 rounds | naive | 100 | 179 ms | 218 ms | 1.10 s |
| | **getter** | **16** | **21 ms** | **189 ms** | **0.59 s** |

Read this honestly: **upstream hits are the headline** — 100→1 on the
burst, 100→16 on mixed — and they were stable across repeated runs.
Absolute latencies on this VM are connection-churn-bound and varied
widely between runs (burst p50 for Getter ranged ~290–680 ms; in the run
above the coalesced waiters all wake together and it shows). Localhost
numbers, no real network, no TLS, upstream latency is a fixed sleep:
this is the shape of the win (upstream work avoided), not production
throughput. Methodology is printed by the benchmark itself.

## Architecture

```
clients ──▶ Getter Gateway ──▶ upstream origin
              │  coalescing in-flight map
              │  SWR cache + adaptive TTL
              │  Markov prefetcher
              │  circuit breaker
              └─ /__getter/stats · /__getter/health · /__getter/ dashboard
```

- `getter/cache.py` — SWR cache, adaptive TTL, cache-control parsing
- `getter/breaker.py` — circuit breaker (closed/open/half-open)
- `getter/predict.py` — Markov next-path predictor
- `getter/coherence.py` — GCP/1.0 codec, node, in-memory bus
- `getter/stats.py` — contract-schema counters
- `getter/server.py` — asyncio reverse proxy
- `getter/upstream.py` — demo upstream (slow/counting/mutable/flaky)
- `web/` — dashboard (live polling; labelled simulated demo mode)
- `bench/benchmark.py` — naive-vs-Getter harness
- `SPEC.md` — GCP/1.0 cache-coherence protocol
- `CONTRACT.md` — the binding build contract

## Tests

```bash
python3 -m unittest discover -s tests -v
```

147 tests: cache boundaries and adaptive TTL, breaker state machine,
predictor, coherence codec + two-node invalidation, real-socket server
tests (including 100 concurrent identical GETs = 1 upstream hit, 99
`COALESCED`), CLI, dashboard/bench contracts, and real-core integration.
CI runs Python 3.10 + 3.12.

## Honest limits

- **Single-node demo.** In-memory cache; restart loses it. Multi-node
  coherence is specified (SPEC.md) with an in-process reference
  implementation — no network transport ships.
- HTTP/1.1 only, `Connection: close` per response, no TLS termination,
  no authentication, no rate limiting, one upstream origin.
- Cache key is method+path+query verbatim; no `Vary` handling, no
  per-user variance — do not put personalised responses behind it.
- Prefetch prediction is a first-order Markov model over paths; it will
  sometimes prefetch wrong (bounded: only at p ≥ 0.5, never blocking).
- Benchmark numbers are localhost, single-machine, fixed-latency
  upstream. Upstream-hit reduction generalises; latencies don't.
- GCP/1.0 has no authentication or encryption (trusted segment only) —
  stated in the spec's security considerations.

## What it could become

- GCP/1.0 over real transport (TCP/UDP multicast) with the shipped node
  logic — a small fleet of gateways invalidating each other.
- HTTP/2 + keep-alive pooling, TLS termination, per-route policies.
- Negative caching, `Vary`-aware keys, stale-if-error windows per route.
- Prefetch budgets and cost-aware prediction; breaker per upstream path.
- A "getter" client library speaking coalescing hints to the gateway.

MIT licence. Built as Crazy Concepts "Future Stack" under GeltraxGT —
real PRs, real issues, honest numbers.
