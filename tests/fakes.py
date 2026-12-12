"""Test-only fakes for the slice A core interfaces.

These implement, minimally, the interfaces getter/server.py assumes from
slice A (cache/breaker/predict/stats) so the server tests pass standalone
before slice A merges. They are NOT shipped implementations; integration
swaps in the real modules via create_gateway().
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@dataclass
class FakeCacheEntry:
    status: int
    headers: list
    body: bytes
    stored_at: float
    ttl: float
    prefetched: bool = False


class FakeCache:
    """GetterCache interface: get/put/invalidate/__len__/total_bytes.

    Adaptive TTL per contract: on revalidation, unchanged body grows TTL
    x1.5 (cap max_ttl), changed body shrinks x0.5 (floor min_ttl).
    """

    def __init__(self, base_ttl=30.0, min_ttl=2.0, max_ttl=600.0, clock=None):
        self.base_ttl = base_ttl
        self.min_ttl = min_ttl
        self.max_ttl = max_ttl
        self._clock = clock or time.monotonic
        self._entries: dict[str, FakeCacheEntry] = {}

    def get(self, key):
        return self._entries.get(key)

    def put(self, key, status, headers, body, ttl=None, prefetched=False):
        existing = self._entries.get(key)
        if existing is not None and ttl is None:
            if existing.body == body:
                new_ttl = min(existing.ttl * 1.5, self.max_ttl)
            else:
                new_ttl = max(existing.ttl * 0.5, self.min_ttl)
        elif ttl is not None:
            new_ttl = max(self.min_ttl, min(float(ttl), self.max_ttl))
        else:
            new_ttl = self.base_ttl
        entry = FakeCacheEntry(
            status=status,
            headers=list(headers),
            body=body,
            stored_at=self._clock(),
            ttl=new_ttl,
            prefetched=prefetched or (existing.prefetched if existing else False),
        )
        self._entries[key] = entry
        return entry

    def invalidate(self, key) -> bool:
        return self._entries.pop(key, None) is not None

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def total_bytes(self) -> int:
        return sum(len(e.body) for e in self._entries.values())


class FakeBreaker:
    """CircuitBreaker interface: state/allow_request/record_*."""

    def __init__(self, failure_threshold=5, cooldown_s=10.0, clock=None):
        self.failure_threshold = failure_threshold
        self.cooldown_s = cooldown_s
        self._clock = clock or time.monotonic
        self._state = "closed"
        self._failures = 0
        self._opened_at = None
        self._probe_in_flight = False

    @property
    def state(self) -> str:
        if (
            self._state == "open"
            and self._opened_at is not None
            and self._clock() - self._opened_at >= self.cooldown_s
        ):
            return "half_open"
        return self._state

    @property
    def failures(self) -> int:
        return self._failures

    def allow_request(self) -> bool:
        state = self.state
        if state == "closed":
            return True
        if state == "open":
            return False
        if self._probe_in_flight:
            return False
        self._probe_in_flight = True
        return True

    def record_success(self) -> None:
        self._failures = 0
        self._state = "closed"
        self._probe_in_flight = False
        self._opened_at = None

    def record_failure(self) -> None:
        self._failures += 1
        was_probe = self._probe_in_flight
        self._probe_in_flight = False
        if was_probe or self._failures >= self.failure_threshold:
            self._state = "open"
            self._opened_at = self._clock()


class FakePredictor:
    """MarkovPredictor interface: observe(path)/predict(path)."""

    def __init__(self):
        self._transitions: dict[str, dict[str, int]] = {}
        self._last = None

    def observe(self, path) -> None:
        if self._last is not None and self._last != path:
            bucket = self._transitions.setdefault(self._last, {})
            bucket[path] = bucket.get(path, 0) + 1
        self._last = path

    def predict(self, path):
        bucket = self._transitions.get(path)
        if not bucket:
            return None
        total = sum(bucket.values())
        nxt, count = max(bucket.items(), key=lambda item: item[1])
        return nxt, count / total


@dataclass
class FakeStats:
    """Stats interface: record(path, outcome, latency_ms)."""

    events: list = field(default_factory=list)

    def record(self, path, outcome, latency_ms) -> None:
        self.events.append(
            {"path": path, "outcome": outcome, "latency_ms": latency_ms}
        )
