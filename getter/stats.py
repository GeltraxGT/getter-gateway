"""Gateway statistics (Getter Gateway core, slice A).

Implements the binding stats schema from CONTRACT.md. Counter names are
exact; :meth:`Stats.snapshot` emits every schema key so the dashboard
(and its clearly-labelled simulated demo data) consume one shape.

``hit_ratio`` is ``hits / requests`` (0.0 before any request): the share
of all requests served as fresh cache HITs. STALE serves are reported
separately in ``stale`` and do not inflate the ratio.

Two clocks: ``clock`` (monotonic) drives ``uptime_s``; ``wall_clock``
drives the ``ts`` epoch seconds on recent events. Both injectable.

Single-event-loop use; no locks (see cache.py).
"""

from __future__ import annotations

import time
from collections import deque
from typing import Callable, Dict, List

__all__ = ["Stats", "COUNTER_NAMES", "OUTCOMES", "MAX_RECENT"]

#: Counter names, exactly as named in the contract stats schema.
COUNTER_NAMES = (
    "requests",
    "hits",
    "stale",
    "misses",
    "coalesced",
    "bypass",
    "breaker_rejects",
    "upstream_fetches",
    "upstream_errors",
    "prefetches",
    "prefetch_hits",
    "invalidations",
)

#: Valid recent-event outcomes: the six X-Getter-Cache values.
OUTCOMES = ("HIT", "STALE", "MISS", "COALESCED", "BYPASS", "BREAKER")

#: Outcome -> counter incremented by record_request().
_OUTCOME_COUNTER = {
    "HIT": "hits",
    "STALE": "stale",
    "MISS": "misses",
    "COALESCED": "coalesced",
    "BYPASS": "bypass",
    "BREAKER": "breaker_rejects",
}

_BREAKER_STATES = ("closed", "open", "half_open")

MAX_RECENT = 50


class Stats:
    """Counters plus a bounded ring of recent request events."""

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._clock = clock
        self._wall_clock = wall_clock
        self._started_at = clock()
        self._counters: Dict[str, int] = {name: 0 for name in COUNTER_NAMES}
        self._recent: deque = deque(maxlen=MAX_RECENT)

    # -- counters -------------------------------------------------------

    def increment(self, name: str, amount: int = 1) -> int:
        """Increment counter ``name``; returns its new value.

        Raises ``KeyError`` for a name outside the contract schema so a
        typo fails loudly instead of silently inventing a counter the
        dashboard will never read.
        """
        if name not in self._counters:
            raise KeyError("unknown stats counter: %r" % (name,))
        self._counters[name] += amount
        return self._counters[name]

    def counter(self, name: str) -> int:
        if name not in self._counters:
            raise KeyError("unknown stats counter: %r" % (name,))
        return self._counters[name]

    def __getattr__(self, name: str) -> int:
        # stats.hits, stats.requests, ... as read-only conveniences.
        counters = self.__dict__.get("_counters", {})
        if name in counters:
            return counters[name]
        raise AttributeError(name)

    # -- events ---------------------------------------------------------

    @staticmethod
    def _normalise_outcome(outcome: str) -> str:
        normalised = str(outcome).strip().upper()
        if normalised not in OUTCOMES:
            raise ValueError(
                "unknown outcome %r (expected one of %s)"
                % (outcome, ", ".join(OUTCOMES))
            )
        return normalised

    def record_event(self, path: str, outcome: str, latency_ms: float) -> dict:
        """Append one event to the recent ring (last 50 kept).

        Only the ring is touched; counters are incremented separately
        (see :meth:`increment`, or :meth:`record_request` for both).
        Returns the stored event dict.
        """
        event = {
            "ts": self._wall_clock(),
            "path": path,
            "outcome": self._normalise_outcome(outcome),
            "latency_ms": float(latency_ms),
        }
        self._recent.append(event)
        return event

    def record_request(self, path: str, outcome: str, latency_ms: float) -> dict:
        """Record a served request: ``requests`` + outcome counter + event."""
        normalised = self._normalise_outcome(outcome)
        self.increment("requests")
        self.increment(_OUTCOME_COUNTER[normalised])
        return self.record_event(path, normalised, latency_ms)

    @property
    def recent(self) -> List[dict]:
        """Copy of the recent-event ring, oldest first."""
        return [dict(event) for event in self._recent]

    # -- snapshot -------------------------------------------------------

    @property
    def hit_ratio(self) -> float:
        requests = self._counters["requests"]
        if requests == 0:
            return 0.0
        return self._counters["hits"] / requests

    @property
    def uptime_s(self) -> float:
        return max(0.0, self._clock() - self._started_at)

    def snapshot(
        self,
        cache_entries: int = 0,
        cache_bytes: int = 0,
        breaker_state: str = "closed",
    ) -> dict:
        """Full contract-schema stats dict, ready to JSON-encode."""
        if breaker_state not in _BREAKER_STATES:
            raise ValueError("unknown breaker state: %r" % (breaker_state,))
        snap: Dict[str, object] = dict(self._counters)
        snap["cache_entries"] = int(cache_entries)
        snap["cache_bytes"] = int(cache_bytes)
        snap["breaker_state"] = breaker_state
        snap["hit_ratio"] = self.hit_ratio
        snap["uptime_s"] = self.uptime_s
        snap["recent"] = self.recent
        return snap

    def reset(self) -> None:
        """Zero counters and clear events; uptime restarts from now."""
        for name in self._counters:
            self._counters[name] = 0
        self._recent.clear()
        self._started_at = self._clock()
