"""In-memory SWR cache with adaptive TTL (Getter Gateway core, slice A).

Semantics (CONTRACT.md, binding):

- Fresh:   age < TTL                       -> serve HIT
- Stale:   TTL <= age < TTL + SWR window   -> serve STALE, revalidate in bg
- Expired: age >= TTL + SWR window         -> treated as a miss
- The SWR window equals the entry's TTL, so the stale window ends at 2*TTL.
- Adaptive TTL: on revalidation an unchanged body grows the TTL x1.5
  (capped at ``max_ttl``); a changed body shrinks it x0.5 (floored at
  ``min_ttl``). Defaults: base 30s, min 2s, max 600s.
- Only upstream 200 responses are cached. ``Cache-Control: no-store`` and
  ``private`` are honoured (never stored); upstream ``max-age`` seeds the
  initial TTL when present.

Concurrency: this cache is designed for a single asyncio event loop. All
operations are synchronous and never await, so each call is atomic with
respect to other tasks on the same loop; no locks are needed (or taken).
It is *not* safe to share one instance across threads without external
locking.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Tuple

__all__ = ["CacheEntry", "GetterCache", "parse_cache_control"]

FRESH = "fresh"
STALE = "stale"
EXPIRED = "expired"


@dataclass
class CacheEntry:
    """One cached upstream response."""

    status: int
    headers: Dict[str, str]
    body: bytes
    stored_at: float
    ttl: float
    version: int = 1
    prefetched: bool = False

    def age(self, now: float) -> float:
        """Seconds since the entry was stored (never negative)."""
        return max(0.0, now - self.stored_at)

    @property
    def swr_window(self) -> float:
        """Stale-while-revalidate window; per contract it equals the TTL."""
        return self.ttl

    def freshness(self, now: float) -> str:
        """Return 'fresh', 'stale' or 'expired' for this entry at ``now``."""
        age = self.age(now)
        if age < self.ttl:
            return FRESH
        if age < self.ttl + self.swr_window:
            return STALE
        return EXPIRED


def _header_value(headers: Dict[str, str], name: str) -> Optional[str]:
    """Case-insensitive header lookup."""
    lname = name.lower()
    for key, value in headers.items():
        if key.lower() == lname:
            return value
    return None


def parse_cache_control(headers_or_value) -> Dict[str, object]:
    """Parse a ``Cache-Control`` header into a small directive dict.

    Accepts either a headers mapping (looked up case-insensitively) or the
    raw header value (or ``None``). Returns::

        {"no_store": bool, "private": bool, "max_age": int | None}

    Malformed directives (e.g. ``max-age=abc`` or a negative max-age) are
    ignored rather than raising: a broken upstream header must not break
    the gateway. ``s-maxage`` is deliberately not honoured; the contract
    names ``max-age`` only.
    """
    if headers_or_value is None:
        value = None
    elif isinstance(headers_or_value, dict):
        value = _header_value(headers_or_value, "cache-control")
    else:
        value = str(headers_or_value)

    result: Dict[str, object] = {
        "no_store": False,
        "private": False,
        "max_age": None,
    }
    if not value:
        return result
    for raw_directive in value.split(","):
        directive = raw_directive.strip().lower()
        if not directive:
            continue
        if directive == "no-store":
            result["no_store"] = True
        elif directive == "private" or directive.startswith("private="):
            result["private"] = True
        elif directive.startswith("max-age="):
            raw_age = directive[len("max-age="):].strip().strip('"')
            try:
                age = int(raw_age)
            except ValueError:
                continue
            if age >= 0:
                result["max_age"] = age
    return result


class GetterCache:
    """SWR cache keyed by ``METHOD + path + "?" + query`` (caller's key).

    ``clock`` is injectable for tests; it must return monotonic seconds.
    """

    def __init__(
        self,
        base_ttl: float = 30.0,
        min_ttl: float = 2.0,
        max_ttl: float = 600.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if base_ttl <= 0:
            raise ValueError("base_ttl must be positive")
        if min_ttl <= 0:
            raise ValueError("min_ttl must be positive")
        if max_ttl < min_ttl:
            raise ValueError("max_ttl must be >= min_ttl")
        self.base_ttl = float(base_ttl)
        self.min_ttl = float(min_ttl)
        self.max_ttl = float(max_ttl)
        self._clock = clock
        self._entries: Dict[str, CacheEntry] = {}
        # Per-key adaptive TTL memory. Kept separately from entries so the
        # adapted TTL survives the store that follows a revalidation (and
        # an invalidation) instead of resetting to base_ttl every time.
        self._adaptive_ttl: Dict[str, float] = {}

    # -- lookup ---------------------------------------------------------

    def get(self, key: str) -> Tuple[Optional[CacheEntry], Optional[str]]:
        """Return ``(entry, freshness)`` or ``(None, None)`` if absent.

        Expired entries are still returned (freshness ``'expired'``): the
        circuit-breaker path serves any entry, even past SWR, rather than
        failing. Callers that want miss semantics check the freshness.
        """
        entry = self._entries.get(key)
        if entry is None:
            return None, None
        return entry, entry.freshness(self._clock())

    def peek(self, key: str) -> Optional[CacheEntry]:
        """Return the raw entry regardless of freshness, or ``None``."""
        return self._entries.get(key)

    def is_fresh(self, key: str) -> bool:
        entry, freshness = self.get(key)
        return entry is not None and freshness == FRESH

    def __contains__(self, key: str) -> bool:
        return key in self._entries

    def __len__(self) -> int:
        return len(self._entries)

    # -- store ----------------------------------------------------------

    def put(
        self,
        key: str,
        status: int,
        headers: Dict[str, str],
        body: bytes,
        ttl: Optional[float] = None,
        version: Optional[int] = None,
        prefetched: bool = False,
    ) -> Optional[CacheEntry]:
        """Store a response, honouring the contract's caching rules.

        Returns the stored entry, or ``None`` when the response must not
        be cached (non-200 status, ``no-store`` or ``private``). A
        ``no-store``/``private`` response also drops any existing entry
        for the key: the upstream has said this content must not be held.

        TTL resolution order: explicit ``ttl``, else upstream ``max-age``,
        else the key's adapted TTL, else ``base_ttl``. The result is
        capped at ``max_ttl``; a ``max-age=0`` is honoured as 0 (entry is
        immediately expired) rather than floored to ``min_ttl``, which
        bounds adaptation only.
        """
        directives = parse_cache_control(headers)
        if directives["no_store"] or directives["private"]:
            self._entries.pop(key, None)
            return None
        if status != 200:
            return None

        if ttl is not None:
            resolved_ttl = float(ttl)
        elif directives["max_age"] is not None:
            resolved_ttl = float(directives["max_age"])  # type: ignore[arg-type]
        elif key in self._adaptive_ttl:
            resolved_ttl = self._adaptive_ttl[key]
        else:
            resolved_ttl = self.base_ttl
        resolved_ttl = max(0.0, min(resolved_ttl, self.max_ttl))

        existing = self._entries.get(key)
        if version is None:
            version = (existing.version + 1) if existing is not None else 1

        entry = CacheEntry(
            status=status,
            headers=dict(headers) if headers else {},
            body=body.encode("utf-8") if isinstance(body, str) else bytes(body),
            stored_at=self._clock(),
            ttl=resolved_ttl,
            version=version,
            prefetched=prefetched,
        )
        self._entries[key] = entry
        return entry

    # -- adaptive TTL ---------------------------------------------------

    def note_revalidation(self, key: str, changed: bool) -> float:
        """Adapt ``key``'s TTL after a revalidation; return the new TTL.

        Unchanged body: TTL x1.5, capped at ``max_ttl``. Changed body:
        TTL x0.5, floored at ``min_ttl``. Works whether called before the
        revalidated response is stored (the adapted value is remembered
        and the next :meth:`put` picks it up) or after (the live entry is
        adjusted in place).
        """
        entry = self._entries.get(key)
        if entry is not None:
            current = entry.ttl
        else:
            current = self._adaptive_ttl.get(key, self.base_ttl)
        if changed:
            adapted = max(self.min_ttl, current * 0.5)
        else:
            adapted = min(self.max_ttl, current * 1.5)
        self._adaptive_ttl[key] = adapted
        if entry is not None:
            entry.ttl = adapted
        return adapted

    def adaptive_ttl(self, key: str) -> float:
        """The TTL a fresh store for ``key`` would use absent max-age."""
        entry = self._entries.get(key)
        if entry is not None:
            return entry.ttl
        return self._adaptive_ttl.get(key, self.base_ttl)

    # -- invalidation / stats -------------------------------------------

    def invalidate(self, key: str) -> bool:
        """Drop ``key``'s entry. Returns True if one was present."""
        return self._entries.pop(key, None) is not None

    def clear(self) -> None:
        self._entries.clear()
        self._adaptive_ttl.clear()

    @property
    def entries(self) -> int:
        """Number of entries currently held (stats ``cache_entries``)."""
        return len(self._entries)

    @property
    def total_bytes(self) -> int:
        """Sum of cached body sizes (stats ``cache_bytes``)."""
        return sum(len(entry.body) for entry in self._entries.values())

    def keys(self):
        return list(self._entries.keys())
