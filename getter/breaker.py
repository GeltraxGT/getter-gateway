"""Circuit breaker for the upstream origin (Getter Gateway core, slice A).

Semantics (CONTRACT.md, binding): the breaker opens after 5 consecutive
upstream errors (connect error, timeout, or 5xx — classification is the
caller's job; this class only counts). While open, :meth:`allow` is
False and the server serves stale if it can, else fails fast with 503.
After a 10s cooldown the breaker is half-open: exactly one probe request
is allowed through; its success closes the breaker, its failure
re-opens it for another cooldown. All thresholds are configurable.

State transitions out of ``open`` are lazy: they happen when ``state``
or ``allow`` is next consulted after the cooldown has elapsed, so no
timer task is needed. Single-event-loop use; no locks (see cache.py).
"""

from __future__ import annotations

import time
from typing import Callable

__all__ = ["CircuitBreaker", "CLOSED", "OPEN", "HALF_OPEN"]

CLOSED = "closed"
OPEN = "open"
HALF_OPEN = "half_open"


class CircuitBreaker:
    """Consecutive-failure circuit breaker with a single half-open probe."""

    def __init__(
        self,
        failure_threshold: int = 5,
        cooldown_s: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if cooldown_s < 0:
            raise ValueError("cooldown_s must be >= 0")
        self.failure_threshold = int(failure_threshold)
        self.cooldown_s = float(cooldown_s)
        self._clock = clock
        self._state = CLOSED
        self._consecutive_failures = 0
        self._opened_at: float = 0.0
        self._probe_in_flight = False

    # -- state ----------------------------------------------------------

    @property
    def state(self) -> str:
        """'closed', 'open' or 'half_open' (cooldown applied lazily)."""
        if self._state == OPEN and self._cooldown_elapsed():
            self._state = HALF_OPEN
            self._probe_in_flight = False
        return self._state

    @property
    def consecutive_failures(self) -> int:
        return self._consecutive_failures

    def _cooldown_elapsed(self) -> bool:
        return (self._clock() - self._opened_at) >= self.cooldown_s

    # -- gating ---------------------------------------------------------

    def allow(self) -> bool:
        """True if a request may go upstream now.

        Closed: always. Open: never (until cooldown, which flips the
        breaker to half-open). Half-open: only the first caller — the
        probe — is allowed; concurrent callers are refused until the
        probe's outcome is recorded.
        """
        state = self.state  # applies the lazy cooldown transition
        if state == CLOSED:
            return True
        if state == OPEN:
            return False
        # half_open: single-probe semantics
        if self._probe_in_flight:
            return False
        self._probe_in_flight = True
        return True

    # -- outcomes -------------------------------------------------------

    def record_success(self) -> None:
        """An upstream success: close the breaker, reset the counter."""
        self._state = CLOSED
        self._consecutive_failures = 0
        self._probe_in_flight = False

    def record_failure(self) -> None:
        """An upstream failure (connect error, timeout, or 5xx).

        Closed: count it; reaching the threshold opens the breaker.
        Half-open: the probe failed — re-open for another cooldown.
        Open: a straggler from before the breaker opened; counted for
        visibility but it does not extend the current cooldown.
        """
        self._consecutive_failures += 1
        state = self.state
        if state == HALF_OPEN:
            self._open()
        elif state == CLOSED and (
            self._consecutive_failures >= self.failure_threshold
        ):
            self._open()

    def _open(self) -> None:
        self._state = OPEN
        self._opened_at = self._clock()
        self._probe_in_flight = False

    def reset(self) -> None:
        """Force the breaker closed with a zeroed failure counter."""
        self._state = CLOSED
        self._consecutive_failures = 0
        self._probe_in_flight = False
