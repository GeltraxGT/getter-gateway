"""Predictive prefetch model (Getter Gateway core, slice A).

A first-order Markov chain over observed request paths: every cacheable
request path is fed to :meth:`MarkovPredictor.observe`, which counts the
transition from the previously observed path. :meth:`predict` returns
the most likely next path after a given path and its empirical
probability; the server prefetches it when the probability is >= 0.5
(contract threshold), it is not fresh in cache, and it is not already
in flight. This module only models — it never fetches.

Self-transitions (same path twice in a row) are counted: they are real
observations, and the server's fresh-in-cache check already suppresses
pointless prefetches of the page just served.

Single-event-loop use; no locks (see cache.py).
"""

from __future__ import annotations

from collections import Counter, defaultdict
from typing import Dict, Optional, Tuple

__all__ = ["MarkovPredictor"]


class MarkovPredictor:
    """First-order Markov transition counter over request paths."""

    def __init__(self) -> None:
        self._transitions: Dict[str, Counter] = defaultdict(Counter)
        self._previous: Optional[str] = None
        self._observations = 0

    @property
    def last_path(self) -> Optional[str]:
        """Most recently observed path, or None before any observation."""
        return self._previous

    @property
    def observations(self) -> int:
        return self._observations

    def observe(self, path: str) -> None:
        """Record a request for ``path`` (transition from previous path)."""
        if self._previous is not None:
            self._transitions[self._previous][path] += 1
        self._previous = path
        self._observations += 1

    def probabilities(self, path: str) -> Dict[str, float]:
        """Empirical next-path probabilities after ``path`` ({} if none)."""
        counts = self._transitions.get(path)
        if not counts:
            return {}
        total = sum(counts.values())
        return {next_path: count / total for next_path, count in counts.items()}

    def predict(
        self, path: Optional[str] = None
    ) -> Optional[Tuple[str, float]]:
        """Most likely next path after ``path`` and its probability.

        ``path`` defaults to the last observed path. Returns ``None``
        when no transition out of ``path`` has ever been observed. Ties
        break deterministically toward the lexicographically smallest
        path so behaviour is reproducible in tests and benchmarks.
        """
        if path is None:
            path = self._previous
        if path is None:
            return None
        counts = self._transitions.get(path)
        if not counts:
            return None
        total = sum(counts.values())
        best_path, best_count = min(
            counts.items(), key=lambda item: (-item[1], item[0])
        )
        return best_path, best_count / total

    def should_prefetch(
        self, path: Optional[str] = None, threshold: float = 0.5
    ) -> bool:
        """True when the top prediction after ``path`` meets ``threshold``.

        The contract threshold is >= 0.5 (inclusive). Cache-freshness and
        in-flight checks are the server's job, not the model's.
        """
        prediction = self.predict(path)
        return prediction is not None and prediction[1] >= threshold

    def reset(self) -> None:
        self._transitions.clear()
        self._previous = None
        self._observations = 0
