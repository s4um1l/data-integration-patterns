"""Failure injection for simulating unreliable distributed systems."""

from __future__ import annotations

import random


class SimulatedCrash(Exception):
    """Process crashed between two operations."""


class SimulatedTimeout(Exception):
    """Operation timed out."""


class SimulatedNetworkError(Exception):
    """Network call failed."""


_FAILURE_TYPES = [SimulatedCrash, SimulatedTimeout, SimulatedNetworkError]


class FailureInjector:
    """Injects random failures at a configurable rate.

    This is what makes the early chapters painful: with a 5% failure rate,
    ~5% of orders will have inconsistent state between the database and
    downstream consumers.
    """

    def __init__(self, failure_rate: float = 0.05, seed: int | None = None):
        self._failure_rate = failure_rate
        self._rng = random.Random(seed)
        self.total_calls = 0
        self.total_failures = 0

    def maybe_fail(self, operation: str = "operation") -> None:
        """Raise a random simulated failure with probability = failure_rate.

        Call this between two operations that should be atomic but aren't
        (e.g., between a DB write and an event publish).
        """
        self.total_calls += 1
        if self._rng.random() < self._failure_rate:
            self.total_failures += 1
            exc_cls = self._rng.choice(_FAILURE_TYPES)
            raise exc_cls(f"Simulated failure during {operation}")

    @property
    def failure_rate(self) -> float:
        return self._failure_rate

    @failure_rate.setter
    def failure_rate(self, value: float) -> None:
        self._failure_rate = max(0.0, min(1.0, value))

    @property
    def actual_rate(self) -> float:
        if self.total_calls == 0:
            return 0.0
        return self.total_failures / self.total_calls
