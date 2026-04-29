"""Controllable clock for deterministic demos and simulations."""

from __future__ import annotations

import time


class SimClock:
    """A clock that can be sped up or manually advanced.

    Used in stream processing (Ch10) for windowing and in sagas (Ch09)
    for timeouts.
    """

    def __init__(self, speed_factor: float = 1.0):
        self._start_real = time.monotonic()
        self._start_sim = 0.0
        self._speed_factor = speed_factor
        self._manual_offset = 0.0

    def now(self) -> float:
        """Current simulated time in seconds."""
        elapsed_real = time.monotonic() - self._start_real
        return self._start_sim + (elapsed_real * self._speed_factor) + self._manual_offset

    def advance(self, seconds: float) -> None:
        """Manually advance the clock."""
        self._manual_offset += seconds

    @property
    def speed_factor(self) -> float:
        return self._speed_factor

    @speed_factor.setter
    def speed_factor(self, value: float) -> None:
        # Anchor current time before changing speed
        current = self.now()
        self._start_real = time.monotonic()
        self._start_sim = current
        self._manual_offset = 0.0
        self._speed_factor = value
