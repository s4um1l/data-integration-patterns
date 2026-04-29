"""Running aggregations over keyed event streams.

Three aggregation types:
  - CountAggregation: count events per key
  - SumAggregation:   sum a numeric field per key
  - AvgAggregation:   running average of a numeric field per key

All aggregations are incremental — they update state on each event
rather than recomputing from scratch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from fooddash.domain import DomainEvent


@dataclass
class AggregationResult:
    """Snapshot of an aggregation's current state for one key."""
    key: str
    value: float
    event_count: int


class CountAggregation:
    """Count events per key.

    Example: count orders per restaurant.
    """

    def __init__(self, key_fn: Callable[[DomainEvent], str] | None = None):
        self.key_fn = key_fn or (lambda e: e.payload.get("restaurant_id", "unknown"))
        self._counts: dict[str, int] = {}

    def add(self, event: DomainEvent) -> AggregationResult:
        """Add an event and return the updated count for its key."""
        key = self.key_fn(event)
        self._counts[key] = self._counts.get(key, 0) + 1
        return AggregationResult(key=key, value=self._counts[key], event_count=self._counts[key])

    def get(self, key: str) -> int:
        return self._counts.get(key, 0)

    @property
    def results(self) -> list[AggregationResult]:
        return [
            AggregationResult(key=k, value=v, event_count=v)
            for k, v in sorted(self._counts.items(), key=lambda x: -x[1])
        ]

    def reset(self) -> None:
        self._counts.clear()


class SumAggregation:
    """Sum a numeric field per key.

    Example: total revenue per restaurant (sum of total_cents).
    """

    def __init__(
        self,
        value_fn: Callable[[DomainEvent], float] | None = None,
        key_fn: Callable[[DomainEvent], str] | None = None,
    ):
        self.value_fn = value_fn or (lambda e: e.payload.get("total_cents", 0))
        self.key_fn = key_fn or (lambda e: e.payload.get("restaurant_id", "unknown"))
        self._sums: dict[str, float] = {}
        self._counts: dict[str, int] = {}

    def add(self, event: DomainEvent) -> AggregationResult:
        """Add an event and return the updated sum for its key."""
        key = self.key_fn(event)
        value = self.value_fn(event)
        self._sums[key] = self._sums.get(key, 0.0) + value
        self._counts[key] = self._counts.get(key, 0) + 1
        return AggregationResult(key=key, value=self._sums[key], event_count=self._counts[key])

    def get(self, key: str) -> float:
        return self._sums.get(key, 0.0)

    @property
    def results(self) -> list[AggregationResult]:
        return [
            AggregationResult(key=k, value=v, event_count=self._counts[k])
            for k, v in sorted(self._sums.items(), key=lambda x: -x[1])
        ]

    def reset(self) -> None:
        self._sums.clear()
        self._counts.clear()


class AvgAggregation:
    """Running average of a numeric field per key.

    Maintains sum and count per key, computes average incrementally.
    Example: average order value per restaurant.
    """

    def __init__(
        self,
        value_fn: Callable[[DomainEvent], float] | None = None,
        key_fn: Callable[[DomainEvent], str] | None = None,
    ):
        self.value_fn = value_fn or (lambda e: e.payload.get("total_cents", 0))
        self.key_fn = key_fn or (lambda e: e.payload.get("restaurant_id", "unknown"))
        self._sums: dict[str, float] = {}
        self._counts: dict[str, int] = {}

    def add(self, event: DomainEvent) -> AggregationResult:
        """Add an event and return the updated average for its key."""
        key = self.key_fn(event)
        value = self.value_fn(event)
        self._sums[key] = self._sums.get(key, 0.0) + value
        self._counts[key] = self._counts.get(key, 0) + 1
        avg = self._sums[key] / self._counts[key]
        return AggregationResult(key=key, value=avg, event_count=self._counts[key])

    def get(self, key: str) -> float:
        if key not in self._counts or self._counts[key] == 0:
            return 0.0
        return self._sums[key] / self._counts[key]

    @property
    def results(self) -> list[AggregationResult]:
        return [
            AggregationResult(
                key=k,
                value=self._sums[k] / self._counts[k],
                event_count=self._counts[k],
            )
            for k in sorted(self._counts.keys())
        ]

    def reset(self) -> None:
        self._sums.clear()
        self._counts.clear()
