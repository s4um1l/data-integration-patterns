"""Stream joins — enrich events with lookup data or correlate two streams.

Two join types:
  - stream-table join: enrich each event with data from a lookup table
  - stream-stream join: correlate events from two streams within a time window
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from fooddash.domain import DomainEvent


@dataclass
class EnrichedEvent:
    """An event augmented with lookup data from a join."""
    original: DomainEvent
    enrichment: dict[str, Any]

    @property
    def event_type(self) -> Any:
        return self.original.event_type

    @property
    def aggregate_id(self) -> str:
        return self.original.aggregate_id

    @property
    def timestamp(self) -> Any:
        return self.original.timestamp

    @property
    def payload(self) -> dict[str, Any]:
        return {**self.original.payload, **self.enrichment}


@dataclass
class JoinResult:
    """Result of a stream-stream join — a matched pair of events."""
    left: DomainEvent
    right: DomainEvent
    join_key: str
    time_diff_seconds: float


class StreamTableJoin:
    """Enrich stream events with data from a lookup table.

    Like a Kafka Streams KStream-KTable join: for each event, look up
    extra data by key and attach it. The table is a dict that can be
    updated independently.

    Example: enrich order events with restaurant name and cuisine.
    """

    def __init__(
        self,
        table: dict[str, dict[str, Any]],
        stream_key_fn: Any = None,
    ):
        self._table = table
        self._key_fn = stream_key_fn or (lambda e: e.payload.get("restaurant_id", ""))
        self._hits = 0
        self._misses = 0

    def join(self, event: DomainEvent) -> EnrichedEvent:
        """Look up the event's key in the table and return an enriched event."""
        key = self._key_fn(event)
        lookup = self._table.get(key, {})
        if lookup:
            self._hits += 1
        else:
            self._misses += 1
        return EnrichedEvent(original=event, enrichment=lookup)

    def join_all(self, events: list[DomainEvent]) -> list[EnrichedEvent]:
        """Enrich a batch of events."""
        return [self.join(e) for e in events]

    @property
    def hit_rate(self) -> float:
        total = self._hits + self._misses
        return self._hits / total if total > 0 else 0.0

    @property
    def stats(self) -> dict[str, Any]:
        return {
            "hits": self._hits,
            "misses": self._misses,
            "hit_rate": self.hit_rate,
        }


class StreamStreamJoin:
    """Join two streams within a time window.

    For each event on the left stream, find matching events on the right
    stream that share the same join key and fall within window_seconds
    of each other. This is a symmetric join — events from either side
    can trigger a match.

    Example: join order_placed events with payment_processed events
    by order_id within a 10-second window.
    """

    def __init__(
        self,
        window_seconds: float,
        left_key_fn: Any = None,
        right_key_fn: Any = None,
    ):
        self.window = window_seconds
        self._left_key_fn = left_key_fn or (lambda e: e.aggregate_id)
        self._right_key_fn = right_key_fn or (lambda e: e.aggregate_id)
        # key -> list of (event_time, event)
        self._left_buffer: dict[str, list[tuple[float, DomainEvent]]] = {}
        self._right_buffer: dict[str, list[tuple[float, DomainEvent]]] = {}
        self._results: list[JoinResult] = []

    def add_left(self, event: DomainEvent, event_time: float) -> list[JoinResult]:
        """Add a left-side event and return any new join matches."""
        key = self._left_key_fn(event)
        if key not in self._left_buffer:
            self._left_buffer[key] = []
        self._left_buffer[key].append((event_time, event))

        # Check for matches in the right buffer
        results: list[JoinResult] = []
        for rt, re in self._right_buffer.get(key, []):
            diff = abs(event_time - rt)
            if diff <= self.window:
                jr = JoinResult(
                    left=event, right=re, join_key=key, time_diff_seconds=diff
                )
                results.append(jr)
                self._results.append(jr)

        self._gc(event_time)
        return results

    def add_right(self, event: DomainEvent, event_time: float) -> list[JoinResult]:
        """Add a right-side event and return any new join matches."""
        key = self._right_key_fn(event)
        if key not in self._right_buffer:
            self._right_buffer[key] = []
        self._right_buffer[key].append((event_time, event))

        # Check for matches in the left buffer
        results: list[JoinResult] = []
        for lt, le in self._left_buffer.get(key, []):
            diff = abs(event_time - lt)
            if diff <= self.window:
                jr = JoinResult(
                    left=le, right=event, join_key=key, time_diff_seconds=diff
                )
                results.append(jr)
                self._results.append(jr)

        self._gc(event_time)
        return results

    def _gc(self, current_time: float) -> None:
        """Remove events that are too old to participate in any future join."""
        cutoff = current_time - self.window
        for buf in (self._left_buffer, self._right_buffer):
            for key in list(buf.keys()):
                buf[key] = [(t, e) for t, e in buf[key] if t >= cutoff]
                if not buf[key]:
                    del buf[key]

    @property
    def all_results(self) -> list[JoinResult]:
        return list(self._results)

    @property
    def stats(self) -> dict[str, int]:
        left_count = sum(len(v) for v in self._left_buffer.values())
        right_count = sum(len(v) for v in self._right_buffer.values())
        return {
            "matches": len(self._results),
            "left_buffered": left_count,
            "right_buffered": right_count,
        }
