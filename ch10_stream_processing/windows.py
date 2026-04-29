"""Windowing strategies for stream processing.

Three window types, mirroring Kafka Streams / Flink:
  - TumblingWindow: fixed-size, non-overlapping buckets
  - SlidingWindow:  fixed-size, overlapping (slides by a step)
  - SessionWindow:  per-key, closes after inactivity gap
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from fooddash.domain import DomainEvent


@dataclass
class WindowResult:
    """Emitted when a window closes."""
    window_start: float
    window_end: float
    key: str
    events: list[DomainEvent]
    count: int
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def duration(self) -> float:
        return self.window_end - self.window_start


class TumblingWindow:
    """Fixed-size, non-overlapping time windows.

    Example: 5-second tumbling window partitions the timeline into
    [0-5), [5-10), [10-15) ... buckets. When an event arrives whose
    timestamp falls in a new bucket, the previous bucket is closed
    and its contents emitted.

    Events are keyed by key_fn (e.g., restaurant_id).
    """

    def __init__(self, size_seconds: float, key_fn: Any = None):
        self.size = size_seconds
        self.key_fn = key_fn or (lambda e: e.payload.get("restaurant_id", "unknown"))
        # bucket_start -> key -> list[event]
        self._buckets: dict[float, dict[str, list[DomainEvent]]] = {}
        self._closed_results: list[WindowResult] = []

    def _bucket_start(self, timestamp: float) -> float:
        """Compute the start of the bucket containing this timestamp."""
        return (timestamp // self.size) * self.size

    def add(self, event: DomainEvent, event_time: float) -> list[WindowResult]:
        """Add an event and return any windows that should close.

        Returns a list of WindowResult for any buckets that are now
        behind the current event's bucket (i.e., the event moved us
        past their boundary).
        """
        bucket = self._bucket_start(event_time)
        key = self.key_fn(event)

        if bucket not in self._buckets:
            self._buckets[bucket] = {}
        if key not in self._buckets[bucket]:
            self._buckets[bucket][key] = []
        self._buckets[bucket][key].append(event)

        # Close any buckets that are strictly before the current bucket
        results: list[WindowResult] = []
        closed_starts: list[float] = []
        for bstart in sorted(self._buckets.keys()):
            if bstart < bucket:
                for k, events in self._buckets[bstart].items():
                    r = WindowResult(
                        window_start=bstart,
                        window_end=bstart + self.size,
                        key=k,
                        events=events,
                        count=len(events),
                    )
                    results.append(r)
                    self._closed_results.append(r)
                closed_starts.append(bstart)

        for bstart in closed_starts:
            del self._buckets[bstart]

        return results

    def flush(self) -> list[WindowResult]:
        """Force-close all remaining open windows (end of stream)."""
        results: list[WindowResult] = []
        for bstart in sorted(self._buckets.keys()):
            for k, events in self._buckets[bstart].items():
                r = WindowResult(
                    window_start=bstart,
                    window_end=bstart + self.size,
                    key=k,
                    events=events,
                    count=len(events),
                )
                results.append(r)
                self._closed_results.append(r)
        self._buckets.clear()
        return results

    @property
    def all_results(self) -> list[WindowResult]:
        return list(self._closed_results)


class SlidingWindow:
    """Overlapping windows: fixed size, sliding by a step.

    Example: 10-second window, sliding every 2 seconds means windows
    [0-10), [2-12), [4-14) ... Each event may appear in multiple windows.
    """

    def __init__(self, size_seconds: float, slide_seconds: float, key_fn: Any = None):
        self.size = size_seconds
        self.slide = slide_seconds
        self.key_fn = key_fn or (lambda e: "global")
        self._events: list[tuple[float, str, DomainEvent]] = []  # (time, key, event)
        self._closed_results: list[WindowResult] = []
        self._last_emitted_start: float = -1.0

    def add(self, event: DomainEvent, event_time: float) -> list[WindowResult]:
        """Add an event and return any newly completed sliding windows."""
        key = self.key_fn(event)
        self._events.append((event_time, key, event))

        # Determine which slide boundaries we've crossed
        results: list[WindowResult] = []
        if not self._events:
            return results

        min_time = self._events[0][0]
        current_start = max(0.0, (event_time - self.size) // self.slide * self.slide)

        # Emit windows whose end <= event_time and haven't been emitted
        start = 0.0 if self._last_emitted_start < 0 else self._last_emitted_start + self.slide
        while start + self.size <= event_time:
            if start > self._last_emitted_start:
                window_end = start + self.size
                # Collect events in this window, grouped by key
                keyed: dict[str, list[DomainEvent]] = {}
                for t, k, e in self._events:
                    if start <= t < window_end:
                        keyed.setdefault(k, []).append(e)

                for k, evts in keyed.items():
                    r = WindowResult(
                        window_start=start,
                        window_end=window_end,
                        key=k,
                        events=evts,
                        count=len(evts),
                    )
                    results.append(r)
                    self._closed_results.append(r)
                self._last_emitted_start = start
            start += self.slide

        # Garbage collect events that can't appear in any future window
        cutoff = max(0.0, event_time - self.size)
        # Keep events that could still be in an open window
        # (conservative: keep anything within size of current time)
        return results

    def flush(self) -> list[WindowResult]:
        """Force-close remaining windows at end of stream."""
        if not self._events:
            return []

        results: list[WindowResult] = []
        max_time = max(t for t, _, _ in self._events)

        start = max(0.0, self._last_emitted_start + self.slide) if self._last_emitted_start >= 0 else 0.0
        while start < max_time:
            window_end = start + self.size
            keyed: dict[str, list[DomainEvent]] = {}
            for t, k, e in self._events:
                if start <= t < window_end:
                    keyed.setdefault(k, []).append(e)
            for k, evts in keyed.items():
                r = WindowResult(
                    window_start=start,
                    window_end=window_end,
                    key=k,
                    events=evts,
                    count=len(evts),
                )
                results.append(r)
                self._closed_results.append(r)
            start += self.slide

        self._events.clear()
        return results

    @property
    def all_results(self) -> list[WindowResult]:
        return list(self._closed_results)


class SessionWindow:
    """Per-key windows that close after an inactivity gap.

    If no event arrives for a given key within `gap_seconds`, the
    session window for that key closes and emits. Useful for
    user-session analytics (e.g., orders from the same customer
    within a browsing session).
    """

    def __init__(self, gap_seconds: float, key_fn: Any = None):
        self.gap = gap_seconds
        self.key_fn = key_fn or (lambda e: e.payload.get("customer_id", "unknown"))
        # key -> (session_start, last_event_time, events)
        self._sessions: dict[str, tuple[float, float, list[DomainEvent]]] = {}
        self._closed_results: list[WindowResult] = []

    def add(self, event: DomainEvent, event_time: float) -> list[WindowResult]:
        """Add an event. Close any sessions that have exceeded the gap."""
        key = self.key_fn(event)
        results: list[WindowResult] = []

        # First, check ALL sessions for expiry based on current event_time
        expired_keys: list[str] = []
        for k, (sess_start, last_time, events) in self._sessions.items():
            if event_time - last_time > self.gap:
                r = WindowResult(
                    window_start=sess_start,
                    window_end=last_time + self.gap,
                    key=k,
                    events=events,
                    count=len(events),
                )
                results.append(r)
                self._closed_results.append(r)
                expired_keys.append(k)

        for k in expired_keys:
            del self._sessions[k]

        # Now add the current event to its session
        if key in self._sessions:
            sess_start, _, events = self._sessions[key]
            events.append(event)
            self._sessions[key] = (sess_start, event_time, events)
        else:
            self._sessions[key] = (event_time, event_time, [event])

        return results

    def flush(self) -> list[WindowResult]:
        """Close all open sessions."""
        results: list[WindowResult] = []
        for k, (sess_start, last_time, events) in self._sessions.items():
            r = WindowResult(
                window_start=sess_start,
                window_end=last_time,
                key=k,
                events=events,
                count=len(events),
            )
            results.append(r)
            self._closed_results.append(r)
        self._sessions.clear()
        return results

    @property
    def all_results(self) -> list[WindowResult]:
        return list(self._closed_results)
