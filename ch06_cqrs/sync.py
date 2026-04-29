"""CQRS projection sync — bridges the write side to the read side.

ProjectionSync subscribes to the broker, processes events as they arrive,
and feeds them into the ReadModelProjection. It tracks the lag between
when an event is published and when the read model is updated.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

from fooddash.broker import InMemoryBroker
from fooddash.domain import DomainEvent

from .query_side import ReadModelProjection


@dataclass
class LagSample:
    """A single measurement of write-to-read propagation delay."""
    event_id: str
    lag_ms: float


class ProjectionSync:
    """Subscribes to broker events and updates the read model.

    Tracks projection position and measures the eventual-consistency gap
    (lag) between write and read sides.
    """

    def __init__(
        self,
        broker: InMemoryBroker,
        projection: ReadModelProjection,
        topic: str = "orders",
    ):
        self._broker = broker
        self._projection = projection
        self._topic = topic
        self._running = False

        # Lag tracking
        self.lag_samples: list[LagSample] = []
        self.events_synced = 0
        self._event_publish_times: dict[str, float] = {}

    def record_publish_time(self, event_id: str) -> None:
        """Record when an event was published (called from the write side)."""
        self._event_publish_times[event_id] = time.monotonic()

    async def start(self) -> asyncio.Task:
        """Start the sync loop as a background task."""
        queue = await self._broker.subscribe(self._topic)
        self._running = True
        return asyncio.create_task(self._process_loop(queue))

    async def _process_loop(self, queue: asyncio.Queue[DomainEvent | None]) -> None:
        """Consume events from the broker queue and apply to read model."""
        while self._running:
            event = await queue.get()
            if event is None:
                break
            await self._process_event(event)
            queue.task_done()

    async def _process_event(self, event: DomainEvent) -> None:
        """Apply a single event and measure lag."""
        apply_start = time.monotonic()
        await self._projection.apply_event(event)
        self.events_synced += 1

        # Measure lag: time from publish to read-model update
        publish_time = self._event_publish_times.pop(event.event_id, None)
        if publish_time is not None:
            lag_ms = (time.monotonic() - publish_time) * 1000
        else:
            lag_ms = (time.monotonic() - apply_start) * 1000

        self.lag_samples.append(LagSample(event_id=event.event_id, lag_ms=lag_ms))

    async def stop(self) -> None:
        """Signal the sync loop to stop."""
        self._running = False

    def avg_lag_ms(self) -> float:
        """Average projection lag in milliseconds."""
        if not self.lag_samples:
            return 0.0
        return sum(s.lag_ms for s in self.lag_samples) / len(self.lag_samples)

    def max_lag_ms(self) -> float:
        """Maximum projection lag observed."""
        if not self.lag_samples:
            return 0.0
        return max(s.lag_ms for s in self.lag_samples)

    def p95_lag_ms(self) -> float:
        """95th percentile projection lag."""
        if not self.lag_samples:
            return 0.0
        sorted_lags = sorted(s.lag_ms for s in self.lag_samples)
        idx = min(int(len(sorted_lags) * 0.95), len(sorted_lags) - 1)
        return sorted_lags[idx]
