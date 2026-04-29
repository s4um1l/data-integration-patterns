"""BoundedBroker — backpressure-aware message broker with bounded queues.

Extends the InMemoryBroker concept from fooddash/broker.py, adding configurable
backpressure strategies to prevent unbounded queue growth under load.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from fooddash.domain import DomainEvent


class BackpressureStrategy(Enum):
    BLOCK = "block"            # producer waits (asyncio.Queue.put)
    DROP_OLDEST = "drop_oldest"  # discard oldest, add new
    DROP_NEWEST = "drop_newest"  # reject incoming message silently
    REJECT = "reject"          # raise QueueFull error


class QueueFull(Exception):
    """Raised when REJECT strategy encounters a full queue."""


@dataclass
class BrokerMetrics:
    events_published: int = 0
    events_dropped: int = 0
    producer_blocked_count: int = 0
    max_queue_depth_seen: int = 0


class BoundedBroker:
    """Async pub/sub broker with bounded subscriber queues and backpressure.

    Unlike InMemoryBroker which uses unbounded asyncio.Queue, this broker
    caps every subscriber queue at *max_queue_size* and applies a configurable
    strategy when a queue is full.
    """

    def __init__(
        self,
        max_queue_size: int = 100,
        strategy: BackpressureStrategy = BackpressureStrategy.BLOCK,
    ):
        self._max_queue_size = max_queue_size
        self._strategy = strategy
        self._topics: dict[str, list[DomainEvent]] = {}
        self._subscribers: dict[str, list[asyncio.Queue[DomainEvent | None]]] = {}
        self.metrics = BrokerMetrics()

    # ------------------------------------------------------------------
    # Core API
    # ------------------------------------------------------------------

    async def publish(self, topic: str, event: DomainEvent) -> bool:
        """Publish an event to a topic.

        Returns True if delivered to all subscribers, False if any event was
        dropped (DROP_OLDEST / DROP_NEWEST strategies).
        Raises QueueFull for REJECT strategy when a queue is full.
        """
        if topic not in self._topics:
            self._topics[topic] = []
            self._subscribers[topic] = []

        self._topics[topic].append(event)
        self.metrics.events_published += 1

        all_delivered = True

        for queue in self._subscribers.get(topic, []):
            # Track max depth
            current_depth = queue.qsize()
            if current_depth > self.metrics.max_queue_depth_seen:
                self.metrics.max_queue_depth_seen = current_depth

            if queue.full():
                all_delivered = await self._apply_strategy(queue, event)
            else:
                await queue.put(event)

        return all_delivered

    async def subscribe(self, topic: str) -> asyncio.Queue[DomainEvent | None]:
        """Subscribe to a topic. Returns a bounded queue that receives events."""
        if topic not in self._subscribers:
            self._topics[topic] = []
            self._subscribers[topic] = []

        queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue(
            maxsize=self._max_queue_size
        )
        self._subscribers[topic].append(queue)
        return queue

    async def replay(self, topic: str, from_sequence: int = 0) -> list[DomainEvent]:
        """Replay historical events from a topic."""
        events = self._topics.get(topic, [])
        return [e for e in events if e.sequence_number >= from_sequence]

    def event_count(self, topic: str) -> int:
        return len(self._topics.get(topic, []))

    async def shutdown(self) -> None:
        """Signal all subscribers to stop."""
        for topic_queues in self._subscribers.values():
            for queue in topic_queues:
                # For BLOCK strategy, we might need to drain space first
                if queue.full():
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                await queue.put(None)

    def reset(self) -> None:
        self._topics.clear()
        self._subscribers.clear()
        self.metrics = BrokerMetrics()

    # ------------------------------------------------------------------
    # Strategy implementation
    # ------------------------------------------------------------------

    async def _apply_strategy(
        self,
        queue: asyncio.Queue[DomainEvent | None],
        event: DomainEvent,
    ) -> bool:
        """Handle a full queue according to the configured strategy."""

        if self._strategy == BackpressureStrategy.BLOCK:
            self.metrics.producer_blocked_count += 1
            await queue.put(event)  # blocks until space
            return True

        elif self._strategy == BackpressureStrategy.DROP_OLDEST:
            # Remove the oldest item to make room
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            self.metrics.events_dropped += 1
            await queue.put(event)
            return False

        elif self._strategy == BackpressureStrategy.DROP_NEWEST:
            # Reject the incoming event silently
            self.metrics.events_dropped += 1
            return False

        elif self._strategy == BackpressureStrategy.REJECT:
            self.metrics.events_dropped += 1
            raise QueueFull(
                f"Queue full ({queue.qsize()}/{queue.maxsize}), "
                f"event {event.event_id} rejected"
            )

        return True  # unreachable, but satisfies type checker
