"""In-memory async message broker simulating Kafka/RabbitMQ behavior."""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field

from .domain import DomainEvent
from .errors import SimulatedNetworkError


@dataclass
class DeliveryRecord:
    """Tracks what a subscriber received."""
    event: DomainEvent
    delivered_at: float
    attempt: int = 1


class InMemoryBroker:
    """Async pub/sub broker with topics, replay, and failure injection.

    Simulates key Kafka behaviors:
    - Persistent log per topic (events are retained for replay)
    - Fan-out to multiple subscriber queues
    - Configurable failure injection for simulating unreliable networks
    - At-least-once delivery with retry
    """

    def __init__(self, failure_rate: float = 0.0):
        self._topics: dict[str, list[DomainEvent]] = {}
        self._subscribers: dict[str, list[asyncio.Queue[DomainEvent | None]]] = {}
        self._failure_rate = failure_rate
        # Tracking for metrics
        self.publish_attempts = 0
        self.publish_successes = 0
        self.publish_failures = 0

    async def publish(self, topic: str, event: DomainEvent) -> None:
        """Publish an event to a topic. May fail if failure injection is enabled."""
        self.publish_attempts += 1

        if self._failure_rate > 0 and random.random() < self._failure_rate:
            self.publish_failures += 1
            raise SimulatedNetworkError(f"Failed to publish to {topic}")

        if topic not in self._topics:
            self._topics[topic] = []
            self._subscribers[topic] = []

        self._topics[topic].append(event)
        self.publish_successes += 1

        # Fan out to all current subscribers
        for queue in self._subscribers.get(topic, []):
            await queue.put(event)

    async def subscribe(self, topic: str) -> asyncio.Queue[DomainEvent | None]:
        """Subscribe to a topic. Returns a queue that receives future events.

        Send None to the queue to signal shutdown.
        """
        if topic not in self._subscribers:
            self._topics[topic] = []
            self._subscribers[topic] = []

        queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue()
        self._subscribers[topic].append(queue)
        return queue

    async def replay(self, topic: str, from_sequence: int = 0) -> list[DomainEvent]:
        """Replay historical events from a topic starting at a sequence number."""
        events = self._topics.get(topic, [])
        return [e for e in events if e.sequence_number >= from_sequence]

    def event_count(self, topic: str) -> int:
        return len(self._topics.get(topic, []))

    async def shutdown(self) -> None:
        """Signal all subscribers to stop."""
        for topic_queues in self._subscribers.values():
            for queue in topic_queues:
                await queue.put(None)

    def reset(self) -> None:
        """Clear all state for a fresh run."""
        self._topics.clear()
        self._subscribers.clear()
        self.publish_attempts = 0
        self.publish_successes = 0
        self.publish_failures = 0


class ReliableBroker(InMemoryBroker):
    """Broker with at-least-once delivery semantics.

    Retries failed publishes and tracks delivery to each subscriber.
    Used from Ch08 onwards.
    """

    def __init__(self, failure_rate: float = 0.0, max_retries: int = 3):
        super().__init__(failure_rate=failure_rate)
        self._max_retries = max_retries
        self.delivery_log: list[DeliveryRecord] = []

    async def publish_reliable(self, topic: str, event: DomainEvent) -> bool:
        """Publish with retries. Returns True if eventually successful."""
        for attempt in range(1, self._max_retries + 1):
            try:
                await self.publish(topic, event)
                self.delivery_log.append(DeliveryRecord(
                    event=event,
                    delivered_at=time.monotonic(),
                    attempt=attempt,
                ))
                return True
            except SimulatedNetworkError:
                if attempt == self._max_retries:
                    return False
                await asyncio.sleep(0.001 * attempt)  # backoff
        return False
