"""Producer-side deduplication — simulates Kafka's idempotent producer.

Kafka's `enable.idempotence=true` gives each producer a unique PID and
assigns monotonically increasing sequence numbers to every message. The
broker tracks (PID, sequence) and silently drops duplicates that arrive
when a producer retries after a timeout (but the original was delivered).

This module reproduces that mechanism with an in-memory broker.
"""

from __future__ import annotations

import uuid

from fooddash.broker import InMemoryBroker
from fooddash.domain import DomainEvent


class IdempotentProducer:
    """Producer that tags every message with (producer_id, sequence_number).

    On publish the broker checks whether that pair was already seen.
    If so the message is silently ignored — the producer retried after
    a timeout but the first attempt actually succeeded.
    """

    def __init__(self, broker: "IdempotentBroker") -> None:
        self.producer_id: str = uuid.uuid4().hex[:12]
        self._broker = broker
        self._next_seq: int = 1
        # Metrics
        self.messages_sent: int = 0
        self.messages_deduplicated_at_broker: int = 0

    async def publish(self, topic: str, event: DomainEvent) -> bool:
        """Publish with idempotent semantics.

        Returns True if the message was accepted, False if deduplicated.
        """
        seq = self._next_seq
        self._next_seq += 1

        accepted = await self._broker.publish_idempotent(
            topic, event, self.producer_id, seq,
        )
        if accepted:
            self.messages_sent += 1
        else:
            self.messages_deduplicated_at_broker += 1
        return accepted


class IdempotentBroker(InMemoryBroker):
    """Broker that deduplicates on (producer_id, sequence_number).

    Simulates Kafka's `enable.idempotence=true` — the broker maintains a
    set of seen (pid, seq) pairs and silently drops duplicates before they
    are appended to the topic log.
    """

    def __init__(self, failure_rate: float = 0.0) -> None:
        super().__init__(failure_rate=failure_rate)
        self._dedup_set: set[tuple[str, int]] = set()
        self.total_deduplicated: int = 0

    async def publish_idempotent(
        self,
        topic: str,
        event: DomainEvent,
        producer_id: str,
        sequence_number: int,
    ) -> bool:
        """Publish with broker-side dedup.

        Returns True if the event was accepted, False if it was a duplicate.
        """
        key = (producer_id, sequence_number)
        if key in self._dedup_set:
            self.total_deduplicated += 1
            return False

        self._dedup_set.add(key)
        await super().publish(topic, event)
        return True

    def reset(self) -> None:
        super().reset()
        self._dedup_set.clear()
        self.total_deduplicated = 0
