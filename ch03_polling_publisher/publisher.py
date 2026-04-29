"""Polling publisher: reads unpublished outbox rows and sends to broker.

The simplest outbox reader: poll the table on a timer.

    SELECT * FROM outbox WHERE published = 0 ORDER BY id LIMIT batch_size
    → publish each to broker
    → UPDATE outbox SET published = 1 WHERE id = ?

Trade-offs:
  + Simple to implement and understand
  + No coupling to DB internals (no WAL parsing, no triggers)
  - Latency = poll interval (can't go below without wasting DB resources)
  - DB load increases with polling frequency
  - Multiple publishers risk processing the same row (solved with SELECT FOR UPDATE SKIP LOCKED in PostgreSQL, advisory locks, or single-publisher design)
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone

import aiosqlite

from fooddash.broker import InMemoryBroker
from fooddash.domain import DomainEvent, EventType


class PollingPublisher:
    """Polls the outbox table and publishes events to the broker."""

    def __init__(
        self,
        conn: aiosqlite.Connection,
        broker: InMemoryBroker,
        poll_interval: float = 0.5,  # seconds
        batch_size: int = 100,
    ):
        self.conn = conn
        self.broker = broker
        self.poll_interval = poll_interval
        self.batch_size = batch_size
        self.events_published = 0
        self.poll_cycles = 0
        self.empty_polls = 0
        self._publish_times: dict[str, float] = {}  # aggregate_id → publish time

    async def poll_once(self) -> int:
        """Execute one poll cycle. Returns number of events published."""
        self.poll_cycles += 1

        async with self.conn.execute(
            "SELECT id, event_id, event_type, aggregate_id, payload, created_at "
            "FROM outbox WHERE published = 0 ORDER BY id LIMIT ?",
            (self.batch_size,),
        ) as cursor:
            rows = await cursor.fetchall()

        if not rows:
            self.empty_polls += 1
            return 0

        published = 0
        for row in rows:
            row_id, event_id, event_type, aggregate_id, payload, created_at = row

            event = DomainEvent(
                event_id=event_id,
                event_type=EventType(event_type),
                aggregate_id=aggregate_id,
                payload=json.loads(payload),
                timestamp=datetime.fromisoformat(created_at),
            )

            try:
                await self.broker.publish("orders", event)

                # Mark as published
                await self.conn.execute(
                    "UPDATE outbox SET published = 1 WHERE id = ?", (row_id,)
                )
                await self.conn.commit()

                self.events_published += 1
                self._publish_times[aggregate_id] = time.monotonic()
                published += 1

            except Exception:
                # Publish failed — leave the row unpublished for next poll.
                # This is at-least-once semantics: we might re-publish on retry.
                break

        return published

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run the polling loop until stopped."""
        while not stop_event.is_set():
            await self.poll_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    def get_publish_time(self, aggregate_id: str) -> float | None:
        return self._publish_times.get(aggregate_id)
