"""CDC reader: tails the changelog table and publishes change events.

Instead of polling the outbox (Ch03), the CDC reader tails a changelog
table that is automatically populated by database triggers. The key
differences from polling:

1. No outbox table needed — the application just writes normally
2. No extra INSERT per order — triggers handle it transparently
3. Change events include UPDATE and DELETE, not just INSERT
4. Near-real-time: the trigger fires synchronously within the transaction
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from datetime import datetime, timezone

import aiosqlite

from fooddash.broker import InMemoryBroker
from fooddash.domain import DomainEvent, EventType


# Map CDC operations to event types
_OPERATION_MAP = {
    ("orders", "INSERT"): EventType.ORDER_PLACED,
    ("orders", "UPDATE"): EventType.ORDER_CONFIRMED,  # simplified
    ("orders", "DELETE"): EventType.ORDER_CANCELLED,
}


class CDCReader:
    """Reads the changelog table and publishes change events to the broker."""

    def __init__(
        self,
        conn: aiosqlite.Connection,
        broker: InMemoryBroker,
        poll_interval: float = 0.01,  # very fast — changelog is append-only
    ):
        self.conn = conn
        self.broker = broker
        self.poll_interval = poll_interval
        self.last_seq = 0
        self.events_published = 0
        self.poll_cycles = 0
        self._publish_times: dict[str, float] = {}

    async def read_changes(self) -> int:
        """Read new changelog entries since last_seq and publish them."""
        self.poll_cycles += 1

        async with self.conn.execute(
            "SELECT seq, table_name, operation, row_id, old_data, new_data, captured_at "
            "FROM changelog WHERE seq > ? ORDER BY seq",
            (self.last_seq,),
        ) as cursor:
            rows = await cursor.fetchall()

        if not rows:
            return 0

        published = 0
        for row in rows:
            seq, table_name, operation, row_id, old_data, new_data, captured_at = row

            event_type = _OPERATION_MAP.get((table_name, operation), EventType.ORDER_PLACED)

            payload = {}
            if new_data:
                payload = json.loads(new_data)
            if old_data:
                payload["_old"] = json.loads(old_data)
            payload["_cdc"] = {
                "table": table_name,
                "operation": operation,
                "seq": seq,
            }

            event = DomainEvent(
                event_id=uuid.uuid4().hex[:12],
                event_type=event_type,
                aggregate_id=row_id,
                payload=payload,
                timestamp=datetime.now(timezone.utc),
                sequence_number=seq,
            )

            try:
                await self.broker.publish("orders", event)
                self.last_seq = seq
                self.events_published += 1
                self._publish_times[row_id] = time.monotonic()
                published += 1
            except Exception:
                break

        return published

    async def run(self, stop_event: asyncio.Event) -> None:
        """Run the CDC reader loop."""
        while not stop_event.is_set():
            await self.read_changes()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    def get_publish_time(self, aggregate_id: str) -> float | None:
        return self._publish_times.get(aggregate_id)
