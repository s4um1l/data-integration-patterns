"""The transactional outbox pattern.

Instead of writing to DB then publishing to a broker (two systems, no atomicity),
write the order AND the event to the SAME database in the SAME transaction.

    BEGIN TRANSACTION
        INSERT INTO orders (...)
        INSERT INTO outbox (...)
    COMMIT

The database transaction guarantees: either both rows exist, or neither does.
No lost events. No ghost events. The dual-write problem is solved at the
write side.

The outbox table is a staging area. A separate process (Ch03: Polling Publisher)
reads unpublished rows and sends them to the real broker.
"""

from __future__ import annotations

import json
import time

import aiosqlite

from fooddash.domain import Order, DomainEvent, order_placed_event
from fooddash.metrics import ConsistencyTracker


class OutboxOrderService:
    """Order service that writes order + event in a single DB transaction."""

    def __init__(self, conn: aiosqlite.Connection):
        self.conn = conn

    async def place_order(self, order: Order, tracker: ConsistencyTracker) -> None:
        """Place an order atomically with its outbox event.

        This method performs TWO inserts in ONE transaction:
        1. The order row (business data)
        2. The outbox row (the event to be published later)

        If anything fails, the transaction rolls back and NEITHER exists.
        No gap. No lost events. No ghost events.
        """
        event = order_placed_event(order)
        place_time = time.monotonic()

        # Single transaction — both succeed or both fail
        await self.conn.execute(
            """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (order.order_id, order.customer_id, order.restaurant_id,
             json.dumps([{"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents} for i in order.items]),
             order.status.value, order.total_cents,
             order.created_at.isoformat(), order.updated_at.isoformat()),
        )

        await self.conn.execute(
            """INSERT INTO outbox (event_id, event_type, aggregate_id, payload, created_at)
               VALUES (?, ?, ?, ?, ?)""",
            (event.event_id, event.event_type.value, event.aggregate_id,
             json.dumps(event.payload), event.timestamp.isoformat()),
        )

        await self.conn.commit()

        # Both writes are now durable. The order AND the event exist.
        tracker.record_db_write(order.order_id)

        latency_ms = (time.monotonic() - place_time) * 1000
        tracker.record_latency(latency_ms)


async def count_outbox(conn: aiosqlite.Connection) -> dict:
    """Count outbox rows by published status."""
    async with conn.execute("SELECT published, COUNT(*) as cnt FROM outbox GROUP BY published") as cursor:
        rows = await cursor.fetchall()
        result = {"total": 0, "published": 0, "pending": 0}
        for row in rows:
            count = row[1]
            result["total"] += count
            if row[0] == 1:
                result["published"] = count
            else:
                result["pending"] = count
        return result
