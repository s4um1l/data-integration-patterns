"""Naive order service: write to DB, then publish event.

This is the simplest implementation and the one most teams start with.
It works perfectly... until it doesn't.
"""

from __future__ import annotations

import json
import time

import aiosqlite

from fooddash.broker import InMemoryBroker
from fooddash.domain import Order, DomainEvent, order_placed_event
from fooddash.errors import FailureInjector
from fooddash.metrics import ConsistencyTracker


class NaiveOrderService:
    """Write to DB, then publish. No atomicity guarantees."""

    def __init__(
        self,
        conn: aiosqlite.Connection,
        broker: InMemoryBroker,
        failure_injector: FailureInjector,
    ):
        self.conn = conn
        self.broker = broker
        self.failure = failure_injector

    async def place_order(self, order: Order, tracker: ConsistencyTracker) -> None:
        event = order_placed_event(order)
        place_time = time.monotonic()

        # Step 1: Write to database
        await self.conn.execute(
            """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (order.order_id, order.customer_id, order.restaurant_id,
             json.dumps([{"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents} for i in order.items]),
             order.status.value, order.total_cents,
             order.created_at.isoformat(), order.updated_at.isoformat()),
        )
        await self.conn.commit()
        tracker.record_db_write(order.order_id)

        # === THE GAP ===
        # Between the DB commit above and the publish below, ANYTHING can happen:
        # - Process crash
        # - Network partition
        # - Broker timeout
        # The failure injector simulates these real-world failures.
        self.failure.maybe_fail("publish_after_db_write")

        # Step 2: Publish event to broker
        await self.broker.publish("orders", event)

        # Record latency (only if we got this far)
        latency_ms = (time.monotonic() - place_time) * 1000
        tracker.record_latency(latency_ms)
