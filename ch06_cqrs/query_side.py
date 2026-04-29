"""CQRS query side — read model backed by denormalized SQLite tables.

The read model is a separate database optimized for queries. It subscribes
to events from the broker and maintains flat, queryable tables. Reads
never touch the event store.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import aiosqlite

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import DomainEvent, EventType

READ_DB = "ch06_read.db"

READ_MODEL_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders_view (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    items TEXT NOT NULL,
    status TEXT NOT NULL,
    total_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders_view(status);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders_view(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders_view(restaurant_id);

CREATE TABLE IF NOT EXISTS orders_by_status (
    status TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS projection_position (
    projection_name TEXT PRIMARY KEY,
    last_processed_event_id TEXT NOT NULL,
    last_processed_at TEXT NOT NULL,
    events_processed INTEGER NOT NULL DEFAULT 0
);
"""


class ReadModelProjection:
    """Maintains denormalized read tables by processing domain events.

    Each event updates the flat orders_view table and the orders_by_status
    summary table. Queries are simple SELECTs — no event replay needed.
    """

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self.events_applied = 0

    @classmethod
    async def create(cls, db_name: str = READ_DB) -> ReadModelProjection:
        """Create a fresh read model (resets the database)."""
        await reset_db(db_name)
        conn = await get_connection(db_name)
        await init_schema(conn, READ_MODEL_SCHEMA)
        return cls(conn)

    @classmethod
    async def open(cls, db_name: str = READ_DB) -> ReadModelProjection:
        conn = await get_connection(db_name)
        await init_schema(conn, READ_MODEL_SCHEMA)
        return cls(conn)

    # ── Event processing ─────────────────────────────────────────

    async def apply_event(self, event: DomainEvent) -> None:
        """Apply a single domain event to update the read model."""
        handler = _EVENT_HANDLERS.get(event.event_type)
        if handler:
            await handler(self, event)
            self.events_applied += 1

        # Track projection position
        await self._conn.execute(
            """INSERT INTO projection_position (projection_name, last_processed_event_id, last_processed_at, events_processed)
               VALUES ('orders_view', ?, ?, 1)
               ON CONFLICT(projection_name) DO UPDATE SET
                   last_processed_event_id = excluded.last_processed_event_id,
                   last_processed_at = excluded.last_processed_at,
                   events_processed = events_processed + 1""",
            (event.event_id, datetime.now(timezone.utc).isoformat()),
        )
        await self._conn.commit()

    async def _handle_order_placed(self, event: DomainEvent) -> None:
        p = event.payload
        await self._conn.execute(
            """INSERT OR REPLACE INTO orders_view
               (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at, event_count)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
            (
                p["order_id"],
                p.get("customer_id", ""),
                p.get("restaurant_id", ""),
                json.dumps(p.get("items", [])),
                "placed",
                p.get("total_cents", 0),
                p.get("created_at", event.timestamp.isoformat()),
                event.timestamp.isoformat(),
            ),
        )
        await self._update_status_count("placed", +1)

    async def _handle_order_confirmed(self, event: DomainEvent) -> None:
        order_id = event.aggregate_id
        await self._update_status_count_from_order(order_id, "confirmed")
        await self._conn.execute(
            """UPDATE orders_view SET status = ?, updated_at = ?, event_count = event_count + 1
               WHERE order_id = ?""",
            ("confirmed", event.timestamp.isoformat(), order_id),
        )

    async def _handle_kitchen_started(self, event: DomainEvent) -> None:
        order_id = event.aggregate_id
        await self._update_status_count_from_order(order_id, "preparing")
        await self._conn.execute(
            """UPDATE orders_view SET status = ?, updated_at = ?, event_count = event_count + 1
               WHERE order_id = ?""",
            ("preparing", event.timestamp.isoformat(), order_id),
        )

    async def _update_status_count(self, status: str, delta: int) -> None:
        await self._conn.execute(
            """INSERT INTO orders_by_status (status, order_count)
               VALUES (?, ?)
               ON CONFLICT(status) DO UPDATE SET order_count = order_count + ?""",
            (status, max(0, delta), delta),
        )

    async def _update_status_count_from_order(self, order_id: str, new_status: str) -> None:
        """Decrement old status count and increment new status count."""
        async with self._conn.execute(
            "SELECT status FROM orders_view WHERE order_id = ?", (order_id,)
        ) as cur:
            row = await cur.fetchone()
        if row:
            old_status = row[0]
            await self._update_status_count(old_status, -1)
        await self._update_status_count(new_status, +1)

    # ── Query methods ────────────────────────────────────────────

    async def get_order(self, order_id: str) -> dict | None:
        """Fetch a single order by ID — simple SELECT, no replay."""
        async with self._conn.execute(
            "SELECT * FROM orders_view WHERE order_id = ?", (order_id,)
        ) as cur:
            row = await cur.fetchone()
        if not row:
            return None
        return {
            "order_id": row[0],
            "customer_id": row[1],
            "restaurant_id": row[2],
            "items": json.loads(row[3]),
            "status": row[4],
            "total_cents": row[5],
            "created_at": row[6],
            "updated_at": row[7],
            "event_count": row[8],
        }

    async def get_orders_by_status(self, status: str) -> list[dict]:
        """Fetch all orders with a given status — indexed query."""
        async with self._conn.execute(
            "SELECT order_id, customer_id, restaurant_id, status, total_cents FROM orders_view WHERE status = ?",
            (status,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            {
                "order_id": row[0],
                "customer_id": row[1],
                "restaurant_id": row[2],
                "status": row[3],
                "total_cents": row[4],
            }
            for row in rows
        ]

    async def get_order_count(self) -> int:
        """Total orders in the read model."""
        async with self._conn.execute("SELECT COUNT(*) FROM orders_view") as cur:
            row = await cur.fetchone()
            return row[0]

    async def get_status_summary(self) -> dict[str, int]:
        """Count of orders grouped by status."""
        async with self._conn.execute(
            "SELECT status, order_count FROM orders_by_status"
        ) as cur:
            rows = await cur.fetchall()
        return {row[0]: row[1] for row in rows}

    async def get_projection_position(self) -> dict | None:
        """Current position of the projection — how far behind is it?"""
        async with self._conn.execute(
            "SELECT * FROM projection_position WHERE projection_name = 'orders_view'"
        ) as cur:
            row = await cur.fetchone()
        if not row:
            return None
        return {
            "projection_name": row[0],
            "last_processed_event_id": row[1],
            "last_processed_at": row[2],
            "events_processed": row[3],
        }

    async def close(self) -> None:
        await self._conn.close()


_EVENT_HANDLERS = {
    EventType.ORDER_PLACED: ReadModelProjection._handle_order_placed,
    EventType.ORDER_CONFIRMED: ReadModelProjection._handle_order_confirmed,
    EventType.KITCHEN_STARTED: ReadModelProjection._handle_kitchen_started,
}
