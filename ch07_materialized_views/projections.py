"""Materialized view projections — each maintains its own SQLite table.

Each projection subscribes to the event stream and builds a query-optimized
read model. They are independent: you can rebuild one without touching the
others, add a new projection at any time by replaying historical events,
and each can use a different table schema tuned for its query patterns.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

import aiosqlite

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import EventType

# ---------------------------------------------------------------------------
# Inline event store (simplified from ch05 — self-contained, no imports)
# ---------------------------------------------------------------------------

DB_NAME = "ch07.db"
VIEWS_DB_NAME = "ch07_views.db"

EVENT_STORE_SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    global_position INTEGER PRIMARY KEY AUTOINCREMENT,
    stream_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    timestamp TEXT NOT NULL,
    UNIQUE(stream_id, version)
);

CREATE INDEX IF NOT EXISTS idx_events_stream ON events(stream_id, version);
"""


@dataclass
class StoredEvent:
    """An event as persisted in the store."""

    global_position: int
    stream_id: str
    version: int
    event_type: str
    payload: dict
    timestamp: str


class EventStore:
    """Simplified append-only event store for ch07."""

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self.total_appends = 0

    @classmethod
    async def create(cls, db_name: str = DB_NAME) -> EventStore:
        await reset_db(db_name)
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    @classmethod
    async def open(cls, db_name: str = DB_NAME) -> EventStore:
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    async def append(
        self,
        stream_id: str,
        expected_version: int,
        events: list[dict],
    ) -> int:
        """Append events with optimistic concurrency."""
        async with self._conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM events WHERE stream_id = ?",
            (stream_id,),
        ) as cur:
            row = await cur.fetchone()
            actual = row[0]

        if actual != expected_version:
            raise RuntimeError(
                f"Stream {stream_id}: expected v{expected_version}, got v{actual}"
            )

        version = expected_version
        now = datetime.now(timezone.utc).isoformat()

        for ev in events:
            version += 1
            await self._conn.execute(
                """INSERT INTO events (stream_id, version, event_type, payload, timestamp)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    stream_id,
                    version,
                    ev["event_type"],
                    json.dumps(ev["payload"]),
                    ev.get("timestamp", now),
                ),
            )

        await self._conn.commit()
        self.total_appends += 1
        return version

    async def load_all(self, from_position: int = 0) -> list[StoredEvent]:
        """Load global event log from a given position."""
        async with self._conn.execute(
            """SELECT global_position, stream_id, version, event_type, payload, timestamp
               FROM events WHERE global_position > ? ORDER BY global_position""",
            (from_position,),
        ) as cur:
            rows = await cur.fetchall()

        return [
            StoredEvent(
                global_position=row[0],
                stream_id=row[1],
                version=row[2],
                event_type=row[3],
                payload=json.loads(row[4]),
                timestamp=row[5],
            )
            for row in rows
        ]

    async def event_count(self) -> int:
        async with self._conn.execute("SELECT COUNT(*) FROM events") as cur:
            row = await cur.fetchone()
            return row[0]

    async def close(self) -> None:
        await self._conn.close()


# ---------------------------------------------------------------------------
# Projection base
# ---------------------------------------------------------------------------

class Projection:
    """Base class for materialized view projections."""

    name: str = "base"

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self.events_processed = 0

    async def init_schema(self) -> None:
        raise NotImplementedError

    async def process_event(self, event: StoredEvent) -> None:
        raise NotImplementedError

    async def reset(self) -> None:
        """Drop and re-create the projection tables."""
        raise NotImplementedError


# ---------------------------------------------------------------------------
# OrdersByStatus — counts orders per status (dashboard view)
# ---------------------------------------------------------------------------

ORDERS_BY_STATUS_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders_by_status (
    status TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0
);
"""


class OrdersByStatus(Projection):
    """Counts how many orders are in each status — a dashboard counter."""

    name = "orders_by_status"

    async def init_schema(self) -> None:
        await self._conn.executescript(ORDERS_BY_STATUS_SCHEMA)

    async def reset(self) -> None:
        await self._conn.execute("DROP TABLE IF EXISTS orders_by_status")
        await self.init_schema()
        self.events_processed = 0

    async def process_event(self, event: StoredEvent) -> None:
        status_map = {
            EventType.ORDER_PLACED.value: "placed",
            EventType.ORDER_CONFIRMED.value: "confirmed",
            EventType.KITCHEN_STARTED.value: "preparing",
            EventType.ORDER_PICKED_UP.value: "picked_up",
            EventType.ORDER_DELIVERED.value: "delivered",
            EventType.ORDER_CANCELLED.value: "cancelled",
        }

        new_status = status_map.get(event.event_type)
        if new_status is None:
            return

        # Determine old status to decrement
        old_status_map = {
            EventType.ORDER_CONFIRMED.value: "placed",
            EventType.KITCHEN_STARTED.value: "confirmed",
            EventType.ORDER_PICKED_UP.value: "preparing",
            EventType.ORDER_DELIVERED.value: "picked_up",
            EventType.ORDER_CANCELLED.value: None,  # could be from any status
        }

        # For transitions, decrement the old status
        if event.event_type in old_status_map:
            old_status = old_status_map[event.event_type]
            if old_status:
                await self._conn.execute(
                    """UPDATE orders_by_status SET order_count = MAX(0, order_count - 1)
                       WHERE status = ?""",
                    (old_status,),
                )

        # Increment the new status
        await self._conn.execute(
            """INSERT INTO orders_by_status (status, order_count)
               VALUES (?, 1)
               ON CONFLICT(status) DO UPDATE SET order_count = order_count + 1""",
            (new_status,),
        )
        await self._conn.commit()
        self.events_processed += 1

    async def query_all(self) -> dict[str, int]:
        """Return {status: count} for all statuses."""
        async with self._conn.execute(
            "SELECT status, order_count FROM orders_by_status ORDER BY status"
        ) as cur:
            rows = await cur.fetchall()
        return {row[0]: row[1] for row in rows}


# ---------------------------------------------------------------------------
# RestaurantDashboard — orders + revenue per restaurant
# ---------------------------------------------------------------------------

RESTAURANT_DASHBOARD_SCHEMA = """
CREATE TABLE IF NOT EXISTS restaurant_dashboard (
    restaurant_id TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0,
    total_revenue_cents INTEGER NOT NULL DEFAULT 0
);
"""


class RestaurantDashboard(Projection):
    """Tracks orders and revenue per restaurant."""

    name = "restaurant_dashboard"

    async def init_schema(self) -> None:
        await self._conn.executescript(RESTAURANT_DASHBOARD_SCHEMA)

    async def reset(self) -> None:
        await self._conn.execute("DROP TABLE IF EXISTS restaurant_dashboard")
        await self.init_schema()
        self.events_processed = 0

    async def process_event(self, event: StoredEvent) -> None:
        if event.event_type != EventType.ORDER_PLACED.value:
            return

        restaurant_id = event.payload.get("restaurant_id", "unknown")
        total_cents = event.payload.get("total_cents", 0)

        await self._conn.execute(
            """INSERT INTO restaurant_dashboard (restaurant_id, order_count, total_revenue_cents)
               VALUES (?, 1, ?)
               ON CONFLICT(restaurant_id) DO UPDATE SET
                   order_count = order_count + 1,
                   total_revenue_cents = total_revenue_cents + ?""",
            (restaurant_id, total_cents, total_cents),
        )
        await self._conn.commit()
        self.events_processed += 1

    async def query_top(self, limit: int = 10) -> list[dict]:
        """Return top restaurants by order count."""
        async with self._conn.execute(
            """SELECT restaurant_id, order_count, total_revenue_cents
               FROM restaurant_dashboard ORDER BY order_count DESC LIMIT ?""",
            (limit,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            {
                "restaurant_id": row[0],
                "order_count": row[1],
                "total_revenue_cents": row[2],
            }
            for row in rows
        ]

    async def query_count(self) -> int:
        async with self._conn.execute(
            "SELECT COUNT(*) FROM restaurant_dashboard"
        ) as cur:
            row = await cur.fetchone()
            return row[0]


# ---------------------------------------------------------------------------
# HourlyRevenue — revenue aggregated by hour
# ---------------------------------------------------------------------------

HOURLY_REVENUE_SCHEMA = """
CREATE TABLE IF NOT EXISTS hourly_revenue (
    hour_bucket TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0,
    total_revenue_cents INTEGER NOT NULL DEFAULT 0
);
"""


class HourlyRevenue(Projection):
    """Aggregates revenue by hour — useful for finance dashboards."""

    name = "hourly_revenue"

    async def init_schema(self) -> None:
        await self._conn.executescript(HOURLY_REVENUE_SCHEMA)

    async def reset(self) -> None:
        await self._conn.execute("DROP TABLE IF EXISTS hourly_revenue")
        await self.init_schema()
        self.events_processed = 0

    async def process_event(self, event: StoredEvent) -> None:
        if event.event_type != EventType.ORDER_PLACED.value:
            return

        total_cents = event.payload.get("total_cents", 0)
        # Parse timestamp and bucket by hour
        ts = event.timestamp
        try:
            hour_bucket = ts[:13]  # "2026-04-28T14" — ISO prefix to the hour
        except (IndexError, TypeError):
            hour_bucket = "unknown"

        await self._conn.execute(
            """INSERT INTO hourly_revenue (hour_bucket, order_count, total_revenue_cents)
               VALUES (?, 1, ?)
               ON CONFLICT(hour_bucket) DO UPDATE SET
                   order_count = order_count + 1,
                   total_revenue_cents = total_revenue_cents + ?""",
            (hour_bucket, total_cents, total_cents),
        )
        await self._conn.commit()
        self.events_processed += 1

    async def query_all(self) -> list[dict]:
        """Return hourly revenue buckets."""
        async with self._conn.execute(
            """SELECT hour_bucket, order_count, total_revenue_cents
               FROM hourly_revenue ORDER BY hour_bucket"""
        ) as cur:
            rows = await cur.fetchall()
        return [
            {
                "hour_bucket": row[0],
                "order_count": row[1],
                "total_revenue_cents": row[2],
            }
            for row in rows
        ]


# ---------------------------------------------------------------------------
# TopCustomers — a brand-new projection built from historical events
# ---------------------------------------------------------------------------

TOP_CUSTOMERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS top_customers (
    customer_id TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0,
    total_spent_cents INTEGER NOT NULL DEFAULT 0
);
"""


class TopCustomers(Projection):
    """Tracks spending and order count per customer — built retroactively."""

    name = "top_customers"

    async def init_schema(self) -> None:
        await self._conn.executescript(TOP_CUSTOMERS_SCHEMA)

    async def reset(self) -> None:
        await self._conn.execute("DROP TABLE IF EXISTS top_customers")
        await self.init_schema()
        self.events_processed = 0

    async def process_event(self, event: StoredEvent) -> None:
        if event.event_type != EventType.ORDER_PLACED.value:
            return

        customer_id = event.payload.get("customer_id", "unknown")
        total_cents = event.payload.get("total_cents", 0)

        await self._conn.execute(
            """INSERT INTO top_customers (customer_id, order_count, total_spent_cents)
               VALUES (?, 1, ?)
               ON CONFLICT(customer_id) DO UPDATE SET
                   order_count = order_count + 1,
                   total_spent_cents = total_spent_cents + ?""",
            (customer_id, total_cents, total_cents),
        )
        await self._conn.commit()
        self.events_processed += 1

    async def query_top(self, limit: int = 5) -> list[dict]:
        """Return top customers by total spending."""
        async with self._conn.execute(
            """SELECT customer_id, order_count, total_spent_cents
               FROM top_customers ORDER BY total_spent_cents DESC LIMIT ?""",
            (limit,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            {
                "customer_id": row[0],
                "order_count": row[1],
                "total_spent_cents": row[2],
            }
            for row in rows
        ]
