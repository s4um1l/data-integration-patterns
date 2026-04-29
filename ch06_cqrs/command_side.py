"""CQRS command side — write model backed by an event store.

The command side is responsible for validating business rules and
appending events. It never reads from the query-side database.
A simplified event store is inlined here so Ch06 is independently
runnable without importing from Ch05.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import aiosqlite

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import (
    DomainEvent,
    EventType,
    Order,
    OrderStatus,
)

# ---------------------------------------------------------------------------
# Inline event store (simplified from Ch05 — no cross-chapter imports)
# ---------------------------------------------------------------------------

WRITE_DB = "ch06.db"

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

    @property
    def as_event_type(self) -> EventType:
        return EventType(self.event_type)


class OptimisticConcurrencyError(Exception):
    """Expected version doesn't match actual stream version."""


class EventStore:
    """Append-only event store with optimistic concurrency control."""

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self.total_appends = 0
        self.total_events_stored = 0

    @classmethod
    async def create(cls, db_name: str = WRITE_DB) -> EventStore:
        await reset_db(db_name)
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    @classmethod
    async def open(cls, db_name: str = WRITE_DB) -> EventStore:
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    async def append(
        self,
        stream_id: str,
        expected_version: int,
        events: list[dict],
    ) -> int:
        async with self._conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM events WHERE stream_id = ?",
            (stream_id,),
        ) as cur:
            row = await cur.fetchone()
            actual_version = row[0]

        if actual_version != expected_version:
            raise OptimisticConcurrencyError(
                f"Stream {stream_id}: expected v{expected_version}, actual v{actual_version}"
            )

        version = expected_version
        now = datetime.now(timezone.utc).isoformat()

        for event_data in events:
            version += 1
            await self._conn.execute(
                """INSERT INTO events (stream_id, version, event_type, payload, timestamp)
                   VALUES (?, ?, ?, ?, ?)""",
                (
                    stream_id,
                    version,
                    event_data["event_type"],
                    json.dumps(event_data["payload"]),
                    event_data.get("timestamp", now),
                ),
            )

        await self._conn.commit()
        self.total_appends += 1
        self.total_events_stored += len(events)
        return version

    async def load_stream(self, stream_id: str) -> list[StoredEvent]:
        async with self._conn.execute(
            """SELECT global_position, stream_id, version, event_type, payload, timestamp
               FROM events WHERE stream_id = ? ORDER BY version""",
            (stream_id,),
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

    async def load_all(self, from_position: int = 0) -> list[StoredEvent]:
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
# Inline order aggregate (simplified from Ch05)
# ---------------------------------------------------------------------------

@dataclass
class OrderAggregate:
    """Order rebuilt by replaying events. Commands produce new events."""

    order_id: str = ""
    customer_id: str = ""
    restaurant_id: str = ""
    items: list[dict] = field(default_factory=list)
    status: OrderStatus | None = None
    total_cents: int = 0
    version: int = 0
    created_at: str = ""
    updated_at: str = ""

    def apply(self, event: StoredEvent) -> None:
        handler = _APPLY_MAP.get(event.event_type)
        if handler:
            handler(self, event)
        self.version = event.version

    def _apply_order_placed(self, event: StoredEvent) -> None:
        p = event.payload
        self.order_id = p.get("order_id", self.order_id)
        self.customer_id = p.get("customer_id", "")
        self.restaurant_id = p.get("restaurant_id", "")
        self.items = p.get("items", [])
        self.total_cents = p.get("total_cents", 0)
        self.status = OrderStatus.PLACED
        self.created_at = p.get("created_at", event.timestamp)
        self.updated_at = event.timestamp

    def _apply_order_confirmed(self, event: StoredEvent) -> None:
        self.status = OrderStatus.CONFIRMED
        self.updated_at = event.timestamp

    def _apply_kitchen_started(self, event: StoredEvent) -> None:
        self.status = OrderStatus.PREPARING
        self.updated_at = event.timestamp

    @classmethod
    def rebuild(cls, events: list[StoredEvent]) -> OrderAggregate:
        agg = cls()
        for event in events:
            agg.apply(event)
        return agg

    def state_summary(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "restaurant_id": self.restaurant_id,
            "items": self.items,
            "status": self.status.value if self.status else None,
            "total_cents": self.total_cents,
            "version": self.version,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


_APPLY_MAP: dict[str, Any] = {
    EventType.ORDER_PLACED.value: OrderAggregate._apply_order_placed,
    EventType.ORDER_CONFIRMED.value: OrderAggregate._apply_order_confirmed,
    EventType.KITCHEN_STARTED.value: OrderAggregate._apply_kitchen_started,
}


# ---------------------------------------------------------------------------
# Command handler — the write-side API
# ---------------------------------------------------------------------------

@dataclass
class PlaceOrder:
    """Command: place a new order."""
    order: Order


@dataclass
class ConfirmOrder:
    """Command: confirm an existing order."""
    order_id: str


@dataclass
class StartPreparing:
    """Command: mark an order as preparing."""
    order_id: str


class CommandHandler:
    """Validates commands, appends events, publishes to the broker.

    This is the only way to mutate state. It:
      1. Loads the aggregate from the event store.
      2. Validates the command against current state.
      3. Produces new events and appends them.
      4. Publishes the events to the broker so projections can update.
    """

    TOPIC = "orders"

    def __init__(self, store: EventStore, broker: InMemoryBroker):
        self._store = store
        self._broker = broker

    async def handle(self, command: PlaceOrder | ConfirmOrder | StartPreparing) -> str:
        """Dispatch a command. Returns the aggregate ID."""
        if isinstance(command, PlaceOrder):
            return await self._place_order(command)
        elif isinstance(command, ConfirmOrder):
            return await self._confirm_order(command)
        elif isinstance(command, StartPreparing):
            return await self._start_preparing(command)
        else:
            raise ValueError(f"Unknown command: {command}")

    async def _place_order(self, cmd: PlaceOrder) -> str:
        order = cmd.order
        now = datetime.now(timezone.utc).isoformat()
        events = [
            {
                "event_type": EventType.ORDER_PLACED.value,
                "payload": order.to_dict(),
                "timestamp": now,
            }
        ]
        await self._store.append(order.order_id, expected_version=0, events=events)
        await self._publish_events(order.order_id, events)
        return order.order_id

    async def _confirm_order(self, cmd: ConfirmOrder) -> str:
        stream = await self._store.load_stream(cmd.order_id)
        agg = OrderAggregate.rebuild(stream)
        assert agg.status == OrderStatus.PLACED, f"Cannot confirm from {agg.status}"

        now = datetime.now(timezone.utc).isoformat()
        events = [
            {
                "event_type": EventType.ORDER_CONFIRMED.value,
                "payload": {"order_id": cmd.order_id},
                "timestamp": now,
            }
        ]
        await self._store.append(cmd.order_id, expected_version=agg.version, events=events)
        await self._publish_events(cmd.order_id, events)
        return cmd.order_id

    async def _start_preparing(self, cmd: StartPreparing) -> str:
        stream = await self._store.load_stream(cmd.order_id)
        agg = OrderAggregate.rebuild(stream)
        assert agg.status == OrderStatus.CONFIRMED, f"Cannot start preparing from {agg.status}"

        now = datetime.now(timezone.utc).isoformat()
        events = [
            {
                "event_type": EventType.KITCHEN_STARTED.value,
                "payload": {"order_id": cmd.order_id},
                "timestamp": now,
            }
        ]
        await self._store.append(cmd.order_id, expected_version=agg.version, events=events)
        await self._publish_events(cmd.order_id, events)
        return cmd.order_id

    async def _publish_events(self, aggregate_id: str, events: list[dict]) -> None:
        """Publish each event to the broker for the read side to consume."""
        for event_data in events:
            domain_event = DomainEvent(
                event_id=uuid.uuid4().hex[:12],
                event_type=EventType(event_data["event_type"]),
                aggregate_id=aggregate_id,
                payload=event_data["payload"],
                timestamp=datetime.fromisoformat(event_data["timestamp"]),
                sequence_number=0,
            )
            await self._broker.publish(self.TOPIC, domain_event)
