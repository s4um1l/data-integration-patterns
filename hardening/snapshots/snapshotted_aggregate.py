"""Snapshotted aggregate and event store — rebuild from snapshot + tail events.

SnapshottedOrderAggregate adds serialisation/deserialisation so the
aggregate state can be persisted as a snapshot.

SnapshottedEventStore wraps the ch05 EventStore + SnapshotStore to
transparently load aggregates from the most recent snapshot and only
replay events after that point.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import aiosqlite

from fooddash.domain import OrderStatus
from ch05_event_sourcing.event_store import EventStore, StoredEvent
from ch05_event_sourcing.aggregates import OrderAggregate

from .snapshot_store import SnapshotStore


class SnapshottedOrderAggregate(OrderAggregate):
    """OrderAggregate with snapshot serialisation support."""

    def to_snapshot(self) -> dict:
        """Serialise aggregate state to a dict for snapshot persistence."""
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

    @classmethod
    def from_snapshot(cls, data: dict) -> SnapshottedOrderAggregate:
        """Restore aggregate state from a snapshot dict."""
        agg = cls()
        agg.order_id = data["order_id"]
        agg.customer_id = data.get("customer_id", "")
        agg.restaurant_id = data.get("restaurant_id", "")
        agg.items = data.get("items", [])
        agg.status = OrderStatus(data["status"]) if data.get("status") else None
        agg.total_cents = data.get("total_cents", 0)
        agg.version = data["version"]
        agg.created_at = data.get("created_at", "")
        agg.updated_at = data.get("updated_at", "")
        return agg

    @classmethod
    def rebuild(cls, events: list[StoredEvent]) -> SnapshottedOrderAggregate:
        """Reconstruct by replaying the full event stream."""
        agg = cls()
        for event in events:
            agg.apply(event)
        return agg


class SnapshottedEventStore:
    """Wraps EventStore + SnapshotStore for snapshot-accelerated loads.

    On load_aggregate:
      1. Check for a snapshot.
      2. If found, restore aggregate from snapshot, then replay only
         events with version > snapshot_version.
      3. If not found, full replay from version 0.

    Tracks events_replayed so callers can measure savings.
    """

    def __init__(self, event_store: EventStore, snapshot_store: SnapshotStore):
        self.event_store = event_store
        self.snapshot_store = snapshot_store
        self.events_replayed: int = 0

    async def load_aggregate(
        self,
        stream_id: str,
    ) -> SnapshottedOrderAggregate:
        """Load aggregate, using snapshot if available."""
        self.events_replayed = 0

        snapshot = await self.snapshot_store.load_latest_snapshot(stream_id)

        if snapshot is not None:
            snap_version, state_dict = snapshot
            agg = SnapshottedOrderAggregate.from_snapshot(state_dict)

            # Replay only events after the snapshot version
            tail_events = await self._load_stream_from(stream_id, snap_version)
            for event in tail_events:
                agg.apply(event)
            self.events_replayed = len(tail_events)
        else:
            # Full replay
            events = await self.event_store.load_stream(stream_id)
            agg = SnapshottedOrderAggregate.rebuild(events)
            self.events_replayed = len(events)

        return agg

    async def save_snapshot_if_needed(
        self,
        stream_id: str,
        aggregate: SnapshottedOrderAggregate,
        interval: int = 100,
    ) -> bool:
        """Save a snapshot if the aggregate version crosses an interval boundary.

        Returns True if a snapshot was saved.
        """
        if aggregate.version > 0 and aggregate.version % interval == 0:
            await self.snapshot_store.save_snapshot(
                stream_id,
                aggregate.version,
                aggregate.to_snapshot(),
            )
            return True
        return False

    async def save_snapshot(
        self,
        stream_id: str,
        aggregate: SnapshottedOrderAggregate,
    ) -> None:
        """Unconditionally save a snapshot at the current version."""
        await self.snapshot_store.save_snapshot(
            stream_id,
            aggregate.version,
            aggregate.to_snapshot(),
        )

    async def _load_stream_from(
        self,
        stream_id: str,
        from_version: int,
    ) -> list[StoredEvent]:
        """Load events for a stream with version > from_version."""
        conn = self.event_store._conn
        async with conn.execute(
            """SELECT global_position, stream_id, version, event_type, payload, timestamp
               FROM events WHERE stream_id = ? AND version > ? ORDER BY version""",
            (stream_id, from_version),
        ) as cur:
            rows = await cur.fetchall()

        return [
            StoredEvent(
                global_position=row[0],
                stream_id=row[1],
                version=row[2],
                event_type=row[3],
                payload=json.loads(row[4]) if isinstance(row[4], str) else row[4],
                timestamp=row[5],
            )
            for row in rows
        ]
