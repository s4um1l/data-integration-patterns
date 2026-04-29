"""Append-only event store backed by SQLite.

The event store is the single source of truth. State is derived by
replaying events — never stored independently. Optimistic concurrency
control prevents conflicting writes to the same stream.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

import aiosqlite

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import EventType

DB_NAME = "ch05.db"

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
    """Raised when the expected version doesn't match the actual stream version."""


class EventStore:
    """Append-only event store with optimistic concurrency control.

    Every write specifies the expected version of the stream. If another
    writer has appended events in the meantime, the write is rejected —
    the caller must reload the aggregate and retry.
    """

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self.total_appends = 0
        self.total_events_stored = 0

    @classmethod
    async def create(cls, db_name: str = DB_NAME) -> EventStore:
        """Create an event store with a fresh connection and schema."""
        await reset_db(db_name)
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    @classmethod
    async def open(cls, db_name: str = DB_NAME) -> EventStore:
        """Open an existing event store (no reset)."""
        conn = await get_connection(db_name)
        await init_schema(conn, EVENT_STORE_SCHEMA)
        return cls(conn)

    async def append(
        self,
        stream_id: str,
        expected_version: int,
        events: list[dict],
    ) -> int:
        """Append events to a stream with optimistic concurrency.

        Args:
            stream_id: The aggregate/stream identifier (e.g., order_id).
            expected_version: The version the caller believes the stream
                is at. Use 0 for a new stream.
            events: List of dicts with 'event_type' and 'payload' keys.

        Returns:
            The new version after appending.

        Raises:
            OptimisticConcurrencyError: if the stream has been modified
                since the caller last read it.
        """
        # Check current version
        async with self._conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM events WHERE stream_id = ?",
            (stream_id,),
        ) as cur:
            row = await cur.fetchone()
            actual_version = row[0]

        if actual_version != expected_version:
            raise OptimisticConcurrencyError(
                f"Stream {stream_id}: expected version {expected_version}, "
                f"actual {actual_version}"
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
        """Load all events for a given stream, ordered by version."""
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
        """Load the global event log from a given position.

        This is used by projections / read-model builders to replay
        all events across all streams in commit order.
        """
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

    async def stream_version(self, stream_id: str) -> int:
        """Get the current version of a stream."""
        async with self._conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM events WHERE stream_id = ?",
            (stream_id,),
        ) as cur:
            row = await cur.fetchone()
            return row[0]

    async def event_count(self) -> int:
        """Total number of events in the store."""
        async with self._conn.execute("SELECT COUNT(*) FROM events") as cur:
            row = await cur.fetchone()
            return row[0]

    async def close(self) -> None:
        await self._conn.close()
