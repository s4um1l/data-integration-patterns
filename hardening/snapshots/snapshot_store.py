"""Snapshot store — persists aggregate state to skip full event replay.

Snapshots are a performance optimisation. The event log remains the single
source of truth.  If a snapshot is missing or corrupt, the system falls
back to full replay — slower but always correct.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import aiosqlite

from fooddash.db import get_connection, init_schema, reset_db
from ch05_event_sourcing.event_store import EventStore, StoredEvent

SNAPSHOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    stream_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (stream_id, version)
);

CREATE INDEX IF NOT EXISTS idx_snapshots_stream
    ON snapshots(stream_id, version DESC);
"""

DB_NAME = "hardening_snapshots.db"


class SnapshotStore:
    """Persist and retrieve aggregate snapshots backed by SQLite."""

    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn

    @classmethod
    async def create(cls, db_name: str = DB_NAME) -> SnapshotStore:
        """Create a snapshot store with a fresh connection and schema."""
        await reset_db(db_name)
        conn = await get_connection(db_name)
        await init_schema(conn, SNAPSHOT_SCHEMA)
        return cls(conn)

    @classmethod
    async def open(cls, db_name: str = DB_NAME) -> SnapshotStore:
        """Open an existing snapshot store (no reset)."""
        conn = await get_connection(db_name)
        await init_schema(conn, SNAPSHOT_SCHEMA)
        return cls(conn)

    async def save_snapshot(
        self,
        stream_id: str,
        version: int,
        state_dict: dict,
    ) -> None:
        """Persist a snapshot of the aggregate at a given version."""
        now = datetime.now(timezone.utc).isoformat()
        await self._conn.execute(
            """INSERT OR REPLACE INTO snapshots (stream_id, version, state, created_at)
               VALUES (?, ?, ?, ?)""",
            (stream_id, version, json.dumps(state_dict), now),
        )
        await self._conn.commit()

    async def load_latest_snapshot(
        self,
        stream_id: str,
    ) -> tuple[int, dict] | None:
        """Load the newest snapshot for a stream.

        Returns (version, state_dict) or None if no snapshot exists.
        """
        async with self._conn.execute(
            """SELECT version, state FROM snapshots
               WHERE stream_id = ? ORDER BY version DESC LIMIT 1""",
            (stream_id,),
        ) as cur:
            row = await cur.fetchone()
            if row is None:
                return None
            return row[0], json.loads(row[1])

    async def delete_snapshots(self, stream_id: str) -> None:
        """Delete all snapshots for a stream (useful for testing fallback)."""
        await self._conn.execute(
            "DELETE FROM snapshots WHERE stream_id = ?",
            (stream_id,),
        )
        await self._conn.commit()

    async def close(self) -> None:
        await self._conn.close()
