"""Deduplication strategies for idempotent event processing.

Three approaches, each with different trade-offs:
  1. DeduplicationTable — generic, works for any event, one extra DB read+write
  2. VersionTracker    — per-stream, rejects out-of-order or replayed events
  3. NaturalIdempotency — domain-specific, no extra infrastructure needed
"""

from __future__ import annotations

import aiosqlite

DEDUP_SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_events (
    consumer_name TEXT NOT NULL,
    event_id      TEXT NOT NULL,
    processed_at  TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE IF NOT EXISTS stream_versions (
    consumer_name    TEXT NOT NULL,
    stream_id        TEXT NOT NULL,
    last_sequence    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (consumer_name, stream_id)
);

CREATE TABLE IF NOT EXISTS billing_ledger (
    order_id     TEXT PRIMARY KEY,
    customer_id  TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    charged_at   TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS order_statuses (
    order_id TEXT PRIMARY KEY,
    status   TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""


class DeduplicationTable:
    """Generic dedup: store processed event IDs per consumer.

    Before processing, check if (consumer, event_id) exists.
    After processing, INSERT the pair. Both check + process + mark
    happen inside the SAME transaction — no gap for duplicates to slip through.
    """

    def __init__(self, conn: aiosqlite.Connection, consumer_name: str) -> None:
        self._conn = conn
        self._consumer = consumer_name
        self.checked = 0
        self.duplicates_caught = 0

    async def already_processed(self, event_id: str) -> bool:
        """Check if this event was already processed by this consumer."""
        self.checked += 1
        cursor = await self._conn.execute(
            "SELECT 1 FROM processed_events WHERE consumer_name = ? AND event_id = ?",
            (self._consumer, event_id),
        )
        row = await cursor.fetchone()
        if row is not None:
            self.duplicates_caught += 1
            return True
        return False

    async def mark_processed(self, event_id: str) -> None:
        """Record that this event has been processed. Call INSIDE the same transaction."""
        await self._conn.execute(
            "INSERT OR IGNORE INTO processed_events (consumer_name, event_id) VALUES (?, ?)",
            (self._consumer, event_id),
        )

    async def table_size(self) -> int:
        """Number of entries in the dedup table for this consumer."""
        cursor = await self._conn.execute(
            "SELECT COUNT(*) FROM processed_events WHERE consumer_name = ?",
            (self._consumer,),
        )
        row = await cursor.fetchone()
        return row[0] if row else 0


class VersionTracker:
    """Per-stream dedup: track last processed sequence number per stream.

    Only process if event.sequence_number > last_processed for that stream.
    Rejects both duplicates AND out-of-order events.
    """

    def __init__(self, conn: aiosqlite.Connection, consumer_name: str) -> None:
        self._conn = conn
        self._consumer = consumer_name
        self.checked = 0
        self.rejected = 0

    async def should_process(self, stream_id: str, sequence_number: int) -> bool:
        """Return True if this event should be processed (newer than last seen)."""
        self.checked += 1
        cursor = await self._conn.execute(
            "SELECT last_sequence FROM stream_versions WHERE consumer_name = ? AND stream_id = ?",
            (self._consumer, stream_id),
        )
        row = await cursor.fetchone()
        last_seq = row[0] if row else 0

        if sequence_number <= last_seq:
            self.rejected += 1
            return False
        return True

    async def advance(self, stream_id: str, sequence_number: int) -> None:
        """Advance the version watermark. Call INSIDE the same transaction."""
        await self._conn.execute(
            """INSERT INTO stream_versions (consumer_name, stream_id, last_sequence)
               VALUES (?, ?, ?)
               ON CONFLICT(consumer_name, stream_id) DO UPDATE SET last_sequence = excluded.last_sequence""",
            (self._consumer, stream_id, sequence_number),
        )


class NaturalIdempotency:
    """Domain-specific idempotency: some operations are naturally idempotent.

    Example: SET status = 'confirmed' is idempotent — doing it twice has the
    same effect. No dedup table needed, no version tracking needed.

    This class demonstrates the concept by updating order status. Applying the
    same status transition multiple times produces the same final state.
    """

    def __init__(self, conn: aiosqlite.Connection) -> None:
        self._conn = conn
        self.applied = 0
        self.redundant = 0

    async def set_status(self, order_id: str, status: str) -> bool:
        """Set order status. Returns True if state actually changed."""
        cursor = await self._conn.execute(
            "SELECT status FROM order_statuses WHERE order_id = ?",
            (order_id,),
        )
        row = await cursor.fetchone()

        if row and row[0] == status:
            self.redundant += 1
            return False  # already in this state — naturally idempotent

        await self._conn.execute(
            """INSERT INTO order_statuses (order_id, status)
               VALUES (?, ?)
               ON CONFLICT(order_id) DO UPDATE SET status = excluded.status, updated_at = datetime('now')""",
            (order_id, status),
        )
        self.applied += 1
        return True
