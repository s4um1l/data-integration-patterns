"""SQLite-backed dead letter queue with retry and inspection.

A DLQ catches events that a consumer cannot process — malformed payloads,
unknown event types, validation failures — and quarantines them for later
inspection, fix, and replay.  The consumer keeps running instead of crashing.
"""

from __future__ import annotations

import asyncio
import json
import traceback
from collections.abc import Callable, Awaitable
from dataclasses import dataclass, field
from datetime import datetime, timezone

import aiosqlite

from fooddash.domain import DomainEvent, EventType

DLQ_SCHEMA = """
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    first_failed_at TEXT NOT NULL,
    last_failed_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
);
"""


@dataclass
class DLQEntry:
    """A single row from the dead_letter_queue table."""
    id: int
    event_id: str
    event_type: str
    aggregate_id: str
    payload: dict
    error_type: str
    error_message: str
    retry_count: int
    max_retries: int
    first_failed_at: str
    last_failed_at: str
    status: str


class DeadLetterQueue:
    """SQLite-backed dead letter queue for failed events."""

    def __init__(self, conn: aiosqlite.Connection) -> None:
        self._conn = conn

    async def route_to_dlq(
        self,
        event: DomainEvent,
        error: Exception,
        error_type: str,
    ) -> None:
        """Insert a failed event into the DLQ table."""
        now = datetime.now(timezone.utc).isoformat()
        event_type = (
            event.event_type.value
            if isinstance(event.event_type, EventType)
            else str(event.event_type)
        )
        await self._conn.execute(
            """INSERT INTO dead_letter_queue
               (event_id, event_type, aggregate_id, payload,
                error_type, error_message, retry_count, max_retries,
                first_failed_at, last_failed_at, status)
               VALUES (?, ?, ?, ?, ?, ?, 0, 3, ?, ?, 'pending')""",
            (
                event.event_id,
                event_type,
                event.aggregate_id,
                json.dumps(event.payload),
                error_type,
                str(error),
                now,
                now,
            ),
        )
        await self._conn.commit()

    async def get_pending(self) -> list[DLQEntry]:
        """Return all DLQ entries with status='pending'."""
        cursor = await self._conn.execute(
            "SELECT * FROM dead_letter_queue WHERE status = 'pending'"
        )
        rows = await cursor.fetchall()
        return [self._row_to_entry(row) for row in rows]

    async def get_by_error_type(self, error_type: str) -> list[DLQEntry]:
        """Return DLQ entries filtered by error category."""
        cursor = await self._conn.execute(
            "SELECT * FROM dead_letter_queue WHERE error_type = ?",
            (error_type,),
        )
        rows = await cursor.fetchall()
        return [self._row_to_entry(row) for row in rows]

    async def retry_one(self, dlq_id: int) -> DomainEvent:
        """Mark entry as 'retried' and return the event for reprocessing."""
        cursor = await self._conn.execute(
            "SELECT * FROM dead_letter_queue WHERE id = ?", (dlq_id,)
        )
        row = await cursor.fetchone()
        if row is None:
            raise ValueError(f"DLQ entry {dlq_id} not found")

        entry = self._row_to_entry(row)

        await self._conn.execute(
            "UPDATE dead_letter_queue SET status = 'retried' WHERE id = ?",
            (dlq_id,),
        )
        await self._conn.commit()

        # Reconstruct the DomainEvent
        try:
            event_type = EventType(entry.event_type)
        except ValueError:
            event_type = EventType.ORDER_PLACED  # fallback for unknown types

        return DomainEvent(
            event_id=entry.event_id,
            event_type=event_type,
            aggregate_id=entry.aggregate_id,
            payload=entry.payload,
            timestamp=datetime.now(timezone.utc),
        )

    async def discard(self, dlq_id: int) -> None:
        """Mark a DLQ entry as 'discarded'."""
        await self._conn.execute(
            "UPDATE dead_letter_queue SET status = 'discarded' WHERE id = ?",
            (dlq_id,),
        )
        await self._conn.commit()

    async def stats(self) -> dict[str, dict[str, int]]:
        """Counts by status and error_type.

        Returns::

            {
                "by_status": {"pending": 5, "retried": 1, "discarded": 2},
                "by_error_type": {"missing_field": 3, "wrong_type": 2, ...},
            }
        """
        result: dict[str, dict[str, int]] = {"by_status": {}, "by_error_type": {}}

        cursor = await self._conn.execute(
            "SELECT status, COUNT(*) FROM dead_letter_queue GROUP BY status"
        )
        for row in await cursor.fetchall():
            result["by_status"][row[0]] = row[1]

        cursor = await self._conn.execute(
            "SELECT error_type, COUNT(*) FROM dead_letter_queue GROUP BY error_type"
        )
        for row in await cursor.fetchall():
            result["by_error_type"][row[0]] = row[1]

        return result

    # ------------------------------------------------------------------
    @staticmethod
    def _row_to_entry(row: aiosqlite.Row) -> DLQEntry:
        return DLQEntry(
            id=row[0],
            event_id=row[1],
            event_type=row[2],
            aggregate_id=row[3],
            payload=json.loads(row[4]),
            error_type=row[5],
            error_message=row[6],
            retry_count=row[7],
            max_retries=row[8],
            first_failed_at=row[9],
            last_failed_at=row[10],
            status=row[11],
        )


# ---------------------------------------------------------------------------
# DLQConsumer — wraps a handler with retry + DLQ routing
# ---------------------------------------------------------------------------

def _classify_error(error: Exception) -> str:
    """Derive an error category from the exception."""
    msg = str(error).lower()
    # Order matters — check more specific patterns first.
    if "unknown event type" in msg or "unknown_event" in msg:
        return "unknown_type"
    if "missing" in msg or "required" in msg or "KeyError" in type(error).__name__:
        return "missing_field"
    if "not_a_number" in msg or "invalid literal" in msg or ("must be" in msg and "numeric" in msg):
        return "wrong_type"
    if "negative" in msg or "must be positive" in msg:
        return "negative_price"
    if "oversized" in msg or "too large" in msg:
        return "oversized"
    return "unknown"


@dataclass
class DLQConsumerStats:
    events_processed: int = 0
    events_retried: int = 0
    events_dlq_routed: int = 0


class DLQConsumer:
    """Wraps an async handler with retry + DLQ routing.

    On failure the event is retried up to *max_retries* times with
    exponential backoff.  If it still fails, it is routed to the DLQ
    and the consumer moves on to the next event.
    """

    def __init__(
        self,
        handler: Callable[[DomainEvent], Awaitable[None]],
        dlq: DeadLetterQueue,
        max_retries: int = 3,
        base_backoff: float = 0.01,
    ) -> None:
        self._handler = handler
        self._dlq = dlq
        self._max_retries = max_retries
        self._base_backoff = base_backoff
        self.stats = DLQConsumerStats()

    async def process(self, event: DomainEvent) -> bool:
        """Try to process *event*.  Returns True on success, False if DLQ-routed."""
        last_error: Exception | None = None

        for attempt in range(1 + self._max_retries):
            try:
                await self._handler(event)
                self.stats.events_processed += 1
                return True
            except Exception as exc:
                last_error = exc
                if attempt < self._max_retries:
                    self.stats.events_retried += 1
                    await asyncio.sleep(self._base_backoff * (2 ** attempt))

        # All retries exhausted — route to DLQ
        assert last_error is not None
        error_type = _classify_error(last_error)
        await self._dlq.route_to_dlq(event, last_error, error_type)
        self.stats.events_dlq_routed += 1
        return False
