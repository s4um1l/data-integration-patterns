"""Transactional consumer — commits offset and side effect atomically.

The key insight: if your offset update and your processing side effect
live in the SAME database transaction, they either both commit or both
roll back. No gap for duplicates, no gap for lost events.

On crash: the transaction rolls back, both offset and ledger unchanged.
On restart: consumer reads last_processed_position and replays from there.
"""

from __future__ import annotations

from datetime import datetime, timezone

import aiosqlite

from fooddash.domain import DomainEvent

TRANSACTIONAL_CONSUMER_SCHEMA = """
CREATE TABLE IF NOT EXISTS consumer_offsets (
    consumer_id            TEXT PRIMARY KEY,
    topic                  TEXT NOT NULL,
    last_processed_position INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS billing_ledger (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id     TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    processed_at TEXT NOT NULL
);
"""


class TransactionalConsumer:
    """Consumer that atomically commits offset + billing in one transaction.

    This achieves exactly-once *processing*: the offset and the side effect
    (billing ledger insert) share a database transaction. Either both happen
    or neither does.
    """

    def __init__(
        self,
        conn: aiosqlite.Connection,
        consumer_id: str,
        topic: str,
    ) -> None:
        self._conn = conn
        self.consumer_id = consumer_id
        self.topic = topic
        # Metrics
        self.events_processed: int = 0
        self.transactions_committed: int = 0
        self.transactions_rolled_back: int = 0

    async def init(self) -> None:
        """Ensure the offset row exists for this consumer."""
        await self._conn.execute(
            """INSERT OR IGNORE INTO consumer_offsets
               (consumer_id, topic, last_processed_position)
               VALUES (?, ?, 0)""",
            (self.consumer_id, self.topic),
        )
        await self._conn.commit()

    async def last_processed_position(self) -> int:
        """Return the last committed offset for this consumer."""
        cursor = await self._conn.execute(
            "SELECT last_processed_position FROM consumer_offsets WHERE consumer_id = ?",
            (self.consumer_id,),
        )
        row = await cursor.fetchone()
        return row[0] if row else 0

    async def process_event(self, event: DomainEvent) -> bool:
        """Process a single event inside an atomic transaction.

        Steps (all inside one BEGIN/COMMIT):
          1. Check if event.sequence_number > last_processed_position
          2. INSERT INTO billing_ledger (the side effect)
          3. UPDATE consumer_offsets (advance the watermark)
          4. COMMIT

        If anything fails between steps, the transaction rolls back and
        BOTH the offset and ledger remain unchanged.

        Returns True if the event was processed, False if skipped.
        """
        try:
            # Step 1: check position
            pos = await self.last_processed_position()
            if event.sequence_number <= pos:
                return False  # already processed

            # Step 2: side effect — insert billing record
            amount = event.payload.get("total_cents", 0)
            now = datetime.now(timezone.utc).isoformat()
            await self._conn.execute(
                "INSERT INTO billing_ledger (order_id, amount_cents, processed_at) VALUES (?, ?, ?)",
                (event.aggregate_id, amount, now),
            )

            # Step 3: advance offset
            await self._conn.execute(
                "UPDATE consumer_offsets SET last_processed_position = ? WHERE consumer_id = ?",
                (event.sequence_number, self.consumer_id),
            )

            # Step 4: commit — atomic
            await self._conn.commit()
            self.events_processed += 1
            self.transactions_committed += 1
            return True

        except Exception:
            await self._conn.rollback()
            self.transactions_rolled_back += 1
            raise

    async def ledger_count(self) -> int:
        """Number of entries in the billing ledger."""
        cursor = await self._conn.execute("SELECT COUNT(*) FROM billing_ledger")
        row = await cursor.fetchone()
        return row[0] if row else 0

    async def ledger_total_cents(self) -> int:
        """Total amount billed across all ledger entries."""
        cursor = await self._conn.execute(
            "SELECT COALESCE(SUM(amount_cents), 0) FROM billing_ledger",
        )
        row = await cursor.fetchone()
        return row[0] if row else 0
