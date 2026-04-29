"""Idempotent consumer implementations.

Compares naive (no dedup) vs idempotent (dedup table) consumers using a
concrete billing example: charging a customer for an order.

Without dedup: at-least-once delivery causes double-charges.
With dedup: duplicates are caught, billing stays correct.
"""

from __future__ import annotations

import random
import time
import uuid
from dataclasses import dataclass, field

import aiosqlite

from fooddash.domain import DomainEvent, EventType

from .dedup import DeduplicationTable, NaturalIdempotency, VersionTracker


@dataclass
class ConsumerStats:
    """Tracks what a consumer processed."""
    events_received: int = 0
    events_processed: int = 0
    duplicates_skipped: int = 0
    total_billed_cents: int = 0
    processing_times_ms: list[float] = field(default_factory=list)

    @property
    def overcharge_cents(self) -> int:
        """Amount billed above what should have been billed."""
        return max(0, self.total_billed_cents - self._expected_cents)

    _expected_cents: int = 0


class NaiveConsumer:
    """Processes every event it receives. No dedup. Duplicates cause double-counting.

    This is the baseline: it works perfectly with exactly-once delivery,
    but at-least-once delivery breaks it.
    """

    def __init__(self, conn: aiosqlite.Connection, name: str = "naive") -> None:
        self._conn = conn
        self.name = name
        self.stats = ConsumerStats()
        self._billed_orders: dict[str, int] = {}  # order_id -> amount charged

    async def handle(self, event: DomainEvent) -> None:
        """Process event unconditionally. No dedup check."""
        t0 = time.monotonic()
        self.stats.events_received += 1

        if event.event_type == EventType.ORDER_PLACED:
            amount = event.payload.get("total_cents", 0)
            # Naive: just add to total — if this is a duplicate, we double-charge
            self.stats.total_billed_cents += amount
            self._billed_orders[event.aggregate_id] = (
                self._billed_orders.get(event.aggregate_id, 0) + amount
            )

        self.stats.events_processed += 1
        elapsed_ms = (time.monotonic() - t0) * 1000
        self.stats.processing_times_ms.append(elapsed_ms)


class IdempotentConsumer:
    """Uses DeduplicationTable to safely handle duplicates.

    The check + process + mark all happen inside the same transaction.
    If the event was already processed, skip it. Otherwise, process and
    record the event_id atomically.
    """

    def __init__(self, conn: aiosqlite.Connection, name: str = "idempotent") -> None:
        self._conn = conn
        self.name = name
        self.stats = ConsumerStats()
        self._dedup = DeduplicationTable(conn, name)
        self._billed_orders: dict[str, int] = {}

    @property
    def dedup(self) -> DeduplicationTable:
        return self._dedup

    async def handle(self, event: DomainEvent) -> None:
        """Process event with dedup protection."""
        t0 = time.monotonic()
        self.stats.events_received += 1

        # Check + process + mark in ONE transaction
        if await self._dedup.already_processed(event.event_id):
            self.stats.duplicates_skipped += 1
            elapsed_ms = (time.monotonic() - t0) * 1000
            self.stats.processing_times_ms.append(elapsed_ms)
            return

        if event.event_type == EventType.ORDER_PLACED:
            amount = event.payload.get("total_cents", 0)
            self.stats.total_billed_cents += amount
            self._billed_orders[event.aggregate_id] = amount

            # Record the charge in the ledger
            await self._conn.execute(
                """INSERT OR IGNORE INTO billing_ledger (order_id, customer_id, amount_cents)
                   VALUES (?, ?, ?)""",
                (event.aggregate_id, event.payload.get("customer_id", ""), amount),
            )

        await self._dedup.mark_processed(event.event_id)
        await self._conn.commit()

        self.stats.events_processed += 1
        elapsed_ms = (time.monotonic() - t0) * 1000
        self.stats.processing_times_ms.append(elapsed_ms)


class BillingConsumer:
    """Concrete billing example with both naive and idempotent modes.

    Demonstrates the real-world consequence: without dedup, customers
    get charged twice for the same order.
    """

    def __init__(
        self,
        conn: aiosqlite.Connection,
        *,
        idempotent: bool = True,
        name: str | None = None,
    ) -> None:
        self._conn = conn
        self.name = name or ("billing_safe" if idempotent else "billing_naive")
        self._idempotent = idempotent
        self.stats = ConsumerStats()
        self._dedup = DeduplicationTable(conn, self.name) if idempotent else None
        self._charges: dict[str, int] = {}  # order_id -> total charged

    @property
    def dedup(self) -> DeduplicationTable | None:
        return self._dedup

    async def handle(self, event: DomainEvent) -> None:
        """Charge the customer — safely if idempotent, dangerously if not."""
        t0 = time.monotonic()
        self.stats.events_received += 1

        if event.event_type == EventType.ORDER_PLACED:
            amount = event.payload.get("total_cents", 0)

            if self._idempotent and self._dedup:
                if await self._dedup.already_processed(event.event_id):
                    self.stats.duplicates_skipped += 1
                    elapsed_ms = (time.monotonic() - t0) * 1000
                    self.stats.processing_times_ms.append(elapsed_ms)
                    return

                # Process: charge the customer
                self.stats.total_billed_cents += amount
                self._charges[event.aggregate_id] = amount

                await self._conn.execute(
                    """INSERT OR IGNORE INTO billing_ledger (order_id, customer_id, amount_cents)
                       VALUES (?, ?, ?)""",
                    (event.aggregate_id, event.payload.get("customer_id", ""), amount),
                )
                await self._dedup.mark_processed(event.event_id)
                await self._conn.commit()
            else:
                # Naive: charge without checking
                self.stats.total_billed_cents += amount
                self._charges[event.aggregate_id] = (
                    self._charges.get(event.aggregate_id, 0) + amount
                )

        self.stats.events_processed += 1
        elapsed_ms = (time.monotonic() - t0) * 1000
        self.stats.processing_times_ms.append(elapsed_ms)

    @property
    def double_charged_orders(self) -> dict[str, int]:
        """Orders charged more than once (naive mode only)."""
        return {oid: total for oid, total in self._charges.items() if not self._idempotent}


def simulate_at_least_once_delivery(
    events: list[DomainEvent],
    duplicate_rate: float = 0.10,
    seed: int | None = None,
) -> list[DomainEvent]:
    """Simulate at-least-once delivery by duplicating some events.

    In real systems, duplicates happen due to:
    - Consumer crashes after processing but before ACK
    - Broker retries on timeout
    - Network partitions causing re-delivery

    Returns a new list with some events appearing 2-3 times.
    """
    rng = random.Random(seed)
    delivered: list[DomainEvent] = []
    duplicated_count = 0

    for event in events:
        delivered.append(event)
        if rng.random() < duplicate_rate:
            # Duplicate: send the SAME event again (same event_id)
            extra_copies = rng.randint(1, 2)
            for _ in range(extra_copies):
                delivered.append(event)
            duplicated_count += 1

    return delivered
