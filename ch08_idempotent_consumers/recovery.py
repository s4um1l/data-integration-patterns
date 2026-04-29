"""Ch08 Idempotent Consumer Recovery — crash, replay all events, verify no double-processing.

Demonstrates: after a consumer crash, the broker redelivers ALL events.
The dedup table catches every duplicate. Billing totals remain correct.
"""

from __future__ import annotations

import time
import uuid

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import EventType, fake_order, order_placed_event

from .consumer import BillingConsumer, IdempotentConsumer
from .dedup import DEDUP_SCHEMA


DB_NAME = "ch08_recovery.db"
NUM_ORDERS = 500


async def run_recovery_demo() -> None:
    """Run the idempotent consumer recovery demonstration."""

    print("=" * 72)
    print("  RECOVERY DEMONSTRATION: Idempotent Consumer Crash Recovery")
    print("=" * 72)
    print()

    # ------------------------------------------------------------------
    # Phase 1: Process 500 order events through idempotent consumer
    # ------------------------------------------------------------------
    print("[Phase 1] Processing original events ...")

    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, DEDUP_SCHEMA)

    consumer = IdempotentConsumer(conn, name="billing_consumer")

    # Generate 500 order events
    original_events = []
    expected_total_cents = 0

    for i in range(NUM_ORDERS):
        order = fake_order()
        event = order_placed_event(order, sequence=i + 1)
        original_events.append(event)
        expected_total_cents += order.total_cents

    t0 = time.monotonic()
    for event in original_events:
        await consumer.handle(event)
    phase1_ms = (time.monotonic() - t0) * 1000

    billing_before = consumer.stats.total_billed_cents
    processed_before = consumer.stats.events_processed
    duplicates_before = consumer.stats.duplicates_skipped
    dedup_size_before = await consumer.dedup.table_size()

    print(f"  Events processed:       {processed_before}")
    print(f"  Duplicates skipped:     {duplicates_before}")
    print(f"  Billing total:          ${billing_before / 100:.2f}")
    print(f"  Expected total:         ${expected_total_cents / 100:.2f}")
    print(f"  Dedup table entries:    {dedup_size_before}")
    print(f"  Time:                   {phase1_ms:.1f} ms")
    print()

    # ------------------------------------------------------------------
    # Phase 2: Simulate consumer CRASH and restart
    # ------------------------------------------------------------------
    print("[Phase 2] Simulating consumer crash and restart ...")

    # The consumer process "dies". We discard the in-memory consumer state.
    # The dedup table persists in SQLite -- this is the key.
    # On restart, we create a brand new consumer instance with the same
    # consumer name, pointing at the same database.
    del consumer

    # Create a fresh consumer instance (simulating process restart)
    restarted_consumer = IdempotentConsumer(conn, name="billing_consumer")

    print("  Consumer process crashed.")
    print("  New consumer instance created with same name.")
    print(f"  Dedup table still has {dedup_size_before} entries (persisted in SQLite).")
    print()

    # ------------------------------------------------------------------
    # Phase 3: Broker REPLAYS all 500 events (simulating Kafka restart)
    # ------------------------------------------------------------------
    print("[Phase 3] Broker replays ALL events (Kafka consumer restart) ...")

    t_replay = time.monotonic()
    for event in original_events:
        await restarted_consumer.handle(event)
    replay_ms = (time.monotonic() - t_replay) * 1000

    billing_after = restarted_consumer.stats.total_billed_cents
    processed_after = restarted_consumer.stats.events_processed
    duplicates_after = restarted_consumer.stats.duplicates_skipped
    dedup_size_after = await restarted_consumer.dedup.table_size()

    print(f"  Events received:        {restarted_consumer.stats.events_received}")
    print(f"  Events processed:       {processed_after}")
    print(f"  Duplicates caught:      {duplicates_after}")
    print(f"  Billing total:          ${billing_after / 100:.2f}")
    print(f"  Dedup table entries:    {dedup_size_after}")
    print(f"  Replay time:            {replay_ms:.1f} ms")
    print()

    # ------------------------------------------------------------------
    # Phase 4: VERIFY no double-processing
    # ------------------------------------------------------------------
    print("[Phase 4] Verifying billing accuracy ...")

    errors: list[str] = []

    # The restarted consumer should have processed 0 new events
    # (all 500 caught as duplicates)
    if processed_after != 0:
        errors.append(
            f"Restarted consumer processed {processed_after} events "
            f"(expected 0 -- all should be duplicates)"
        )

    if duplicates_after != NUM_ORDERS:
        errors.append(
            f"Expected {NUM_ORDERS} duplicates caught, got {duplicates_after}"
        )

    # Billing total on the restarted consumer should be 0 (nothing new processed)
    if billing_after != 0:
        errors.append(
            f"Restarted consumer billed ${billing_after / 100:.2f} "
            f"(expected $0.00 -- all duplicates)"
        )

    # Combined billing: original + restarted should equal expected
    combined_billing = billing_before + billing_after
    if combined_billing != expected_total_cents:
        errors.append(
            f"Combined billing ${combined_billing / 100:.2f} != "
            f"expected ${expected_total_cents / 100:.2f}"
        )

    # Dedup table should still have exactly 500 entries
    if dedup_size_after != NUM_ORDERS:
        errors.append(
            f"Dedup table has {dedup_size_after} entries, expected {NUM_ORDERS}"
        )

    # Also verify via DB: check the billing_ledger has exactly 500 rows
    cursor = await conn.execute("SELECT COUNT(*) FROM billing_ledger")
    row = await cursor.fetchone()
    ledger_count = row[0]
    if ledger_count != NUM_ORDERS:
        errors.append(f"Billing ledger has {ledger_count} rows, expected {NUM_ORDERS}")

    cursor = await conn.execute("SELECT SUM(amount_cents) FROM billing_ledger")
    row = await cursor.fetchone()
    ledger_total = row[0] or 0
    if ledger_total != expected_total_cents:
        errors.append(
            f"Ledger total ${ledger_total / 100:.2f} != "
            f"expected ${expected_total_cents / 100:.2f}"
        )

    print(f"  Original billing:       ${billing_before / 100:.2f}")
    print(f"  After-replay billing:   ${billing_after / 100:.2f} (should be $0.00)")
    print(f"  Duplicates caught:      {duplicates_after}/{NUM_ORDERS}")
    print(f"  Ledger rows:            {ledger_count}")
    print(f"  Ledger total:           ${ledger_total / 100:.2f}")
    print()

    # Cleanup
    await conn.close()

    # ------------------------------------------------------------------
    # Result
    # ------------------------------------------------------------------
    print("-" * 72)
    if not errors:
        print("  RESULT: PASS")
        print("  After crash, Kafka replays from last committed offset.")
        print("  The dedup table ensures no double-processing.")
    else:
        print("  RESULT: FAIL")
        for err in errors[:10]:
            print(f"    - {err}")
    print("-" * 72)
