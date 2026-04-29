"""Ch04 Recovery: CDC Reader crash-and-resume demonstration.

Scenario: run normally -> crash mid-stream -> restart from saved last_seq
-> verify zero data loss. The last_seq checkpoint is all you need.
"""

from __future__ import annotations

import asyncio
import json
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA
from fooddash.domain import fake_order, Order

from .changelog import setup_cdc
from .cdc_reader import CDCReader

NUM_ORDERS = 500
DB_NAME = "ch04_recovery.db"


async def write_order_plain(conn, order: Order) -> None:
    """Write order normally — CDC trigger captures the change."""
    await conn.execute(
        """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (order.order_id, order.customer_id, order.restaurant_id,
         json.dumps([{"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents} for i in order.items]),
         order.status.value, order.total_cents,
         order.created_at.isoformat(), order.updated_at.isoformat()),
    )
    await conn.commit()


async def run_consumer(name: str, broker: InMemoryBroker, received: dict[str, set[str]], stop: asyncio.Event) -> None:
    """Consumer that records which aggregate_ids it received."""
    queue = await broker.subscribe("orders")
    received[name] = set()
    while not stop.is_set():
        try:
            event = await asyncio.wait_for(queue.get(), timeout=0.05)
        except asyncio.TimeoutError:
            continue
        if event is None:
            break
        received[name].add(event.aggregate_id)


async def run_recovery_demo() -> None:
    print()
    print("=" * 64)
    print("  RECOVERY DEMONSTRATION: Ch04 Log-based CDC")
    print("=" * 64)
    print()

    # ── Step 1: Set up DB, CDC triggers, and write 500 orders ────
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA)
    await setup_cdc(conn)

    print(f"  Step 1: Writing {NUM_ORDERS} orders (CDC triggers capture changes)...")
    order_ids: list[str] = []

    # ── Step 2: Start CDC reader + consumers concurrently with writes ─
    print("  Step 2: Starting CDCReader + 3 consumers alongside writes...")
    broker1 = InMemoryBroker()
    received1: dict[str, set[str]] = {}
    stop1 = asyncio.Event()

    consumer_tasks1 = [
        asyncio.create_task(run_consumer(f"consumer_{i}", broker1, received1, stop1))
        for i in range(3)
    ]
    cdc1 = CDCReader(conn, broker1, poll_interval=0.05)
    cdc_task1 = asyncio.create_task(cdc1.run(stop1))
    await asyncio.sleep(0.01)

    # Write orders while CDC reader is running — use batches to control pacing
    for _ in range(NUM_ORDERS):
        order = fake_order()
        await write_order_plain(conn, order)
        order_ids.append(order.order_id)

    async with conn.execute("SELECT COUNT(*) FROM changelog") as cur:
        total_changelog = (await cur.fetchone())[0]
    print(f"         {total_changelog} changelog entries created by triggers.")

    # Wait until roughly half are processed
    target = total_changelog // 2
    for _ in range(500):
        if cdc1.events_published >= target:
            break
        await asyncio.sleep(0.01)

    # ── Step 3: CRASH — save checkpoint, cancel the CDC reader ───
    saved_last_seq = cdc1.last_seq
    first_published = cdc1.events_published
    print(f"  Step 3: CRASH! CDC reader has processed {first_published} entries.")
    print(f"         Saving checkpoint: last_seq = {saved_last_seq}")
    print("         Cancelling CDC reader task (simulating process death)...")

    cdc_task1.cancel()
    try:
        await cdc_task1
    except asyncio.CancelledError:
        pass

    stop1.set()
    await broker1.shutdown()
    for t in consumer_tasks1:
        await t

    remaining_entries = total_changelog - saved_last_seq
    print(f"         Changelog entries total:     {total_changelog}")
    print(f"         Entries processed (last_seq): {saved_last_seq}")
    print(f"         Entries remaining:            {remaining_entries}")
    print()

    # ── Step 4: RESTART — new CDC reader with saved checkpoint ───
    print(f"  Step 4: RESTART — new CDCReader with last_seq = {saved_last_seq}...")
    restart_start = time.monotonic()

    broker2 = InMemoryBroker()
    received2: dict[str, set[str]] = {}
    stop2 = asyncio.Event()

    consumer_tasks2 = [
        asyncio.create_task(run_consumer(f"consumer_{i}", broker2, received2, stop2))
        for i in range(3)
    ]
    cdc2 = CDCReader(conn, broker2, poll_interval=0.01)
    cdc2.last_seq = saved_last_seq  # Resume from checkpoint

    cdc_task2 = asyncio.create_task(cdc2.run(stop2))

    # Wait for the new CDC reader to process all remaining entries
    for _ in range(500):
        if cdc2.events_published >= remaining_entries:
            break
        await asyncio.sleep(0.01)

    recovery_time_ms = (time.monotonic() - restart_start) * 1000
    second_published = cdc2.events_published

    # Give consumers time to finish processing
    await asyncio.sleep(0.1)

    stop2.set()
    await broker2.shutdown()
    for t in consumer_tasks2:
        await t
    cdc_task2.cancel()
    try:
        await cdc_task2
    except asyncio.CancelledError:
        pass

    # ── Step 5: Verify ───────────────────────────────────────────
    total_events_processed = first_published + second_published
    final_last_seq = cdc2.last_seq + saved_last_seq  # Total seq position
    events_lost = total_changelog - total_events_processed

    await conn.close()

    print(f"         New CDC reader processed {second_published} remaining entries.")
    print(f"         Recovery time: {recovery_time_ms:.1f} ms")
    print()

    # ── Results ──────────────────────────────────────────────────
    print("  " + "-" * 56)
    print("  RESULTS")
    print("  " + "-" * 56)
    print(f"  Total orders written:                {NUM_ORDERS}")
    print(f"  Total changelog entries:             {total_changelog}")
    print(f"  Events processed (1st CDC reader):   {first_published}")
    print(f"  Checkpoint saved (last_seq):         {saved_last_seq}")
    print(f"  Events processed (2nd CDC reader):   {second_published}")
    print(f"  Total events processed:              {total_events_processed}")
    print(f"  Events lost:                         {events_lost}")
    print(f"  Recovery time:                       {recovery_time_ms:.1f} ms")
    print()

    # ── Key insight ──────────────────────────────────────────────
    print("  KEY INSIGHT")
    print("  " + "-" * 56)
    print("  The last_seq checkpoint is all you need. CDC resumes from")
    print("  exactly where it stopped. The changelog is an append-only")
    print("  log — entries are never deleted, so no data is lost during")
    print("  a crash. Just restore the checkpoint and keep reading.")
    print()

    # ── Verification ─────────────────────────────────────────────
    passed = (events_lost == 0) and (total_events_processed == total_changelog)
    if passed:
        print("  VERIFICATION: PASS — zero data loss, all changelog entries processed.")
    else:
        print("  VERIFICATION: FAIL")
        print(f"    Expected {total_changelog} total processed, got {total_events_processed}")
        print(f"    Events lost: {events_lost}")
    print()
