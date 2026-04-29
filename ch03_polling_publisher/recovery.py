"""Ch03 Recovery: Polling Publisher crash-and-resume demonstration.

Scenario: run normally -> crash mid-stream -> restart from persisted state
-> verify zero data loss. The outbox table IS the recovery mechanism.
"""

from __future__ import annotations

import asyncio
import json
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA, OUTBOX_SCHEMA
from fooddash.domain import fake_order, order_placed_event, Order

from .publisher import PollingPublisher

NUM_ORDERS = 500
DB_NAME = "ch03_recovery.db"


async def place_order_with_outbox(conn, order: Order) -> None:
    """Write order + outbox row in one transaction."""
    event = order_placed_event(order)
    await conn.execute(
        """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (order.order_id, order.customer_id, order.restaurant_id,
         json.dumps([{"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents} for i in order.items]),
         order.status.value, order.total_cents,
         order.created_at.isoformat(), order.updated_at.isoformat()),
    )
    await conn.execute(
        """INSERT INTO outbox (event_id, event_type, aggregate_id, payload, created_at)
           VALUES (?, ?, ?, ?, ?)""",
        (event.event_id, event.event_type.value, event.aggregate_id,
         json.dumps(event.payload), event.timestamp.isoformat()),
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
    print("  RECOVERY DEMONSTRATION: Ch03 Polling Publisher")
    print("=" * 64)
    print()

    # ── Step 1: Set up DB and place 500 orders ────────────────────
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA + OUTBOX_SCHEMA)

    print(f"  Step 1: Placing {NUM_ORDERS} orders into outbox...")
    order_ids: list[str] = []
    for _ in range(NUM_ORDERS):
        order = fake_order()
        await place_order_with_outbox(conn, order)
        order_ids.append(order.order_id)

    async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
        initial_pending = (await cur.fetchone())[0]
    print(f"         {initial_pending} outbox rows pending (published=0)")
    print()

    # ── Step 2: Start publisher + consumers, run until ~250 published ─
    print("  Step 2: Starting PollingPublisher + 3 consumers...")
    broker1 = InMemoryBroker()
    received1: dict[str, set[str]] = {}
    stop1 = asyncio.Event()

    consumer_tasks1 = [
        asyncio.create_task(run_consumer(f"consumer_{i}", broker1, received1, stop1))
        for i in range(3)
    ]
    publisher1 = PollingPublisher(conn, broker1, poll_interval=0.01, batch_size=50)
    publisher_task1 = asyncio.create_task(publisher1.run(stop1))
    await asyncio.sleep(0.01)

    # Wait until roughly half are published
    target = NUM_ORDERS // 2
    for _ in range(500):
        if publisher1.events_published >= target:
            break
        await asyncio.sleep(0.01)

    # ── Step 3: CRASH — cancel the publisher ─────────────────────
    first_published = publisher1.events_published
    print(f"  Step 3: CRASH! Publisher has published {first_published} events.")
    print("         Cancelling publisher task (simulating process death)...")

    publisher_task1.cancel()
    try:
        await publisher_task1
    except asyncio.CancelledError:
        pass

    stop1.set()
    await broker1.shutdown()
    for t in consumer_tasks1:
        await t

    async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
        pending_after_crash = (await cur.fetchone())[0]
    async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 1") as cur:
        published_after_crash = (await cur.fetchone())[0]

    print(f"         Outbox state after crash:")
    print(f"           published=1: {published_after_crash}")
    print(f"           published=0: {pending_after_crash} (still pending)")
    print()

    # ── Step 4: RESTART — new publisher, fresh instance ──────────
    print("  Step 4: RESTART — creating a new PollingPublisher (fresh, no state)...")
    restart_start = time.monotonic()

    broker2 = InMemoryBroker()
    received2: dict[str, set[str]] = {}
    stop2 = asyncio.Event()

    consumer_tasks2 = [
        asyncio.create_task(run_consumer(f"consumer_{i}", broker2, received2, stop2))
        for i in range(3)
    ]
    publisher2 = PollingPublisher(conn, broker2, poll_interval=0.01, batch_size=50)
    publisher_task2 = asyncio.create_task(publisher2.run(stop2))

    # Wait for the new publisher to drain all remaining outbox rows
    for _ in range(500):
        async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
            still_pending = (await cur.fetchone())[0]
        if still_pending == 0:
            break
        await asyncio.sleep(0.01)

    recovery_time_ms = (time.monotonic() - restart_start) * 1000
    second_published = publisher2.events_published

    # Give consumers time to finish processing
    await asyncio.sleep(0.1)

    stop2.set()
    await broker2.shutdown()
    for t in consumer_tasks2:
        await t
    publisher_task2.cancel()
    try:
        await publisher_task2
    except asyncio.CancelledError:
        pass

    # ── Step 5: Verify ───────────────────────────────────────────
    async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
        final_pending = (await cur.fetchone())[0]
    async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 1") as cur:
        final_published = (await cur.fetchone())[0]

    total_events_delivered = first_published + second_published
    events_lost = NUM_ORDERS - final_published

    await conn.close()

    print(f"         New publisher processed {second_published} remaining events.")
    print(f"         Recovery time: {recovery_time_ms:.1f} ms")
    print()

    # ── Results ──────────────────────────────────────────────────
    print("  " + "-" * 56)
    print("  RESULTS")
    print("  " + "-" * 56)
    print(f"  Total orders placed:               {NUM_ORDERS}")
    print(f"  Events published (1st publisher):   {first_published}")
    print(f"  Events published (2nd publisher):   {second_published}")
    print(f"  Total events published:             {total_events_delivered}")
    print(f"  Final outbox pending (published=0): {final_pending}")
    print(f"  Final outbox done (published=1):    {final_published}")
    print(f"  Events lost:                        {events_lost}")
    print(f"  Recovery time:                      {recovery_time_ms:.1f} ms")
    print()

    # ── Key insight ──────────────────────────────────────────────
    print("  KEY INSIGHT")
    print("  " + "-" * 56)
    print("  The outbox table IS the recovery mechanism. Rows with")
    print("  published=0 are automatically retried. The new publisher")
    print("  picks up exactly where the old one left off — no manual")
    print("  intervention, no checkpoint file, no external state.")
    print()

    # ── Verification ─────────────────────────────────────────────
    passed = (final_pending == 0) and (final_published == NUM_ORDERS) and (events_lost == 0)
    if passed:
        print("  VERIFICATION: PASS — zero data loss, all events published.")
    else:
        print("  VERIFICATION: FAIL")
        print(f"    Expected {NUM_ORDERS} published, got {final_published}")
        print(f"    Expected 0 pending, got {final_pending}")
        print(f"    Events lost: {events_lost}")
    print()
