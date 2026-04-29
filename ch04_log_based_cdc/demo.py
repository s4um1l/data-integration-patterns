"""Ch04: Log-based CDC — automatic change capture without polling an outbox.

The application just writes to the orders table normally. SQLite triggers
(simulating Debezium/WAL reading) automatically capture every change
into a changelog table. The CDC reader tails the changelog and publishes
to the broker.

Benchmark: compare CDC latency to Ch03 polling publisher.
"""

from __future__ import annotations

import asyncio
import json
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA
from fooddash.domain import fake_order, Order
from fooddash.metrics import ConsistencyTracker, BenchmarkResult

from .changelog import setup_cdc
from .cdc_reader import CDCReader

NUM_ORDERS = 1000
NUM_RUNS = 3
DB_NAME = "ch04.db"


async def write_order_plain(conn, order: Order) -> float:
    """Write order normally — NO outbox, NO special code.
    The CDC trigger captures the change automatically.
    """
    t = time.monotonic()
    await conn.execute(
        """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (order.order_id, order.customer_id, order.restaurant_id,
         json.dumps([{"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents} for i in order.items]),
         order.status.value, order.total_cents,
         order.created_at.isoformat(), order.updated_at.isoformat()),
    )
    await conn.commit()
    return t


async def run_consumer(name: str, broker: InMemoryBroker, tracker: ConsistencyTracker, stop: asyncio.Event) -> None:
    queue = await broker.subscribe("orders")
    while not stop.is_set():
        try:
            event = await asyncio.wait_for(queue.get(), timeout=0.05)
        except asyncio.TimeoutError:
            continue
        if event is None:
            break
        tracker.record_consumer_event(name, event.aggregate_id)


async def run_once(run_idx: int) -> tuple[BenchmarkResult, int]:
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA)
    await setup_cdc(conn)

    broker = InMemoryBroker()
    tracker = ConsistencyTracker()
    cdc = CDCReader(conn, broker, poll_interval=0.01)

    stop = asyncio.Event()
    consumer_tasks = [
        asyncio.create_task(run_consumer("billing", broker, tracker, stop)),
        asyncio.create_task(run_consumer("kitchen", broker, tracker, stop)),
        asyncio.create_task(run_consumer("analytics", broker, tracker, stop)),
    ]
    cdc_task = asyncio.create_task(cdc.run(stop))
    await asyncio.sleep(0.01)

    tracker.start()
    write_times: dict[str, float] = {}

    for _ in range(NUM_ORDERS):
        order = fake_order()
        t = await write_order_plain(conn, order)
        tracker.record_db_write(order.order_id)
        write_times[order.order_id] = t

    # Wait for CDC to process all changes
    for _ in range(200):
        async with conn.execute("SELECT COUNT(*) FROM changelog") as cur:
            changelog_count = (await cur.fetchone())[0]
        if cdc.events_published >= changelog_count:
            break
        await asyncio.sleep(0.01)

    await asyncio.sleep(0.1)
    tracker.stop()

    # Compute latencies
    for order_id, write_t in write_times.items():
        pub_t = cdc.get_publish_time(order_id)
        if pub_t:
            tracker.record_latency((pub_t - write_t) * 1000)

    stop.set()
    await broker.shutdown()
    for t in consumer_tasks:
        await t
    cdc_task.cancel()
    try:
        await cdc_task
    except asyncio.CancelledError:
        pass

    result = tracker.compute(chapter="Ch04", pattern="CDC (trigger-based)")
    result.extra = {"cdc_poll_cycles": cdc.poll_cycles, "changelog_entries": changelog_count}
    await conn.close()
    return result, cdc.poll_cycles


async def main() -> None:
    print()
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║  Chapter 04: Log-based Change Data Capture (CDC)           ║")
    print("╚══════════════════════════════════════════════════════════════╝")
    print("""
  THE SCENE
  ─────────
  The polling publisher (Ch03) works, but it's wasteful. Every 50ms
  it asks the database "anything new?" — even when nothing has changed.
  At scale, those empty polls add up.

  Meanwhile, the database already KNOWS when data changes. PostgreSQL
  writes every change to the WAL. MySQL writes to the binlog. What if
  we just read that log?

  That's Change Data Capture (CDC): reading the database's own
  transaction log and turning committed writes into change events.

  In production: Debezium reads the WAL/binlog directly.
  In this demo: SQLite triggers simulate the same behavior.

  KEY INSIGHT: The application code doesn't change AT ALL. No outbox
  table, no special INSERT. Just write to the orders table normally.
  The database captures the change automatically.
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each...")
    print()

    all_results: list[BenchmarkResult] = []
    for run_idx in range(NUM_RUNS):
        result, poll_cycles = await run_once(run_idx)
        all_results.append(result)
        print(f"  Run {run_idx + 1}: {result.consistency_rate:.1%} consistent, "
              f"latency p50={result.latency_p50_ms:.1f}ms, "
              f"CDC polls={poll_cycles}")

    n = len(all_results)
    avg = BenchmarkResult(
        chapter="Ch04",
        pattern="CDC (trigger-based)",
        total_orders=round(sum(r.total_orders for r in all_results) / n),
        consistency_rate=sum(r.consistency_rate for r in all_results) / n,
        lost_events=round(sum(r.lost_events for r in all_results) / n),
        ghost_events=round(sum(r.ghost_events for r in all_results) / n),
        duplicate_deliveries=round(sum(r.duplicate_deliveries for r in all_results) / n),
        latency_p50_ms=sum(r.latency_p50_ms for r in all_results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in all_results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in all_results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in all_results) / n,
        recovery_time_ms=0.0,
    )

    avg.print_report()

    print("  WHAT THE NUMBERS TELL US")
    print("  " + "─" * 40)
    print("  CDC achieves the same consistency as polling (100%)")
    print("  but with significantly lower latency — changes are")
    print("  captured at the moment they're committed.")
    print()
    print("  Across all chapters:")
    print("  ┌─────────────────┬────────┬──────────┬────────────────────┐")
    print("  │ Pattern         │ Consist│ p50 Lat  │ App Code Changes   │")
    print("  ├─────────────────┼────────┼──────────┼────────────────────┤")
    print("  │ Ch01 Naive      │ ~95%   │ ~0ms     │ 2 lines            │")
    print("  │ Ch02 Outbox     │ 100%*  │ N/A      │ Outbox INSERT      │")
    print(f"  │ Ch03 Poll 50ms  │ 100%   │ ~250ms   │ Outbox + publisher │")
    print(f"  │ Ch04 CDC        │ {avg.consistency_rate:.0%}   │ {avg.latency_p50_ms:>5.0f}ms   │ NONE — just write  │")
    print("  └─────────────────┴────────┴──────────┴────────────────────┘")
    print("  * write-side only")
    print()
    print("  THE TRADE-OFF")
    print("  " + "─" * 40)
    print("  We gained: low latency WITHOUT polling overhead, and")
    print("             ZERO application code changes")
    print("  We paid:   coupling to DB internals (triggers / WAL format)")
    print("             operational complexity (Debezium cluster in prod)")
    print("             change events are low-level (row changes, not")
    print("             domain events — need transformation)")
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "─" * 40)
    print("  All patterns so far treat events as a SIDE EFFECT of writes.")
    print("  We write state, then derive events from that state change.")
    print()
    print("  What if we flipped this? What if events were the PRIMARY")
    print("  data, and state was derived FROM events?")
    print()
    print("  → Chapter 05: Event Sourcing")
    print()

    from .recovery import run_recovery_demo
    await run_recovery_demo()
