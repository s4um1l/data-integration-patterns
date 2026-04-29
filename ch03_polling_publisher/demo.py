"""Ch03: Polling Publisher — complete the outbox pipeline.

Outbox (Ch02) + Polling Publisher = end-to-end event delivery.
Measure: consistency, latency (dominated by poll interval), throughput.
Compare two poll intervals: 500ms (default) and 50ms (aggressive).
"""

from __future__ import annotations

import asyncio
import json
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA, OUTBOX_SCHEMA
from fooddash.domain import fake_order, order_placed_event, Order
from fooddash.metrics import ConsistencyTracker, BenchmarkResult

from .publisher import PollingPublisher

NUM_ORDERS = 1000
NUM_RUNS = 3
DB_NAME = "ch03.db"


async def place_order_with_outbox(conn, order: Order) -> float:
    """Write order + outbox in one transaction. Returns the write time."""
    event = order_placed_event(order)
    t = time.monotonic()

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


async def run_benchmark(poll_interval: float, label: str) -> BenchmarkResult:
    all_results: list[BenchmarkResult] = []

    for run_idx in range(NUM_RUNS):
        await reset_db(DB_NAME)
        conn = await get_connection(DB_NAME)
        await init_schema(conn, ORDERS_SCHEMA + OUTBOX_SCHEMA)

        broker = InMemoryBroker()
        tracker = ConsistencyTracker()
        publisher = PollingPublisher(conn, broker, poll_interval=poll_interval)

        stop = asyncio.Event()
        consumer_tasks = [
            asyncio.create_task(run_consumer("billing", broker, tracker, stop)),
            asyncio.create_task(run_consumer("kitchen", broker, tracker, stop)),
            asyncio.create_task(run_consumer("analytics", broker, tracker, stop)),
        ]
        publisher_task = asyncio.create_task(publisher.run(stop))
        await asyncio.sleep(0.01)

        tracker.start()
        write_times: dict[str, float] = {}

        for _ in range(NUM_ORDERS):
            order = fake_order()
            t = await place_order_with_outbox(conn, order)
            tracker.record_db_write(order.order_id)
            write_times[order.order_id] = t

        # Wait for publisher to drain the outbox
        for _ in range(100):
            async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
                pending = (await cur.fetchone())[0]
            if pending == 0:
                break
            await asyncio.sleep(poll_interval)

        # Give consumers time to process
        await asyncio.sleep(0.1)
        tracker.stop()

        # Compute latencies from write time to publish time
        for order_id, write_t in write_times.items():
            pub_t = publisher.get_publish_time(order_id)
            if pub_t:
                tracker.record_latency((pub_t - write_t) * 1000)

        stop.set()
        await broker.shutdown()
        for t in consumer_tasks:
            await t
        publisher_task.cancel()
        try:
            await publisher_task
        except asyncio.CancelledError:
            pass

        result = tracker.compute(chapter="Ch03", pattern=label)
        result.extra = {
            "poll_interval_ms": poll_interval * 1000,
            "poll_cycles": publisher.poll_cycles,
            "empty_polls": publisher.empty_polls,
        }
        all_results.append(result)
        await conn.close()

    n = len(all_results)
    return BenchmarkResult(
        chapter="Ch03",
        pattern=label,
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
        extra={
            "poll_cycles": round(sum(r.extra.get("poll_cycles", 0) for r in all_results) / n),
            "empty_polls": round(sum(r.extra.get("empty_polls", 0) for r in all_results) / n),
        },
    )


async def main() -> None:
    print()
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║  Chapter 03: Polling Publisher                             ║")
    print("╚══════════════════════════════════════════════════════════════╝")
    print("""
  THE SCENE
  ─────────
  The outbox table (Ch02) is full of events that no one's reading.
  Time to build a publisher: a background process that polls the
  outbox for unpublished rows and sends them to the broker.

    loop:
        rows = SELECT * FROM outbox WHERE published = 0 LIMIT 100
        for row in rows:
            broker.publish(row.event)
            UPDATE outbox SET published = 1 WHERE id = row.id
        sleep(poll_interval)

  Simple. But the poll interval creates a latency floor. Let's
  measure two configurations: 500ms and 50ms polling.
""")

    # Run with 500ms poll interval (relaxed)
    print("  ┌─ Benchmark A: 500ms poll interval (relaxed)")
    result_500 = await run_benchmark(0.5, "Polling Publisher (500ms)")
    result_500.print_report()

    # Run with 50ms poll interval (aggressive)
    print("  ┌─ Benchmark B: 50ms poll interval (aggressive)")
    result_50 = await run_benchmark(0.05, "Polling Publisher (50ms)")
    result_50.print_report()

    print("  COMPARISON: POLL INTERVAL TRADE-OFF")
    print("  " + "─" * 56)
    print(f"  ┌────────────────┬──────────────────┬──────────────────┐")
    print(f"  │ Metric         │ 500ms polling    │ 50ms polling     │")
    print(f"  ├────────────────┼──────────────────┼──────────────────┤")
    print(f"  │ Consistency    │ {result_500.consistency_rate:>14.1%}  │ {result_50.consistency_rate:>14.1%}  │")
    print(f"  │ Lost events    │ {result_500.lost_events:>14}  │ {result_50.lost_events:>14}  │")
    print(f"  │ Latency p50    │ {result_500.latency_p50_ms:>11.1f} ms  │ {result_50.latency_p50_ms:>11.1f} ms  │")
    print(f"  │ Latency p99    │ {result_500.latency_p99_ms:>11.1f} ms  │ {result_50.latency_p99_ms:>11.1f} ms  │")
    print(f"  │ Poll cycles    │ {result_500.extra.get('poll_cycles', 0):>14}  │ {result_50.extra.get('poll_cycles', 0):>14}  │")
    print(f"  │ Empty polls    │ {result_500.extra.get('empty_polls', 0):>14}  │ {result_50.extra.get('empty_polls', 0):>14}  │")
    print(f"  └────────────────┴──────────────────┴──────────────────┘")

    print()
    print("  WHAT THE NUMBERS TELL US")
    print("  " + "─" * 40)
    print("  Both configurations achieve near-perfect consistency.")
    print("  The difference is LATENCY vs. DB LOAD:")
    print()
    print("  • 500ms polling: lazy but low DB load. Events wait up to")
    print("    500ms in the outbox before being published. Fine for")
    print("    analytics, bad for kitchen notifications.")
    print()
    print("  • 50ms polling: responsive but noisy. ~10x more polls,")
    print("    most of them empty. In production with PostgreSQL, each")
    print("    empty poll is still a DB round-trip.")
    print()
    print("  Across the full arc (Ch01 → Ch02 → Ch03):")
    print("  ┌────────────────┬────────┬──────────┬─────────────────┐")
    print("  │ Chapter        │ Consist│ Latency  │ Cost            │")
    print("  ├────────────────┼────────┼──────────┼─────────────────┤")
    print("  │ Ch01 Naive     │ ~95%   │ ~0ms     │ None            │")
    print("  │ Ch02 Outbox    │ 100%*  │ N/A      │ +1 write/order  │")
    print("  │ Ch03 Poll 500ms│ ~100%  │ ~250ms   │ DB polling load │")
    print("  │ Ch03 Poll 50ms │ ~100%  │ ~25ms    │ 10x more polls  │")
    print("  └────────────────┴────────┴──────────┴─────────────────┘")
    print("  * write-side only")
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "─" * 40)
    print("  Polling works but has a fundamental tension: lower latency")
    print("  requires more frequent polling, which wastes DB resources")
    print("  on empty queries. What if the DATABASE told us when data")
    print("  changed, instead of us asking repeatedly?")
    print()
    print("  → Chapter 04: Log-based Change Data Capture (CDC)")
    print()

    # ── Recovery Demonstration ────────────────────────────────────────
    from .recovery import run_recovery_demo
    await run_recovery_demo()
