"""Ch01: Naive dual writes — measure the damage.

Run 1000 orders with 5% simulated failure rate. Count lost and ghost events.
This is the baseline that all subsequent chapters improve upon.
"""

from __future__ import annotations

import asyncio

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA
from fooddash.domain import fake_order
from fooddash.errors import FailureInjector
from fooddash.metrics import ConsistencyTracker

from .orders_service import NaiveOrderService
from .consumers import run_consumer

NUM_ORDERS = 1000
FAILURE_RATE = 0.05
NUM_RUNS = 3
DB_NAME = "ch01.db"


async def run_once(run_idx: int) -> tuple[ConsistencyTracker, FailureInjector]:
    """Execute a single benchmark run."""
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA)

    broker = InMemoryBroker()
    injector = FailureInjector(failure_rate=FAILURE_RATE, seed=run_idx * 42)
    tracker = ConsistencyTracker()

    service = NaiveOrderService(conn, broker, injector)

    # Start consumers
    stop = asyncio.Event()
    consumer_tasks = [
        asyncio.create_task(run_consumer("billing", broker, tracker, stop)),
        asyncio.create_task(run_consumer("kitchen", broker, tracker, stop)),
        asyncio.create_task(run_consumer("analytics", broker, tracker, stop)),
    ]

    # Let consumers subscribe before sending
    await asyncio.sleep(0.01)

    tracker.start()

    # Place orders
    for _ in range(NUM_ORDERS):
        order = fake_order()
        try:
            await service.place_order(order, tracker)
        except Exception:
            # The order was written to DB but the event was never published.
            # This is exactly the dual-write failure we're measuring.
            pass

    # Give consumers time to drain
    await asyncio.sleep(0.1)

    tracker.stop()
    stop.set()
    await broker.shutdown()

    for t in consumer_tasks:
        await t

    await conn.close()
    return tracker, injector


async def main() -> None:
    print()
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║  Chapter 01: Naive Dual Writes                             ║")
    print("╚══════════════════════════════════════════════════════════════╝")
    print("""
  THE SCENE
  ─────────
  It's month 2 at FoodDash. The CTO asks: "How reliable is our order
  pipeline?" You don't know. So you decide to measure.

  You set up a test: place 1000 orders with a 5% simulated failure rate
  between the DB write and the event publish. Three downstream consumers
  (billing, kitchen, analytics) listen for events.

  The question: how many orders will have inconsistent state?
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each, {FAILURE_RATE:.0%} failure rate...")
    print()

    all_results = []
    for run_idx in range(NUM_RUNS):
        tracker, injector = await run_once(run_idx)
        result = tracker.compute(chapter="Ch01", pattern="Naive Dual Writes")
        all_results.append(result)
        print(f"  Run {run_idx + 1}: {result.consistency_rate:.1%} consistent, "
              f"{result.lost_events} lost, {result.ghost_events} ghost, "
              f"injector fired {injector.total_failures}/{injector.total_calls} failures")

    # Average across runs
    n = len(all_results)
    from fooddash.metrics import BenchmarkResult
    avg = BenchmarkResult(
        chapter="Ch01",
        pattern="Naive Dual Writes",
        total_orders=round(sum(r.total_orders for r in all_results) / n),
        consistency_rate=sum(r.consistency_rate for r in all_results) / n,
        lost_events=round(sum(r.lost_events for r in all_results) / n),
        ghost_events=round(sum(r.ghost_events for r in all_results) / n),
        duplicate_deliveries=round(sum(r.duplicate_deliveries for r in all_results) / n),
        latency_p50_ms=sum(r.latency_p50_ms for r in all_results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in all_results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in all_results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in all_results) / n,
        recovery_time_ms=sum(r.recovery_time_ms for r in all_results) / n,
    )

    avg.print_report()

    # The story
    lost_pct = avg.lost_events / avg.total_orders * 100 if avg.total_orders else 0
    daily_orders = 50_000
    daily_lost = int(daily_orders * lost_pct / 100)

    print("  WHAT THE NUMBERS TELL US")
    print("  " + "─" * 40)
    print(f"  With a {FAILURE_RATE:.0%} failure rate:")
    print(f"    • {avg.consistency_rate:.1%} of orders are fully consistent")
    print(f"    • {avg.lost_events} orders per 1000 are 'lost' — in the DB but invisible to consumers")
    print(f"    • {avg.ghost_events} ghost events — consumers see orders that don't exist in DB")
    print(f"    • Latency is near-zero ({avg.latency_p50_ms:.2f}ms p50) — there's no indirection")
    print()
    print(f"  At FoodDash scale (50,000 orders/day):")
    print(f"    • ~{daily_lost} lost orders per day")
    print(f"    • That's {daily_lost} customers charged but food never prepared")
    print(f"    • Or {daily_lost} orders prepared but never charged")
    print()
    print("  THE TRADE-OFF")
    print("  " + "─" * 40)
    print("  ┌────────────────┬───────────┬───────────────────────────────────┐")
    print("  │ Dimension      │ Rating    │ Notes                             │")
    print("  ├────────────────┼───────────┼───────────────────────────────────┤")
    print("  │ Consistency    │ ~95%      │ Lost events under any failure     │")
    print("  │ Latency        │ ~0ms      │ Direct call, no indirection       │")
    print("  │ Complexity     │ Minimal   │ Two lines of code                 │")
    print("  │ Throughput     │ High      │ No overhead                       │")
    print("  │ Failure impact │ DATA LOSS │ Silent — no one knows it happened │")
    print("  └────────────────┴───────────┴───────────────────────────────────┘")
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "─" * 40)
    print("  The problem is clear: we need BOTH the DB write and the event")
    print("  to succeed or fail together. What if we wrote BOTH to the database")
    print("  in the same transaction?")
    print()
    print("  → Chapter 02: Transactional Outbox")
    print()
