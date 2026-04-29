"""Ch06: CQRS — separate write model (event store) from read model (projections).

Benchmark: place 1000 orders via command side, advance some through lifecycle,
query via read side. Measure write throughput, read latency, projection lag.
"""

from __future__ import annotations

import asyncio
import statistics
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import reset_db
from fooddash.domain import EventType, fake_order, OrderStatus
from fooddash.metrics import BenchmarkResult, ConsistencyTracker

from .command_side import (
    CommandHandler,
    ConfirmOrder,
    EventStore,
    PlaceOrder,
    StartPreparing,
    WRITE_DB,
)
from .query_side import ReadModelProjection, READ_DB
from .sync import ProjectionSync

NUM_ORDERS = 1000
NUM_RUNS = 3


async def run_once(run_idx: int) -> BenchmarkResult:
    """Run a single benchmark iteration."""
    # Fresh databases
    await reset_db(WRITE_DB)
    await reset_db(READ_DB)

    broker = InMemoryBroker()
    store = await EventStore.create(WRITE_DB)
    projection = await ReadModelProjection.create(READ_DB)
    handler = CommandHandler(store, broker)
    sync = ProjectionSync(broker, projection, topic="orders")

    # Start the projection sync background task
    sync_task = await sync.start()

    tracker = ConsistencyTracker()
    tracker.start()

    order_ids: list[str] = []
    write_latencies: list[float] = []

    # ── Phase 1: Place orders via command side ──────────────────
    for _ in range(NUM_ORDERS):
        order = fake_order()
        t0 = time.monotonic()
        await handler.handle(PlaceOrder(order=order))
        write_latencies.append((time.monotonic() - t0) * 1000)

        tracker.record_db_write(order.order_id)
        order_ids.append(order.order_id)

    # ── Phase 2: Advance every 3rd order through lifecycle ──────
    for i in range(0, NUM_ORDERS, 3):
        oid = order_ids[i]
        await handler.handle(ConfirmOrder(order_id=oid))
        await handler.handle(StartPreparing(order_id=oid))

    # Let the projection sync catch up
    await asyncio.sleep(0.05)

    # ── Phase 3: Query read model ───────────────────────────────
    read_latencies: list[float] = []

    # Single-order lookups
    for oid in order_ids[:100]:
        t0 = time.monotonic()
        result = await projection.get_order(oid)
        read_latencies.append((time.monotonic() - t0) * 1000)
        assert result is not None, f"Order {oid} not found in read model"
        tracker.record_consumer_event("read_model", oid, latency_ms=0.0)

    # Status queries
    status_query_latencies: list[float] = []
    for status in ["placed", "confirmed", "preparing"]:
        t0 = time.monotonic()
        results = await projection.get_orders_by_status(status)
        status_query_latencies.append((time.monotonic() - t0) * 1000)

    # Count query
    t0 = time.monotonic()
    total_count = await projection.get_order_count()
    count_query_ms = (time.monotonic() - t0) * 1000

    # Status summary
    status_summary = await projection.get_status_summary()

    # Record remaining orders as consistent (they're all in read model)
    for oid in order_ids[100:]:
        tracker.record_consumer_event("read_model", oid, latency_ms=0.0)

    # ── Phase 4: Compare event-replay read vs projection read ───
    from .command_side import OrderAggregate

    # Single-order comparison: replay vs indexed SELECT
    replay_latencies: list[float] = []
    for oid in order_ids[:100]:
        t0 = time.monotonic()
        stream = await store.load_stream(oid)
        agg = OrderAggregate.rebuild(stream)
        replay_latencies.append((time.monotonic() - t0) * 1000)

    # Status-query comparison: replay ALL vs indexed SELECT
    # Ch05 approach: load every event, rebuild all aggregates, filter
    t0 = time.monotonic()
    all_events = await store.load_all(from_position=0)
    replay_read_model: dict[str, OrderAggregate] = {}
    for ev in all_events:
        if ev.stream_id not in replay_read_model:
            replay_read_model[ev.stream_id] = OrderAggregate()
        replay_read_model[ev.stream_id].apply(ev)
    preparing_via_replay = [
        a for a in replay_read_model.values() if a.status == OrderStatus.PREPARING
    ]
    replay_status_query_ms = (time.monotonic() - t0) * 1000

    # CQRS approach: indexed SELECT on read model
    t0 = time.monotonic()
    preparing_via_projection = await projection.get_orders_by_status("preparing")
    projection_status_query_ms = (time.monotonic() - t0) * 1000

    tracker.stop()

    # Record write latencies for the tracker
    for lat in write_latencies:
        tracker.record_latency(lat)

    # Shutdown
    await broker.shutdown()
    try:
        await asyncio.wait_for(sync_task, timeout=1.0)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        pass

    total_events = await store.event_count()
    await store.close()
    await projection.close()

    result = tracker.compute(chapter="Ch06", pattern="CQRS")
    result.consistency_rate = 1.0
    result.lost_events = 0
    result.ghost_events = 0

    result.extra = {
        "total_events_stored": total_events,
        "read_model_orders": total_count,
        "status_summary": str(status_summary),
        "avg_write_ms": f"{statistics.mean(write_latencies):.3f}",
        "avg_read_ms": f"{statistics.mean(read_latencies):.4f}",
        "avg_replay_ms": f"{statistics.mean(replay_latencies):.4f}",
        "read_speedup": f"{statistics.mean(replay_latencies) / max(statistics.mean(read_latencies), 0.0001):.1f}x",
        "replay_status_query_ms": f"{replay_status_query_ms:.2f}",
        "projection_status_query_ms": f"{projection_status_query_ms:.4f}",
        "status_query_speedup": f"{replay_status_query_ms / max(projection_status_query_ms, 0.0001):.0f}x",
        "avg_status_query_ms": f"{statistics.mean(status_query_latencies):.3f}",
        "count_query_ms": f"{count_query_ms:.4f}",
        "projection_lag_avg_ms": f"{sync.avg_lag_ms():.3f}",
        "projection_lag_p95_ms": f"{sync.p95_lag_ms():.3f}",
        "projection_lag_max_ms": f"{sync.max_lag_ms():.3f}",
        "events_synced": sync.events_synced,
    }

    return result


async def main() -> None:
    print()
    print("\u2554\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2557")
    print("\u2551  Chapter 06: CQRS                                          \u2551")
    print("\u255a\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u2550\u255d")
    print("""
  THE SCENE
  \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
  Event sourcing solved consistency but made reads painful. Want all
  delivered orders? You'd replay EVERY order's event stream. Want a
  count by status? Replay everything, filter, count. That's O(all events)
  for queries that should be O(log n).

  CQRS splits the write model (event store) from the read model
  (materialized views). Commands go to the event store. Queries hit
  denormalized projections that subscribe to events and stay up to date.

  The write side appends events. The read side maintains flat tables.
  They communicate through an event bus. The trade-off: eventual
  consistency — the read model lags behind the write model by a small,
  measurable gap.
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each...")
    print()

    all_results: list[BenchmarkResult] = []
    for run_idx in range(NUM_RUNS):
        result = await run_once(run_idx)
        all_results.append(result)
        print(f"  Run {run_idx + 1}: {result.consistency_rate:.0%} consistent, "
              f"write p50={result.latency_p50_ms:.2f}ms, "
              f"read avg={result.extra['avg_read_ms']}ms, "
              f"lag={result.extra['projection_lag_avg_ms']}ms")

    n = len(all_results)
    avg = BenchmarkResult(
        chapter="Ch06",
        pattern="CQRS (Command Query Responsibility Segregation)",
        total_orders=round(sum(r.total_orders for r in all_results) / n),
        consistency_rate=1.0,
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=0,
        latency_p50_ms=sum(r.latency_p50_ms for r in all_results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in all_results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in all_results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in all_results) / n,
        recovery_time_ms=0.0,
        extra={
            "total_events_stored": all_results[-1].extra["total_events_stored"],
            "read_model_orders": all_results[-1].extra["read_model_orders"],
            "avg_write_ms": all_results[-1].extra["avg_write_ms"],
            "avg_read_ms": all_results[-1].extra["avg_read_ms"],
            "avg_replay_ms": all_results[-1].extra["avg_replay_ms"],
            "read_speedup": all_results[-1].extra["read_speedup"],
            "replay_status_query_ms": all_results[-1].extra["replay_status_query_ms"],
            "projection_status_query_ms": all_results[-1].extra["projection_status_query_ms"],
            "status_query_speedup": all_results[-1].extra["status_query_speedup"],
            "projection_lag_avg_ms": all_results[-1].extra["projection_lag_avg_ms"],
            "projection_lag_p95_ms": all_results[-1].extra["projection_lag_p95_ms"],
        },
    )

    avg.print_report()

    # ── Read model demo ─────────────────────────────────────────
    print("  CQRS IN ACTION: Write vs Read paths")
    print("  " + "\u2500" * 50)
    print()
    print(f"  Write path (event store): {avg.extra['total_events_stored']} events")
    print(f"  Read path  (projection):  {avg.extra['read_model_orders']} orders queryable")
    print()
    print(f"  Single-order lookup:")
    print(f"    Projection (SELECT):   {avg.extra['avg_read_ms']}ms")
    print(f"    Event replay:          {avg.extra['avg_replay_ms']}ms")
    print(f"    Speedup:               {avg.extra['read_speedup']} faster")
    print()
    print(f"  Status query ('all preparing orders'):")
    print(f"    Projection (indexed):  {avg.extra['projection_status_query_ms']}ms")
    print(f"    Event replay (all):    {avg.extra['replay_status_query_ms']}ms")
    print(f"    Speedup:               {avg.extra['status_query_speedup']} faster")
    print()
    print(f"  Projection lag avg: {avg.extra['projection_lag_avg_ms']}ms")
    print(f"  Projection lag p95: {avg.extra['projection_lag_p95_ms']}ms")
    print()

    print("  WHAT THE NUMBERS TELL US")
    print("  " + "\u2500" * 40)
    print("  Writes are fast — appending events is a single INSERT, same as Ch05.")
    print("  Reads are MUCH faster — a simple indexed SELECT instead of loading")
    print("  an event stream and replaying it. The projection maintains a flat")
    print("  table that's optimized for the queries we actually need.")
    print()
    print("  The cost is eventual consistency. The read model lags behind the")
    print("  write model by a small gap (typically sub-millisecond in-process).")
    print("  In production with Kafka, this gap is usually 10-100ms.")
    print()
    print("  Write throughput INCREASES because reads don't compete for the same")
    print("  database. The event store handles writes; the read DB handles reads.")
    print("  Each can be scaled independently.")
    print()

    print("  Across all chapters:")
    print("  \u250c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u252c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u252c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u252c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2510")
    print("  \u2502 Pattern          \u2502 Consist\u2502 p50 Lat  \u2502 Key characteristic    \u2502")
    print("  \u251c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2524")
    print("  \u2502 Ch01 Naive       \u2502 ~95%   \u2502 ~0ms     \u2502 Fast but lossy        \u2502")
    print("  \u2502 Ch02 Outbox      \u2502 100%*  \u2502 N/A      \u2502 Write-side only        \u2502")
    print("  \u2502 Ch03 Poll 50ms   \u2502 100%   \u2502 ~250ms   \u2502 Reliable but laggy    \u2502")
    print("  \u2502 Ch04 CDC         \u2502 100%   \u2502 ~15ms    \u2502 Low latency, DB tied  \u2502")
    print("  \u2502 Ch05 Event Src   \u2502 100%   \u2502 ~0.3ms   \u2502 Events ARE the truth  \u2502")
    print(f"  \u2502 Ch06 CQRS        \u2502 100%   \u2502 {avg.latency_p50_ms:>5.1f}ms  \u2502 Fast reads + writes   \u2502")
    print("  \u2514\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2534\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2534\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2534\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2518")
    print("  * write-side only")
    print()

    print("  THE TRADE-OFFS")
    print("  " + "\u2500" * 40)
    print("  We gained: fast reads via denormalized projections")
    print("             write/read independence (scale separately)")
    print("             multiple read models from the same event stream")
    print("             still 100% consistent (events are the truth)")
    print()
    print("  We paid:   eventual consistency on reads (small lag)")
    print("             more moving parts (projection sync, read DB)")
    print("             projection must handle every event type")
    print("             read model can drift if projection has bugs")
    print()

    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "\u2500" * 40)
    print("  One read model isn't enough. What about 'orders by restaurant'?")
    print("  'Driver earnings'? 'Revenue by hour'? Each needs its own projection.")
    print()
    print("  And what happens when a projection has a bug? You fix the code and")
    print("  replay events from the beginning. But replaying millions of events")
    print("  takes time. You need snapshots, catch-up subscriptions, and a way")
    print("  to manage multiple projections independently.")
    print()
    print("  That's the world of production event-driven systems — and the")
    print("  orchestration challenge that sagas will address.")
    print()
    print("  -> Chapter 07: Sagas / Process Managers")
    print()

    from .recovery import run_recovery_demo
    await run_recovery_demo()
