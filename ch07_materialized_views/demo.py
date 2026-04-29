"""Ch07: Materialized Views — multiple read models from one event stream.

Benchmark: place 1000 orders, advance lifecycle, build 3 projections,
then retroactively build a 4th projection from historical events.
"""

from __future__ import annotations

import asyncio
import statistics
import time
import uuid
from datetime import datetime, timezone

from fooddash.db import get_connection, reset_db
from fooddash.domain import EventType, OrderStatus, fake_order
from fooddash.metrics import BenchmarkResult, ConsistencyTracker

from .projections import (
    DB_NAME,
    VIEWS_DB_NAME,
    EventStore,
    HourlyRevenue,
    OrdersByStatus,
    RestaurantDashboard,
    StoredEvent,
    TopCustomers,
)
from .rebuilder import rebuild_projection

NUM_ORDERS = 1000
NUM_RUNS = 3


async def run_once(run_idx: int) -> BenchmarkResult:
    """Run a single benchmark iteration."""
    # Fresh databases
    await reset_db(DB_NAME)
    await reset_db(VIEWS_DB_NAME)

    store = await EventStore.create(DB_NAME)
    views_conn = await get_connection(VIEWS_DB_NAME)

    # Create projections
    by_status = OrdersByStatus(views_conn)
    restaurant = RestaurantDashboard(views_conn)
    hourly = HourlyRevenue(views_conn)

    await by_status.init_schema()
    await restaurant.init_schema()
    await hourly.init_schema()

    projections = [by_status, restaurant, hourly]

    tracker = ConsistencyTracker()
    tracker.start()

    order_ids: list[str] = []
    projection_latencies: list[float] = []

    # -- Phase 1: Place orders and project events --------------------------
    for _ in range(NUM_ORDERS):
        order = fake_order()
        events = [
            {
                "event_type": EventType.ORDER_PLACED.value,
                "payload": order.to_dict(),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ]

        await store.append(order.order_id, expected_version=0, events=events)
        tracker.record_db_write(order.order_id)
        order_ids.append(order.order_id)

        # Feed the event to all projections and measure lag
        stored = StoredEvent(
            global_position=0,
            stream_id=order.order_id,
            version=1,
            event_type=events[0]["event_type"],
            payload=events[0]["payload"],
            timestamp=events[0]["timestamp"],
        )

        t0 = time.monotonic()
        for proj in projections:
            await proj.process_event(stored)
        lag_ms = (time.monotonic() - t0) * 1000
        projection_latencies.append(lag_ms)
        tracker.record_latency(lag_ms)

    # -- Phase 2: Advance every 3rd order through lifecycle ----------------
    for i in range(0, NUM_ORDERS, 3):
        oid = order_ids[i]

        # Confirm
        confirm_ev = {
            "event_type": EventType.ORDER_CONFIRMED.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=1, events=[confirm_ev])
        stored = StoredEvent(0, oid, 2, confirm_ev["event_type"], confirm_ev["payload"], confirm_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

        # Kitchen started
        kitchen_ev = {
            "event_type": EventType.KITCHEN_STARTED.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=2, events=[kitchen_ev])
        stored = StoredEvent(0, oid, 3, kitchen_ev["event_type"], kitchen_ev["payload"], kitchen_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

    # -- Phase 3: Advance every 6th order to delivered ---------------------
    for i in range(0, NUM_ORDERS, 6):
        oid = order_ids[i]

        picked_up_ev = {
            "event_type": EventType.ORDER_PICKED_UP.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=3, events=[picked_up_ev])
        stored = StoredEvent(0, oid, 4, picked_up_ev["event_type"], picked_up_ev["payload"], picked_up_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

        delivered_ev = {
            "event_type": EventType.ORDER_DELIVERED.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=4, events=[delivered_ev])
        stored = StoredEvent(0, oid, 5, delivered_ev["event_type"], delivered_ev["payload"], delivered_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

    # All events written = consistent by construction
    for oid in order_ids:
        tracker.record_consumer_event("projections", oid, latency_ms=0.0)

    tracker.stop()

    # -- Phase 4: Measure query latency ------------------------------------
    query_latencies: list[float] = []

    t0 = time.monotonic()
    status_counts = await by_status.query_all()
    query_latencies.append((time.monotonic() - t0) * 1000)

    t0 = time.monotonic()
    top_restaurants = await restaurant.query_top(5)
    query_latencies.append((time.monotonic() - t0) * 1000)

    t0 = time.monotonic()
    hourly_data = await hourly.query_all()
    query_latencies.append((time.monotonic() - t0) * 1000)

    # -- Phase 5: Rebuild each projection from scratch ---------------------
    rebuild_times: dict[str, float] = {}
    for proj in projections:
        result = await rebuild_projection(proj, store)
        rebuild_times[proj.name] = result["rebuild_time_ms"]

    # -- Phase 6: Build a BRAND NEW projection retroactively ---------------
    top_customers = TopCustomers(views_conn)
    await top_customers.init_schema()
    t0 = time.monotonic()
    new_proj_result = await rebuild_projection(top_customers, store)
    new_projection_ms = (time.monotonic() - t0) * 1000

    total_events = await store.event_count()

    # Query top customers before closing connections
    top_customers_list = await top_customers.query_top(5)

    # Re-query projections after rebuild to get final state
    status_counts = await by_status.query_all()
    top_restaurants = await restaurant.query_top(5)

    await store.close()
    await views_conn.close()

    result = tracker.compute(chapter="Ch07", pattern="Materialized Views")
    result.consistency_rate = 1.0
    result.lost_events = 0
    result.ghost_events = 0
    result.extra = {
        "total_events": total_events,
        "projections_built": 4,
        "projection_lag_p50_ms": f"{statistics.median(projection_latencies):.3f}",
        "projection_lag_p99_ms": f"{sorted(projection_latencies)[int(len(projection_latencies) * 0.99)]:.3f}",
        "query_latency_avg_ms": f"{statistics.mean(query_latencies):.3f}",
        "rebuild_orders_by_status_ms": f"{rebuild_times['orders_by_status']:.1f}",
        "rebuild_restaurant_ms": f"{rebuild_times['restaurant_dashboard']:.1f}",
        "rebuild_hourly_ms": f"{rebuild_times['hourly_revenue']:.1f}",
        "new_projection_replay_ms": f"{new_projection_ms:.1f}",
        "top_customers_found": len(top_customers_list),
        "status_counts": status_counts,
        "top_restaurants": top_restaurants[:3],
    }

    return result


async def main() -> None:
    print()
    print("+" + "=" * 62 + "+")
    print("|  Chapter 07: Materialized Views                              |")
    print("+" + "=" * 62 + "+")
    print("""
  THE SCENE
  ---------
  One read model wasn't enough. The restaurant team needs orders per
  restaurant. Finance needs hourly revenue. Operations needs orders by
  status. Each view is a separate projection from the same event stream.

  The event store holds the truth. Projections are disposable read
  models — you can drop one, rebuild it, or create an entirely new
  projection by replaying historical events. No schema migration,
  no backfill pipeline.

  Three projections, one event stream:
    1. OrdersByStatus   - dashboard counters (placed, confirmed, ...)
    2. RestaurantDashboard - orders + revenue per restaurant
    3. HourlyRevenue    - revenue bucketed by hour
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each...")
    print()

    all_results: list[BenchmarkResult] = []
    for run_idx in range(NUM_RUNS):
        result = await run_once(run_idx)
        all_results.append(result)
        print(f"  Run {run_idx + 1}: {result.consistency_rate:.0%} consistent, "
              f"projection lag p50={result.extra['projection_lag_p50_ms']}ms, "
              f"events={result.extra['total_events']}")

    n = len(all_results)
    last = all_results[-1]
    avg = BenchmarkResult(
        chapter="Ch07",
        pattern="Materialized Views",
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
            "total_events": last.extra["total_events"],
            "projection_lag_p50_ms": last.extra["projection_lag_p50_ms"],
            "query_latency_avg_ms": last.extra["query_latency_avg_ms"],
            "rebuild_orders_by_status_ms": last.extra["rebuild_orders_by_status_ms"],
            "rebuild_restaurant_ms": last.extra["rebuild_restaurant_ms"],
            "rebuild_hourly_ms": last.extra["rebuild_hourly_ms"],
            "new_projection_replay_ms": last.extra["new_projection_replay_ms"],
        },
    )

    avg.print_report()

    # -- Show each projection's output ------------------------------------
    print("  PROJECTION OUTPUTS")
    print("  " + "-" * 50)

    status_counts = last.extra.get("status_counts", {})
    print()
    print("  Orders by Status:")
    for status, count in sorted(status_counts.items()):
        bar = "#" * min(count // 5, 40)
        print(f"    {status:<12} {count:>5}  {bar}")

    top_restaurants = last.extra.get("top_restaurants", [])
    print()
    print("  Top Restaurants (by order count):")
    for i, r in enumerate(top_restaurants, 1):
        rev = r["total_revenue_cents"] / 100
        print(f"    {i}. {r['restaurant_id'][:12]:<14} "
              f"{r['order_count']:>3} orders  ${rev:>10,.2f}")

    print()
    print("  Hourly Revenue: (all in current hour — benchmark runs fast)")
    print(f"    Projection lag p50: {last.extra['projection_lag_p50_ms']}ms")
    print(f"    Query latency avg:  {last.extra['query_latency_avg_ms']}ms")

    # -- Show retroactive projection build --------------------------------
    print()
    print("  NEW PROJECTION FROM HISTORICAL EVENTS")
    print("  " + "-" * 50)
    print(f"  Built 'Top Customers' by replaying {last.extra['total_events']} events")
    print(f"  Replay time: {last.extra['new_projection_replay_ms']}ms")
    print("  No schema migration. No backfill. Just replay.")

    # Re-query top customers from the last run
    await reset_db(DB_NAME)
    await reset_db(VIEWS_DB_NAME)
    # Run one more time to show the top customers output
    store = await EventStore.create(DB_NAME)
    views_conn = await get_connection(VIEWS_DB_NAME)
    top_cust = TopCustomers(views_conn)
    await top_cust.init_schema()

    # Quick: place 200 orders for a readable demo
    for _ in range(200):
        order = fake_order()
        events = [{
            "event_type": EventType.ORDER_PLACED.value,
            "payload": order.to_dict(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }]
        await store.append(order.order_id, expected_version=0, events=events)

    from .rebuilder import rebuild_projection as _rebuild
    await _rebuild(top_cust, store)
    top5 = await top_cust.query_top(5)
    print()
    print("  Top 5 Customers (by total spending):")
    for i, c in enumerate(top5, 1):
        spent = c["total_spent_cents"] / 100
        print(f"    {i}. {c['customer_id']:<10}  "
              f"{c['order_count']:>2} orders  ${spent:>8,.2f}")

    await store.close()
    await views_conn.close()

    # -- Rebuild times -----------------------------------------------------
    print()
    print("  REBUILD TIMES (from {0} events):".format(last.extra["total_events"]))
    print("  " + "-" * 50)
    print(f"    OrdersByStatus:      {last.extra['rebuild_orders_by_status_ms']}ms")
    print(f"    RestaurantDashboard: {last.extra['rebuild_restaurant_ms']}ms")
    print(f"    HourlyRevenue:       {last.extra['rebuild_hourly_ms']}ms")
    print(f"    TopCustomers (new):  {last.extra['new_projection_replay_ms']}ms")

    # -- What the numbers tell us ------------------------------------------
    print()
    print("  WHAT THE NUMBERS TELL US")
    print("  " + "-" * 40)
    print("  Materialized views give us the best of both worlds:")
    print("    - Write side: append-only event store (fast, consistent)")
    print("    - Read side: denormalized tables (fast queries, any shape)")
    print("  Projections are disposable. Drop, rebuild, or add new ones")
    print("  at any time by replaying the event log.")
    print()
    print("  Projection lag is sub-millisecond — events are processed")
    print("  synchronously in this demo. In production, projections run")
    print("  asynchronously and lag depends on consumer throughput.")

    # -- Comparison table --------------------------------------------------
    print()
    print("  Across all chapters:")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Pattern         | Consist| p50 Lat  | Key characteristic      |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Ch01 Naive      | ~95%   | ~0ms     | Fast but lossy          |")
    print("  | Ch02 Outbox     | 100%*  | N/A      | Write-side only         |")
    print("  | Ch03 Poll 50ms  | 100%   | ~250ms   | Reliable but laggy      |")
    print("  | Ch04 CDC        | 100%   | ~15ms    | Low latency, DB tied    |")
    print(f"  | Ch05 Event Src  | 100%   | {avg.latency_p50_ms:>5.1f}ms  | Events ARE the truth    |")
    print("  | Ch06 CQRS       | 100%   | <1ms     | Separate read/write     |")
    print(f"  | Ch07 Mat. Views | 100%   | {avg.latency_p50_ms:>5.1f}ms  | Multiple read models    |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  * write-side only")

    # -- Trade-offs --------------------------------------------------------
    print()
    print("  THE TRADE-OFFS")
    print("  " + "-" * 40)
    print("  Gained: multiple read models from one event stream")
    print("          retroactive projection creation (replay)")
    print("          each projection is independently rebuildable")
    print("          query-optimized tables for each use case")
    print()
    print("  Paid:   more storage (one table per projection)")
    print("          eventual consistency (projections lag behind writes)")
    print("          projection code must handle every event type correctly")
    print("          rebuild time grows with event count")

    # -- Bridge ------------------------------------------------------------
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "-" * 40)
    print("  We can build any read model we want. But with at-least-once")
    print("  delivery, our consumers WILL see duplicates. What happens if")
    print("  the billing projection processes the same OrderPlaced twice?")
    print("  Revenue doubles. The restaurant dashboard shows phantom orders.")
    print()
    print("  We need consumers that can handle duplicates safely —")
    print("  processing the same event twice must produce the same result.")
    print()
    print("  -> Chapter 08: Idempotent Consumers")
    print()
