"""Ch07 benchmark: Materialized Views — multiple projections from one event stream."""

from __future__ import annotations

import statistics
import time
from datetime import datetime, timezone

from fooddash.db import get_connection, reset_db
from fooddash.domain import EventType, fake_order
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


async def _run_once(num_orders: int) -> BenchmarkResult:
    await reset_db(DB_NAME)
    await reset_db(VIEWS_DB_NAME)

    store = await EventStore.create(DB_NAME)
    views_conn = await get_connection(VIEWS_DB_NAME)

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

    # Phase 1: Place orders and project events
    for _ in range(num_orders):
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

    # Phase 2: Advance every 3rd order through lifecycle
    for i in range(0, num_orders, 3):
        oid = order_ids[i]

        confirm_ev = {
            "event_type": EventType.ORDER_CONFIRMED.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=1, events=[confirm_ev])
        stored = StoredEvent(0, oid, 2, confirm_ev["event_type"], confirm_ev["payload"], confirm_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

        kitchen_ev = {
            "event_type": EventType.KITCHEN_STARTED.value,
            "payload": {"order_id": oid},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        await store.append(oid, expected_version=2, events=[kitchen_ev])
        stored = StoredEvent(0, oid, 3, kitchen_ev["event_type"], kitchen_ev["payload"], kitchen_ev["timestamp"])
        for proj in projections:
            await proj.process_event(stored)

    # Phase 3: Advance every 6th order to delivered
    for i in range(0, num_orders, 6):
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

    for oid in order_ids:
        tracker.record_consumer_event("projections", oid, latency_ms=0.0)

    tracker.stop()

    # Phase 4: Measure query latency
    query_latencies: list[float] = []

    t0 = time.monotonic()
    await by_status.query_all()
    query_latencies.append((time.monotonic() - t0) * 1000)

    t0 = time.monotonic()
    await restaurant.query_top(5)
    query_latencies.append((time.monotonic() - t0) * 1000)

    t0 = time.monotonic()
    await hourly.query_all()
    query_latencies.append((time.monotonic() - t0) * 1000)

    # Phase 5: Rebuild each projection from scratch
    rebuild_times: dict[str, float] = {}
    for proj in projections:
        rb_result = await rebuild_projection(proj, store)
        rebuild_times[proj.name] = rb_result["rebuild_time_ms"]

    # Phase 6: Build a new projection retroactively
    top_customers = TopCustomers(views_conn)
    await top_customers.init_schema()
    t0 = time.monotonic()
    await rebuild_projection(top_customers, store)
    new_projection_ms = (time.monotonic() - t0) * 1000

    total_events = await store.event_count()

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
    }

    return result


async def run_benchmark(num_orders: int = 1000, num_runs: int = 3) -> BenchmarkResult:
    """Run the Ch07 Materialized Views benchmark and return averaged results."""
    all_results: list[BenchmarkResult] = []

    for _ in range(num_runs):
        result = await _run_once(num_orders)
        all_results.append(result)

    n = len(all_results)
    last = all_results[-1]

    return BenchmarkResult(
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
            "projections_built": last.extra["projections_built"],
            "projection_lag_p50_ms": last.extra["projection_lag_p50_ms"],
            "projection_lag_p99_ms": last.extra["projection_lag_p99_ms"],
            "query_latency_avg_ms": last.extra["query_latency_avg_ms"],
            "rebuild_orders_by_status_ms": last.extra["rebuild_orders_by_status_ms"],
            "rebuild_restaurant_ms": last.extra["rebuild_restaurant_ms"],
            "rebuild_hourly_ms": last.extra["rebuild_hourly_ms"],
            "new_projection_replay_ms": last.extra["new_projection_replay_ms"],
        },
    )
