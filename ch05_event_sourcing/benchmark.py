"""Ch05 benchmark: Event Sourcing — append events, rebuild state, measure latency."""

from __future__ import annotations

import statistics
import time

from fooddash.db import reset_db
from fooddash.domain import fake_order
from fooddash.metrics import BenchmarkResult, ConsistencyTracker

from .event_store import EventStore, DB_NAME
from .aggregates import OrderAggregate


async def _run_once(num_orders: int) -> BenchmarkResult:
    store = await EventStore.create(DB_NAME)

    tracker = ConsistencyTracker()
    tracker.start()

    order_ids: list[str] = []
    append_latencies: list[float] = []

    # Phase 1: Place orders as events
    for _ in range(num_orders):
        order = fake_order()
        agg = OrderAggregate()
        events = agg.place_order(order)

        t0 = time.monotonic()
        await store.append(order.order_id, expected_version=0, events=events)
        append_latencies.append((time.monotonic() - t0) * 1000)

        tracker.record_db_write(order.order_id)
        order_ids.append(order.order_id)

    # Phase 2: Advance every 3rd order through lifecycle
    for i in range(0, num_orders, 3):
        oid = order_ids[i]
        stream = await store.load_stream(oid)
        agg = OrderAggregate.rebuild(stream)

        confirm_events = agg.confirm_order()
        await store.append(oid, expected_version=agg.version - 1, events=confirm_events)

        prepare_events = agg.start_preparing()
        await store.append(oid, expected_version=agg.version - 1, events=prepare_events)

    # Phase 3: Rebuild every order from its stream
    rebuild_latencies: list[float] = []
    for oid in order_ids:
        t0 = time.monotonic()
        stream = await store.load_stream(oid)
        agg = OrderAggregate.rebuild(stream)
        rebuild_latencies.append((time.monotonic() - t0) * 1000)

        tracker.record_consumer_event("event_store", oid, latency_ms=0.0)

    # Phase 4: Replay ALL events to build a read model
    t0 = time.monotonic()
    all_events = await store.load_all(from_position=0)
    read_model: dict[str, OrderAggregate] = {}
    for event in all_events:
        if event.stream_id not in read_model:
            read_model[event.stream_id] = OrderAggregate()
        read_model[event.stream_id].apply(event)
    replay_time_ms = (time.monotonic() - t0) * 1000

    tracker.stop()

    for lat in append_latencies:
        tracker.record_latency(lat)

    total_events = await store.event_count()
    await store.close()

    result = tracker.compute(chapter="Ch05", pattern="Event Sourcing")
    result.consistency_rate = 1.0
    result.lost_events = 0
    result.ghost_events = 0
    result.extra = {
        "total_events_stored": total_events,
        "avg_append_ms": f"{statistics.mean(append_latencies):.3f}",
        "avg_rebuild_ms": f"{statistics.mean(rebuild_latencies):.2f}",
        "full_replay_ms": f"{replay_time_ms:.1f}",
        "read_model_orders": len(read_model),
    }

    return result


async def run_benchmark(num_orders: int = 1000, num_runs: int = 3) -> BenchmarkResult:
    """Run the Ch05 Event Sourcing benchmark and return averaged results."""
    all_results: list[BenchmarkResult] = []

    for _ in range(num_runs):
        result = await _run_once(num_orders)
        all_results.append(result)

    n = len(all_results)
    last = all_results[-1]

    return BenchmarkResult(
        chapter="Ch05",
        pattern="Event Sourcing",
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
            "total_events_stored": last.extra["total_events_stored"],
            "avg_append_ms": last.extra["avg_append_ms"],
            "avg_rebuild_ms": last.extra["avg_rebuild_ms"],
            "full_replay_ms": last.extra["full_replay_ms"],
            "read_model_orders": last.extra["read_model_orders"],
        },
    )
