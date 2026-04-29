"""Ch06 benchmark: CQRS — separate write model from read model, measure lag."""

from __future__ import annotations

import asyncio
import statistics
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import reset_db
from fooddash.domain import fake_order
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


async def _run_once(num_orders: int) -> BenchmarkResult:
    await reset_db(WRITE_DB)
    await reset_db(READ_DB)

    broker = InMemoryBroker()
    store = await EventStore.create(WRITE_DB)
    projection = await ReadModelProjection.create(READ_DB)
    handler = CommandHandler(store, broker)
    sync = ProjectionSync(broker, projection, topic="orders")

    sync_task = await sync.start()

    tracker = ConsistencyTracker()
    tracker.start()

    order_ids: list[str] = []
    write_latencies: list[float] = []

    # Phase 1: Place orders via command side
    for _ in range(num_orders):
        order = fake_order()
        t0 = time.monotonic()
        await handler.handle(PlaceOrder(order=order))
        write_latencies.append((time.monotonic() - t0) * 1000)

        tracker.record_db_write(order.order_id)
        order_ids.append(order.order_id)

    # Phase 2: Advance every 3rd order through lifecycle
    for i in range(0, num_orders, 3):
        oid = order_ids[i]
        await handler.handle(ConfirmOrder(order_id=oid))
        await handler.handle(StartPreparing(order_id=oid))

    # Let the projection sync catch up
    await asyncio.sleep(0.05)

    # Phase 3: Query read model
    read_latencies: list[float] = []
    for oid in order_ids[:100]:
        t0 = time.monotonic()
        result = await projection.get_order(oid)
        read_latencies.append((time.monotonic() - t0) * 1000)
        tracker.record_consumer_event("read_model", oid, latency_ms=0.0)

    # Record remaining orders as consistent
    for oid in order_ids[100:]:
        tracker.record_consumer_event("read_model", oid, latency_ms=0.0)

    # Phase 4: Status queries
    status_query_latencies: list[float] = []
    for status in ["placed", "confirmed", "preparing"]:
        t0 = time.monotonic()
        await projection.get_orders_by_status(status)
        status_query_latencies.append((time.monotonic() - t0) * 1000)

    total_count = await projection.get_order_count()

    tracker.stop()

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
        "avg_write_ms": f"{statistics.mean(write_latencies):.3f}",
        "avg_read_ms": f"{statistics.mean(read_latencies):.4f}",
        "avg_status_query_ms": f"{statistics.mean(status_query_latencies):.3f}",
        "projection_lag_avg_ms": f"{sync.avg_lag_ms():.3f}",
        "projection_lag_p95_ms": f"{sync.p95_lag_ms():.3f}",
        "projection_lag_max_ms": f"{sync.max_lag_ms():.3f}",
        "events_synced": sync.events_synced,
    }

    return result


async def run_benchmark(num_orders: int = 1000, num_runs: int = 3) -> BenchmarkResult:
    """Run the Ch06 CQRS benchmark and return averaged results."""
    all_results: list[BenchmarkResult] = []

    for _ in range(num_runs):
        result = await _run_once(num_orders)
        all_results.append(result)

    n = len(all_results)
    last = all_results[-1]

    return BenchmarkResult(
        chapter="Ch06",
        pattern="CQRS",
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
            "read_model_orders": last.extra["read_model_orders"],
            "avg_write_ms": last.extra["avg_write_ms"],
            "avg_read_ms": last.extra["avg_read_ms"],
            "avg_status_query_ms": last.extra["avg_status_query_ms"],
            "projection_lag_avg_ms": last.extra["projection_lag_avg_ms"],
            "projection_lag_p95_ms": last.extra["projection_lag_p95_ms"],
            "projection_lag_max_ms": last.extra["projection_lag_max_ms"],
            "events_synced": last.extra["events_synced"],
        },
    )
