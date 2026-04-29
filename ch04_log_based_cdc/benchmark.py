"""Ch04 benchmark: Log-based CDC consistency and latency measurement."""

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

DB_NAME = "ch04_bench.db"


async def _write_order_plain(conn, order: Order) -> float:
    """Write order normally -- CDC trigger captures the change automatically."""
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


async def _run_consumer(
    name: str,
    broker: InMemoryBroker,
    tracker: ConsistencyTracker,
    stop: asyncio.Event,
) -> None:
    queue = await broker.subscribe("orders")
    while not stop.is_set():
        try:
            event = await asyncio.wait_for(queue.get(), timeout=0.05)
        except asyncio.TimeoutError:
            continue
        if event is None:
            break
        tracker.record_consumer_event(name, event.aggregate_id)


async def _run_once(run_idx: int, num_orders: int) -> BenchmarkResult:
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA)
    await setup_cdc(conn)

    broker = InMemoryBroker()
    tracker = ConsistencyTracker()
    cdc = CDCReader(conn, broker, poll_interval=0.01)

    stop = asyncio.Event()
    consumer_tasks = [
        asyncio.create_task(_run_consumer("billing", broker, tracker, stop)),
        asyncio.create_task(_run_consumer("kitchen", broker, tracker, stop)),
        asyncio.create_task(_run_consumer("analytics", broker, tracker, stop)),
    ]
    cdc_task = asyncio.create_task(cdc.run(stop))
    await asyncio.sleep(0.01)

    tracker.start()
    write_times: dict[str, float] = {}

    for _ in range(num_orders):
        order = fake_order()
        t = await _write_order_plain(conn, order)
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

    # Compute latencies from write time to CDC publish time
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
    return result


async def run_benchmark(
    num_orders: int = 1000,
    num_runs: int = 3,
) -> BenchmarkResult:
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        result = await _run_once(run_idx, num_orders)
        all_results.append(result)

    n = len(all_results)
    return BenchmarkResult(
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
