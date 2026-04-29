"""Ch03 benchmark: Polling publisher with two poll intervals."""

from __future__ import annotations

import asyncio
import json
import time

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA, OUTBOX_SCHEMA
from fooddash.domain import fake_order, order_placed_event, Order
from fooddash.metrics import ConsistencyTracker, BenchmarkResult

from .publisher import PollingPublisher

DB_NAME = "ch03_bench.db"


async def _place_order_with_outbox(conn, order: Order) -> float:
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


async def _run_single(
    poll_interval: float,
    label: str,
    num_orders: int,
    num_runs: int,
) -> BenchmarkResult:
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        await reset_db(DB_NAME)
        conn = await get_connection(DB_NAME)
        await init_schema(conn, ORDERS_SCHEMA + OUTBOX_SCHEMA)

        broker = InMemoryBroker()
        tracker = ConsistencyTracker()
        publisher = PollingPublisher(conn, broker, poll_interval=poll_interval)

        stop = asyncio.Event()
        consumer_tasks = [
            asyncio.create_task(_run_consumer("billing", broker, tracker, stop)),
            asyncio.create_task(_run_consumer("kitchen", broker, tracker, stop)),
            asyncio.create_task(_run_consumer("analytics", broker, tracker, stop)),
        ]
        publisher_task = asyncio.create_task(publisher.run(stop))
        await asyncio.sleep(0.01)

        tracker.start()
        write_times: dict[str, float] = {}

        for _ in range(num_orders):
            order = fake_order()
            t = await _place_order_with_outbox(conn, order)
            tracker.record_db_write(order.order_id)
            write_times[order.order_id] = t

        # Wait for publisher to drain the outbox
        for _ in range(100):
            async with conn.execute("SELECT COUNT(*) FROM outbox WHERE published = 0") as cur:
                pending = (await cur.fetchone())[0]
            if pending == 0:
                break
            await asyncio.sleep(poll_interval)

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


async def run_benchmark(
    num_orders: int = 1000,
    num_runs: int = 3,
) -> list[BenchmarkResult]:
    result_500 = await _run_single(0.5, "Polling Publisher (500ms)", num_orders, num_runs)
    result_50 = await _run_single(0.05, "Polling Publisher (50ms)", num_orders, num_runs)
    return [result_500, result_50]
