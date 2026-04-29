"""Ch01 benchmark: Naive dual writes consistency measurement."""

from __future__ import annotations

import asyncio

from fooddash.broker import InMemoryBroker
from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA
from fooddash.domain import fake_order
from fooddash.errors import FailureInjector
from fooddash.metrics import ConsistencyTracker, BenchmarkResult

from .orders_service import NaiveOrderService
from .consumers import run_consumer

DB_NAME = "ch01_bench.db"


async def _run_once(
    run_idx: int,
    num_orders: int,
    failure_rate: float,
) -> ConsistencyTracker:
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA)

    broker = InMemoryBroker()
    injector = FailureInjector(failure_rate=failure_rate, seed=run_idx * 42)
    tracker = ConsistencyTracker()

    service = NaiveOrderService(conn, broker, injector)

    stop = asyncio.Event()
    consumer_tasks = [
        asyncio.create_task(run_consumer("billing", broker, tracker, stop)),
        asyncio.create_task(run_consumer("kitchen", broker, tracker, stop)),
        asyncio.create_task(run_consumer("analytics", broker, tracker, stop)),
    ]
    await asyncio.sleep(0.01)

    tracker.start()

    for _ in range(num_orders):
        order = fake_order()
        try:
            await service.place_order(order, tracker)
        except Exception:
            pass

    await asyncio.sleep(0.1)
    tracker.stop()
    stop.set()
    await broker.shutdown()

    for t in consumer_tasks:
        await t

    await conn.close()
    return tracker


async def run_benchmark(
    num_orders: int = 1000,
    num_runs: int = 3,
    failure_rate: float = 0.05,
) -> BenchmarkResult:
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        tracker = await _run_once(run_idx, num_orders, failure_rate)
        result = tracker.compute(chapter="Ch01", pattern="Naive Dual Writes")
        all_results.append(result)

    n = len(all_results)
    return BenchmarkResult(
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
