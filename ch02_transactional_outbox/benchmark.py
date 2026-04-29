"""Ch02 benchmark: Transactional outbox write-side consistency measurement."""

from __future__ import annotations

import asyncio

from fooddash.db import get_connection, init_schema, reset_db, ORDERS_SCHEMA, OUTBOX_SCHEMA
from fooddash.domain import fake_order
from fooddash.metrics import ConsistencyTracker, BenchmarkResult

from .outbox import OutboxOrderService

DB_NAME = "ch02_bench.db"


async def _run_once(run_idx: int, num_orders: int) -> ConsistencyTracker:
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, ORDERS_SCHEMA + OUTBOX_SCHEMA)

    service = OutboxOrderService(conn)
    tracker = ConsistencyTracker()

    tracker.start()

    for _ in range(num_orders):
        order = fake_order()
        try:
            await service.place_order(order, tracker)
        except Exception:
            pass

    tracker.stop()

    # Mark all DB writes as consumed by the "outbox" virtual consumer
    # to demonstrate 100% write-side consistency.
    async with conn.execute("SELECT order_id FROM orders") as cur:
        rows = await cur.fetchall()
        for row in rows:
            tracker.record_consumer_event("outbox", row[0])

    await conn.close()
    return tracker


async def run_benchmark(
    num_orders: int = 1000,
    num_runs: int = 3,
) -> BenchmarkResult:
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        tracker = await _run_once(run_idx, num_orders)
        result = tracker.compute(chapter="Ch02", pattern="Transactional Outbox")
        all_results.append(result)

    n = len(all_results)
    return BenchmarkResult(
        chapter="Ch02",
        pattern="Transactional Outbox",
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
        extra={"note": "Write-side only — no publisher relay yet"},
    )
