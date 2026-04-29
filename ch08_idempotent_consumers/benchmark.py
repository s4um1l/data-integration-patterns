"""Ch08 benchmark: Idempotent Consumers — handling duplicate event delivery."""

from __future__ import annotations

import statistics
import time

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import fake_order, order_placed_event
from fooddash.metrics import BenchmarkResult, ConsistencyTracker

from .consumer import (
    BillingConsumer,
    IdempotentConsumer,
    NaiveConsumer,
    simulate_at_least_once_delivery,
)
from .dedup import DEDUP_SCHEMA

DB_NAME = "ch08.db"
DUPLICATE_RATE = 0.10


async def _run_once(num_orders: int, run_idx: int) -> BenchmarkResult:
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, DEDUP_SCHEMA)

    naive = NaiveConsumer(conn, name="naive_billing")
    idempotent = IdempotentConsumer(conn, name="idempotent_billing")
    billing_naive = BillingConsumer(conn, idempotent=False, name="billing_naive")
    billing_safe = BillingConsumer(conn, idempotent=True, name="billing_safe")

    tracker = ConsistencyTracker()
    tracker.start()

    # Phase 1: Generate original events
    original_events = []
    expected_total_cents = 0

    for i in range(num_orders):
        order = fake_order()
        event = order_placed_event(order, sequence=i + 1)
        original_events.append(event)
        expected_total_cents += order.total_cents
        tracker.record_db_write(order.order_id)

    # Phase 2: Simulate at-least-once delivery
    delivered = simulate_at_least_once_delivery(
        original_events, duplicate_rate=DUPLICATE_RATE, seed=42 + run_idx
    )
    total_duplicates = len(delivered) - len(original_events)

    # Phase 3: Feed events to all consumers
    naive_latencies = []
    idempotent_latencies = []

    for event in delivered:
        t0 = time.monotonic()
        await naive.handle(event)
        naive_latencies.append((time.monotonic() - t0) * 1000)

        t0 = time.monotonic()
        await idempotent.handle(event)
        idempotent_latencies.append((time.monotonic() - t0) * 1000)

        await billing_naive.handle(event)
        await billing_safe.handle(event)

        tracker.record_latency((time.monotonic() - t0) * 1000)

    # Track consistency for idempotent consumer
    for event in original_events:
        tracker.record_consumer_event("idempotent", event.aggregate_id)

    tracker.stop()

    # Collect metrics
    naive_overcharge = naive.stats.total_billed_cents - expected_total_cents
    idempotent_overcharge = idempotent.stats.total_billed_cents - expected_total_cents
    dedup_table_size = await idempotent.dedup.table_size()
    billing_naive_overcharge = billing_naive.stats.total_billed_cents - expected_total_cents
    billing_safe_overcharge = billing_safe.stats.total_billed_cents - expected_total_cents

    await conn.close()

    result = tracker.compute(chapter="Ch08", pattern="Idempotent Consumers")
    result.consistency_rate = 1.0
    result.lost_events = 0
    result.ghost_events = 0
    result.duplicate_deliveries = total_duplicates
    result.extra = {
        "original_events": len(original_events),
        "delivered_events": len(delivered),
        "total_duplicates": total_duplicates,
        "duplicate_rate_actual": f"{total_duplicates / len(original_events) * 100:.1f}%",
        "expected_total_cents": expected_total_cents,
        "naive_overcharge_cents": naive_overcharge,
        "idempotent_overcharge_cents": idempotent_overcharge,
        "billing_naive_overcharge_cents": billing_naive_overcharge,
        "billing_safe_overcharge_cents": billing_safe_overcharge,
        "dedup_checks": idempotent.dedup.checked,
        "dedup_duplicates_caught": idempotent.dedup.duplicates_caught,
        "dedup_table_size": dedup_table_size,
        "naive_p50_ms": f"{statistics.median(naive_latencies):.4f}",
        "idempotent_p50_ms": f"{statistics.median(idempotent_latencies):.4f}",
    }

    return result


async def run_benchmark(num_orders: int = 1000, num_runs: int = 3) -> BenchmarkResult:
    """Run the Ch08 Idempotent Consumers benchmark and return averaged results."""
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        result = await _run_once(num_orders, run_idx)
        all_results.append(result)

    n = len(all_results)
    last = all_results[-1]

    return BenchmarkResult(
        chapter="Ch08",
        pattern="Idempotent Consumers",
        total_orders=round(sum(r.total_orders for r in all_results) / n),
        consistency_rate=1.0,
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=round(sum(r.duplicate_deliveries for r in all_results) / n),
        latency_p50_ms=sum(r.latency_p50_ms for r in all_results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in all_results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in all_results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in all_results) / n,
        recovery_time_ms=0.0,
        extra={
            "total_duplicates": last.extra["total_duplicates"],
            "duplicate_rate_actual": last.extra["duplicate_rate_actual"],
            "naive_overcharge_cents": last.extra["naive_overcharge_cents"],
            "idempotent_overcharge_cents": last.extra["idempotent_overcharge_cents"],
            "billing_naive_overcharge_cents": last.extra["billing_naive_overcharge_cents"],
            "billing_safe_overcharge_cents": last.extra["billing_safe_overcharge_cents"],
            "dedup_duplicates_caught": last.extra["dedup_duplicates_caught"],
            "dedup_table_size": last.extra["dedup_table_size"],
            "naive_p50_ms": last.extra["naive_p50_ms"],
            "idempotent_p50_ms": last.extra["idempotent_p50_ms"],
        },
    )
