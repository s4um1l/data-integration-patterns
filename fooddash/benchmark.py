"""Standard benchmark runner for consistent cross-chapter comparison.

Every chapter calls `run_benchmark()` with its own `place_order` coroutine.
The runner executes the same workload (1000 orders, 5% failure rate,
3 consumers) and collects standardized metrics.
"""

from __future__ import annotations

import asyncio
from typing import Awaitable, Callable

from .domain import fake_order, Order
from .metrics import BenchmarkResult, ConsistencyTracker

DEFAULT_NUM_ORDERS = 1000
DEFAULT_FAILURE_RATE = 0.05
DEFAULT_NUM_RUNS = 3


async def run_benchmark(
    chapter: str,
    pattern: str,
    place_order_fn: Callable[[Order, ConsistencyTracker], Awaitable[None]],
    setup_fn: Callable[[], Awaitable[None]] | None = None,
    teardown_fn: Callable[[], Awaitable[None]] | None = None,
    num_orders: int = DEFAULT_NUM_ORDERS,
    num_runs: int = DEFAULT_NUM_RUNS,
) -> BenchmarkResult:
    """Run the standard benchmark and return aggregated results.

    Args:
        chapter: Chapter identifier (e.g., "Ch01")
        pattern: Pattern name (e.g., "Naive Dual Writes")
        place_order_fn: Async function that places one order and records
            metrics via the ConsistencyTracker. This is the chapter-specific
            logic being benchmarked.
        setup_fn: Optional async setup called before each run.
        teardown_fn: Optional async teardown called after each run.
        num_orders: Orders per run.
        num_runs: Number of runs to average.
    """
    all_results: list[BenchmarkResult] = []

    for run_idx in range(num_runs):
        if setup_fn:
            await setup_fn()

        tracker = ConsistencyTracker()
        tracker.start()

        orders = [fake_order() for _ in range(num_orders)]
        for order in orders:
            try:
                await place_order_fn(order, tracker)
            except Exception:
                pass  # failures are expected — that's the point

        # Small delay for async consumers to finish processing
        await asyncio.sleep(0.1)

        tracker.stop()
        result = tracker.compute(chapter=chapter, pattern=pattern)
        all_results.append(result)

        if teardown_fn:
            await teardown_fn()

    return _average_results(all_results, chapter, pattern)


def _average_results(results: list[BenchmarkResult], chapter: str, pattern: str) -> BenchmarkResult:
    """Average metrics across multiple runs."""
    n = len(results)
    if n == 0:
        return BenchmarkResult(
            chapter=chapter, pattern=pattern, total_orders=0,
            consistency_rate=0, lost_events=0, ghost_events=0,
            duplicate_deliveries=0, latency_p50_ms=0, latency_p95_ms=0,
            latency_p99_ms=0, throughput_per_sec=0, recovery_time_ms=0,
        )
    if n == 1:
        return results[0]

    return BenchmarkResult(
        chapter=chapter,
        pattern=pattern,
        total_orders=round(sum(r.total_orders for r in results) / n),
        consistency_rate=sum(r.consistency_rate for r in results) / n,
        lost_events=round(sum(r.lost_events for r in results) / n),
        ghost_events=round(sum(r.ghost_events for r in results) / n),
        duplicate_deliveries=round(sum(r.duplicate_deliveries for r in results) / n),
        latency_p50_ms=sum(r.latency_p50_ms for r in results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in results) / n,
        recovery_time_ms=sum(r.recovery_time_ms for r in results) / n,
    )
