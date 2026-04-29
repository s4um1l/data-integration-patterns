"""Unified benchmark runner — runs ALL chapter benchmarks and collects results.

Used by Ch11 synthesis to produce the master comparison table with real numbers
instead of hardcoded approximations.

Usage:
    results = await run_all_benchmarks(num_orders=1000, num_runs=3)
    for r in results:
        r.print_report()
"""

from __future__ import annotations

import asyncio
import sys
import time

from .metrics import BenchmarkResult


async def run_all_benchmarks(
    num_orders: int = 1000,
    num_runs: int = 3,
    chapters: list[str] | None = None,
) -> list[BenchmarkResult]:
    """Run benchmarks for all chapters and return collected results.

    Args:
        num_orders: Orders per benchmark run.
        num_runs: Number of runs to average per chapter.
        chapters: Optional list of chapter IDs to run (e.g., ["ch01", "ch04"]).
                  None = run all.

    Returns:
        List of BenchmarkResult objects, one per pattern variant.
        Chapters with multiple variants (Ch03, Ch09) produce multiple entries.
    """
    all_results: list[BenchmarkResult] = []
    total_start = time.monotonic()

    runners = _get_runners()

    for chapter_id, label, runner_fn in runners:
        if chapters and chapter_id not in chapters:
            continue

        print(f"  [{chapter_id}] Running {label}...", end="", flush=True)
        t0 = time.monotonic()

        try:
            result = await runner_fn(num_orders=num_orders, num_runs=num_runs)

            if isinstance(result, list):
                all_results.extend(result)
                elapsed = time.monotonic() - t0
                print(f" {len(result)} variants, {elapsed:.1f}s")
            else:
                all_results.append(result)
                elapsed = time.monotonic() - t0
                print(f" {result.consistency_rate:.1%} consistent, {elapsed:.1f}s")

        except Exception as e:
            print(f" FAILED: {e}")

    total_elapsed = time.monotonic() - total_start
    print(f"\n  All benchmarks completed in {total_elapsed:.1f}s")
    print(f"  {len(all_results)} results collected\n")

    return all_results


def _get_runners() -> list[tuple[str, str, object]]:
    """Return list of (chapter_id, label, async_runner_fn) tuples.

    Imports are done lazily inside this function to avoid import errors
    if a chapter has issues — other chapters can still run.
    """
    runners = []

    try:
        from ch01_naive_dual_writes.benchmark import run_benchmark as r1
        runners.append(("ch01", "Naive Dual Writes", r1))
    except ImportError:
        pass

    try:
        from ch02_transactional_outbox.benchmark import run_benchmark as r2
        runners.append(("ch02", "Transactional Outbox", r2))
    except ImportError:
        pass

    try:
        from ch03_polling_publisher.benchmark import run_benchmark as r3
        runners.append(("ch03", "Polling Publisher (500ms + 50ms)", r3))
    except ImportError:
        pass

    try:
        from ch04_log_based_cdc.benchmark import run_benchmark as r4
        runners.append(("ch04", "CDC (trigger-based)", r4))
    except ImportError:
        pass

    try:
        from ch05_event_sourcing.benchmark import run_benchmark as r5
        runners.append(("ch05", "Event Sourcing", r5))
    except ImportError:
        pass

    try:
        from ch06_cqrs.benchmark import run_benchmark as r6
        runners.append(("ch06", "CQRS", r6))
    except ImportError:
        pass

    try:
        from ch07_materialized_views.benchmark import run_benchmark as r7
        runners.append(("ch07", "Materialized Views", r7))
    except ImportError:
        pass

    try:
        from ch08_idempotent_consumers.benchmark import run_benchmark as r8
        runners.append(("ch08", "Idempotent Consumers", r8))
    except ImportError:
        pass

    try:
        from ch09_saga_pattern.benchmark import run_benchmark as r9
        runners.append(("ch09", "Saga Pattern (choreo + orch)", r9))
    except ImportError:
        pass

    try:
        from ch10_stream_processing.benchmark import run_benchmark as r10
        runners.append(("ch10", "Stream Processing", r10))
    except ImportError:
        pass

    return runners


def format_benchmark_table(results: list[BenchmarkResult]) -> str:
    """Format results into a fixed-width comparison table."""
    lines = []
    header = f"  {'Pattern':<30s} {'Consist':>7s} {'Lost':>5s} {'Ghost':>5s} {'Dupes':>5s} {'p50':>8s} {'p99':>8s} {'Thru':>10s} {'Cmplx':>10s}"
    sep = "  " + "-" * (len(header) - 2)
    lines.append(header)
    lines.append(sep)

    complexity_map = {
        "Ch01": "Low",
        "Ch02": "Low",
        "Ch03": "Medium",
        "Ch04": "Med-High",
        "Ch05": "High",
        "Ch06": "High",
        "Ch07": "High",
        "Ch08": "High",
        "Ch09": "High",
        "Ch10": "High",
    }

    for r in results:
        consist = f"{r.consistency_rate:.0%}" if r.consistency_rate >= 0.999 else f"~{r.consistency_rate:.0%}"
        lost = str(r.lost_events) if r.lost_events >= 0 else "---"
        ghost = str(r.ghost_events) if r.ghost_events >= 0 else "---"
        dupes = str(r.duplicate_deliveries)
        p50 = f"{r.latency_p50_ms:.1f}ms" if r.latency_p50_ms > 0 else "N/A"
        p99 = f"{r.latency_p99_ms:.1f}ms" if r.latency_p99_ms > 0 else "N/A"
        thru = f"{r.throughput_per_sec:,.0f}/s"
        cmplx = complexity_map.get(r.chapter, "High")

        label = f"{r.chapter} {r.pattern}"
        if len(label) > 30:
            label = label[:28] + ".."

        lines.append(
            f"  {label:<30s} {consist:>7s} {lost:>5s} {ghost:>5s} {dupes:>5s} {p50:>8s} {p99:>8s} {thru:>10s} {cmplx:>10s}"
        )

    return "\n".join(lines)
