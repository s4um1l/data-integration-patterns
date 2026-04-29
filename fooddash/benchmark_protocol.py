"""Standard benchmark protocol for cross-chapter comparison.

Each chapter exports a `run_benchmark()` coroutine in its `benchmark.py`
that conforms to this interface. The unified runner calls each in sequence.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from .metrics import BenchmarkResult


@runtime_checkable
class ChapterBenchmark(Protocol):
    """Protocol that each chapter's benchmark module must implement."""

    async def run(
        self, num_orders: int = 1000, num_runs: int = 3
    ) -> BenchmarkResult | list[BenchmarkResult]:
        """Run the chapter's benchmark and return results.

        Returns a single BenchmarkResult for most chapters,
        or a list for chapters with multiple variants (Ch03, Ch09).
        """
        ...
