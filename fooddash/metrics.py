"""Consistency tracking and benchmark metrics collection."""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass, field


@dataclass
class BenchmarkResult:
    """Standardized benchmark output — same structure for every chapter."""
    chapter: str
    pattern: str
    total_orders: int
    consistency_rate: float  # 0.0–1.0
    lost_events: int
    ghost_events: int
    duplicate_deliveries: int
    latency_p50_ms: float
    latency_p95_ms: float
    latency_p99_ms: float
    throughput_per_sec: float
    recovery_time_ms: float
    extra: dict = field(default_factory=dict)

    def print_report(self) -> None:
        """Print a formatted benchmark report to stdout."""
        pct = self.consistency_rate * 100
        print()
        print(f"{'=' * 64}")
        print(f"  {self.chapter}: {self.pattern}")
        print(f"{'=' * 64}")
        print(f"  Orders processed:     {self.total_orders:,}")
        print(f"  Consistency rate:     {pct:.1f}%")
        print(f"  Lost events:          {self.lost_events}")
        print(f"  Ghost events:         {self.ghost_events}")
        print(f"  Duplicate deliveries: {self.duplicate_deliveries}")
        print(f"  Latency p50:          {self.latency_p50_ms:.1f} ms")
        print(f"  Latency p95:          {self.latency_p95_ms:.1f} ms")
        print(f"  Latency p99:          {self.latency_p99_ms:.1f} ms")
        print(f"  Throughput:           {self.throughput_per_sec:.0f} orders/sec")
        print(f"  Recovery time:        {self.recovery_time_ms:.1f} ms")
        for k, v in self.extra.items():
            print(f"  {k}: {v}")
        print(f"{'=' * 64}")
        print()


class ConsistencyTracker:
    """Tracks writes across systems to measure consistency.

    Usage:
        tracker = ConsistencyTracker()
        tracker.record_db_write(order_id)       # order written to DB
        tracker.record_consumer_event(consumer, order_id)  # consumer got the event
        result = tracker.compute(chapter="Ch01", pattern="Naive Dual Writes")
    """

    def __init__(self) -> None:
        self._db_writes: set[str] = set()
        self._consumer_events: dict[str, set[str]] = {}
        self._latencies: list[float] = []  # ms
        self._start_time: float = 0.0
        self._end_time: float = 0.0
        self._duplicates: dict[str, dict[str, int]] = {}  # consumer -> {order_id: count}

    def start(self) -> None:
        self._start_time = time.monotonic()

    def stop(self) -> None:
        self._end_time = time.monotonic()

    def record_db_write(self, order_id: str) -> None:
        self._db_writes.add(order_id)

    def record_consumer_event(self, consumer: str, order_id: str, latency_ms: float = 0.0) -> None:
        if consumer not in self._consumer_events:
            self._consumer_events[consumer] = set()
            self._duplicates[consumer] = {}

        if order_id in self._consumer_events[consumer]:
            self._duplicates[consumer][order_id] = self._duplicates[consumer].get(order_id, 1) + 1
        else:
            self._consumer_events[consumer].add(order_id)

        if latency_ms > 0:
            self._latencies.append(latency_ms)

    def record_latency(self, latency_ms: float) -> None:
        self._latencies.append(latency_ms)

    def _percentile(self, pct: float) -> float:
        if not self._latencies:
            return 0.0
        sorted_lat = sorted(self._latencies)
        idx = int(len(sorted_lat) * pct / 100)
        idx = min(idx, len(sorted_lat) - 1)
        return sorted_lat[idx]

    def compute(self, chapter: str, pattern: str) -> BenchmarkResult:
        """Compute the standardized benchmark result."""
        total_orders = len(self._db_writes)

        # Lost events: in DB but not received by ALL consumers
        all_consumers = set(self._consumer_events.keys())
        lost = 0
        for order_id in self._db_writes:
            for consumer, events in self._consumer_events.items():
                if order_id not in events:
                    lost += 1
                    break  # count the order once even if multiple consumers missed it

        # Ghost events: received by a consumer but not in DB
        ghost = 0
        for consumer, events in self._consumer_events.items():
            ghost += len(events - self._db_writes)

        # Duplicates across all consumers
        total_dupes = sum(
            count - 1
            for consumer_dupes in self._duplicates.values()
            for count in consumer_dupes.values()
        )

        # Consistency: orders where ALL consumers received the event and it's in the DB
        consistent = 0
        for order_id in self._db_writes:
            if all(order_id in events for events in self._consumer_events.values()):
                consistent += 1
        consistency_rate = consistent / total_orders if total_orders > 0 else 0.0

        elapsed = self._end_time - self._start_time if self._end_time > self._start_time else 1.0
        throughput = total_orders / elapsed

        return BenchmarkResult(
            chapter=chapter,
            pattern=pattern,
            total_orders=total_orders,
            consistency_rate=consistency_rate,
            lost_events=lost,
            ghost_events=ghost,
            duplicate_deliveries=total_dupes,
            latency_p50_ms=self._percentile(50),
            latency_p95_ms=self._percentile(95),
            latency_p99_ms=self._percentile(99),
            throughput_per_sec=throughput,
            recovery_time_ms=0.0,  # chapters that measure recovery override this
        )

    def reset(self) -> None:
        self._db_writes.clear()
        self._consumer_events.clear()
        self._latencies.clear()
        self._duplicates.clear()
        self._start_time = 0.0
        self._end_time = 0.0
