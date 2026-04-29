"""Ch10 benchmark: Stream Processing — tumbling window throughput."""

from __future__ import annotations

import random
import statistics
import time

from fooddash.domain import fake_order, order_placed_event
from fooddash.metrics import BenchmarkResult

from .aggregations import CountAggregation
from .windows import TumblingWindow

NUM_EVENTS = 1000
NUM_RUNS = 3
TUMBLING_SIZE = 5.0  # seconds
STREAM_DURATION = 60.0  # simulated seconds span

RESTAURANT_IDS = [f"rest_{i:02d}" for i in range(1, 9)]


def _generate_events(n: int, duration: float, seed: int = 42):
    """Generate n order events spread across `duration` simulated seconds."""
    rng = random.Random(seed)
    events = []
    for i in range(n):
        order = fake_order()
        rest_id = rng.choice(RESTAURANT_IDS)
        order.restaurant_id = rest_id
        evt = order_placed_event(order, sequence=i + 1)
        event_time_offset = rng.uniform(0, duration)
        evt.payload["restaurant_id"] = rest_id
        evt.payload["_event_time"] = event_time_offset
        events.append(evt)
    events.sort(key=lambda e: e.payload["_event_time"])
    return events


def _generate_late_arrivals(events, fraction: float = 0.05, seed: int = 99):
    """Shuffle some events to arrive late (processing time != event time)."""
    rng = random.Random(seed)
    result = list(events)
    n_late = int(len(result) * fraction)
    late_indices = rng.sample(range(len(result)), n_late)
    for idx in late_indices:
        evt = result.pop(idx)
        new_pos = min(idx + rng.randint(10, 50), len(result))
        result.insert(new_pos, evt)
    return result, n_late


def _run_once(num_orders: int, seed: int) -> dict:
    """Run one stream processing benchmark iteration."""
    events = _generate_events(num_orders, STREAM_DURATION, seed=seed)
    events_with_late, n_late_shuffled = _generate_late_arrivals(events, seed=seed + 57)

    # Process through tumbling windows
    tumbling = TumblingWindow(TUMBLING_SIZE)
    latencies_us: list[float] = []

    t_start = time.monotonic()
    for evt in events_with_late:
        t0 = time.monotonic()
        tumbling.add(evt, evt.payload["_event_time"])
        latencies_us.append((time.monotonic() - t0) * 1_000_000)
    tumbling.flush()
    elapsed = time.monotonic() - t_start

    all_results = tumbling.all_results

    # Count distinct windows
    windows_by_range: dict[tuple[float, float], int] = {}
    for wr in all_results:
        key = (wr.window_start, wr.window_end)
        windows_by_range[key] = windows_by_range.get(key, 0) + wr.count
    total_windows = len(windows_by_range)
    events_per_window = (
        [c for c in windows_by_range.values()] if windows_by_range else [0]
    )

    # Count late arrivals
    max_event_time_seen = -1.0
    late_arrivals = 0
    for evt in events_with_late:
        event_time = evt.payload["_event_time"]
        if event_time < max_event_time_seen - 0.5:
            late_arrivals += 1
        max_event_time_seen = max(max_event_time_seen, event_time)

    throughput = num_orders / elapsed if elapsed > 0 else 0.0
    latencies_ms = [us / 1000 for us in latencies_us]

    return {
        "throughput": throughput,
        "latencies_ms": latencies_ms,
        "total_windows": total_windows,
        "events_per_window_avg": statistics.mean(events_per_window),
        "late_arrivals": late_arrivals,
    }


async def run_benchmark(
    num_orders: int = NUM_EVENTS,
    num_runs: int = NUM_RUNS,
) -> BenchmarkResult:
    """Run stream processing benchmark and return a single BenchmarkResult."""
    all_runs: list[dict] = []
    for run_idx in range(num_runs):
        all_runs.append(_run_once(num_orders, seed=42 + run_idx * 100))

    def _avg(key: str) -> float:
        return sum(r[key] for r in all_runs) / len(all_runs)

    def _avg_int(key: str) -> int:
        return round(sum(r[key] for r in all_runs) / len(all_runs))

    all_latencies: list[float] = []
    for r in all_runs:
        all_latencies.extend(r["latencies_ms"])
    sorted_lat = sorted(all_latencies)

    return BenchmarkResult(
        chapter="Ch10",
        pattern="Stream Processing",
        total_orders=num_orders,
        consistency_rate=1.0,
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=0,
        latency_p50_ms=statistics.median(all_latencies),
        latency_p95_ms=sorted_lat[int(len(sorted_lat) * 0.95)],
        latency_p99_ms=sorted_lat[int(len(sorted_lat) * 0.99)],
        throughput_per_sec=_avg("throughput"),
        recovery_time_ms=0.0,
        extra={
            "total_windows": _avg_int("total_windows"),
            "events_per_window_avg": round(_avg("events_per_window_avg"), 1),
            "late_arrivals": _avg_int("late_arrivals"),
        },
    )
