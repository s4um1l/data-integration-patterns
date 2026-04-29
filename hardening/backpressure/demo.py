"""Backpressure hardening demo — Black Friday scenario.

THE SCENE: It's Black Friday. Order volume spikes 10x. Your analytics
consumer can process 100 events/sec but the order service is pushing
1000/sec. Without backpressure, the queue grows without bound — 900
events/sec accumulating in memory. In 10 minutes, that's 540,000 queued
events. Your service OOMs and crashes.

This demo shows how different backpressure strategies prevent that.
"""

from __future__ import annotations

import asyncio
import statistics
import time
import tracemalloc
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from fooddash.domain import DomainEvent, EventType
from .bounded_broker import BackpressureStrategy, BoundedBroker, QueueFull
from .rate_limiter import (
    LoadShedder,
    RateLimitedConsumer,
    TokenBucketRateLimiter,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_event(seq: int, priority: str = "normal") -> DomainEvent:
    """Create a lightweight order event for benchmarking."""
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=f"order-{seq:06d}",
        payload={"seq": seq, "priority": priority, "published_at": time.monotonic()},
        timestamp=datetime.now(timezone.utc),
        sequence_number=seq,
    )


def _box(title: str) -> str:
    inner = f"  {title}  "
    line = "+" + "=" * len(inner) + "+"
    return f"\n{line}\n|{inner}|\n{line}"


def _percentile(data: list[float], p: float) -> float:
    if not data:
        return 0.0
    data_sorted = sorted(data)
    k = (len(data_sorted) - 1) * (p / 100)
    f_idx = int(k)
    c_idx = f_idx + 1
    if c_idx >= len(data_sorted):
        return data_sorted[f_idx]
    d = k - f_idx
    return data_sorted[f_idx] + d * (data_sorted[c_idx] - data_sorted[f_idx])


@dataclass
class ScenarioResult:
    name: str
    queue_max: int = 0
    latency_p50_ms: float = 0.0
    latency_p99_ms: float = 0.0
    events_lost: int = 0
    producer_blocked: int = 0
    events_consumed: int = 0


# ---------------------------------------------------------------------------
# Scenario 1: No backpressure (unbounded queue)
# ---------------------------------------------------------------------------

async def scenario_unbounded() -> ScenarioResult:
    print(_box("Scenario 1: No Backpressure (Unbounded Queue)"))
    print("Fast producer (1000 events, 0.001s apart) + slow consumer (0.01s/event)")
    print("Running for ~2 seconds...\n")

    queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue()  # unbounded
    latencies: list[float] = []
    max_depth = 0
    consumed = 0

    async def producer():
        for i in range(1000):
            event = _make_event(i)
            await queue.put(event)
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal max_depth, consumed
        while True:
            depth = queue.qsize()
            if depth > max_depth:
                max_depth = depth
            event = await queue.get()
            if event is None:
                break
            latency = time.monotonic() - event.payload["published_at"]
            latencies.append(latency)
            consumed += 1
            await asyncio.sleep(0.01)  # slow consumer

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    # Let consumer drain for a bit then stop
    await asyncio.sleep(0.5)
    await queue.put(None)
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000

    print(f"  Queue max depth:    {max_depth}")
    print(f"  Events consumed:    {consumed} / 1000")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  Events lost:        0")
    print(f"  Producer blocked:   0")
    print(f"\n  --> Queue grows unbounded. Latency climbs linearly.")
    print(f"      In production, this leads to OOM after minutes of sustained load.")

    return ScenarioResult(
        name="Unbounded",
        queue_max=max_depth,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=0,
        producer_blocked=0,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Scenario 2: BLOCK strategy
# ---------------------------------------------------------------------------

async def scenario_block() -> ScenarioResult:
    print(_box("Scenario 2: BLOCK Strategy (Bounded Queue = 50)"))
    print("Producer blocks when queue is full. Throughput matches consumer.\n")

    broker = BoundedBroker(max_queue_size=50, strategy=BackpressureStrategy.BLOCK)
    topic = "orders"
    queue = await broker.subscribe(topic)
    latencies: list[float] = []
    consumed = 0

    async def producer():
        for i in range(1000):
            event = _make_event(i)
            await broker.publish(topic, event)
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal consumed
        while True:
            event = await queue.get()
            if event is None:
                break
            latency = time.monotonic() - event.payload["published_at"]
            latencies.append(latency)
            consumed += 1
            await asyncio.sleep(0.01)

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    await asyncio.sleep(0.5)
    await broker.shutdown()
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000

    print(f"  Queue max depth:    {broker.metrics.max_queue_depth_seen}")
    print(f"  Events consumed:    {consumed} / 1000")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  Events lost:        {broker.metrics.events_dropped}")
    print(f"  Producer blocked:   {broker.metrics.producer_blocked_count}")
    print(f"\n  --> Queue stays bounded at 50. Producer slows to match consumer.")
    print(f"      No data loss, but producer throughput is throttled.")

    return ScenarioResult(
        name="BLOCK",
        queue_max=broker.metrics.max_queue_depth_seen,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=broker.metrics.events_dropped,
        producer_blocked=broker.metrics.producer_blocked_count,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Scenario 3: DROP_OLDEST strategy
# ---------------------------------------------------------------------------

async def scenario_drop_oldest() -> ScenarioResult:
    print(_box("Scenario 3: DROP_OLDEST Strategy (Bounded Queue = 50)"))
    print("Oldest events discarded when queue is full. Consumer stays responsive.\n")

    broker = BoundedBroker(max_queue_size=50, strategy=BackpressureStrategy.DROP_OLDEST)
    topic = "orders"
    queue = await broker.subscribe(topic)
    latencies: list[float] = []
    consumed = 0

    async def producer():
        for i in range(1000):
            event = _make_event(i)
            await broker.publish(topic, event)
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal consumed
        while True:
            event = await queue.get()
            if event is None:
                break
            latency = time.monotonic() - event.payload["published_at"]
            latencies.append(latency)
            consumed += 1
            await asyncio.sleep(0.01)

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    await asyncio.sleep(0.5)
    await broker.shutdown()
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000

    print(f"  Queue max depth:    {broker.metrics.max_queue_depth_seen}")
    print(f"  Events consumed:    {consumed} / 1000")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  Events lost:        {broker.metrics.events_dropped}")
    print(f"  Producer blocked:   {broker.metrics.producer_blocked_count}")
    print(f"\n  --> Queue stays at 50. Oldest events dropped under pressure.")
    print(f"      Consumer always sees freshest data, but gaps in history.")

    return ScenarioResult(
        name="DROP_OLDEST",
        queue_max=broker.metrics.max_queue_depth_seen,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=broker.metrics.events_dropped,
        producer_blocked=broker.metrics.producer_blocked_count,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Scenario 4: DROP_NEWEST strategy
# ---------------------------------------------------------------------------

async def scenario_drop_newest() -> ScenarioResult:
    print(_box("Scenario 4: DROP_NEWEST Strategy (Bounded Queue = 50)"))
    print("New events rejected when queue is full. Producer sees rejections.\n")

    broker = BoundedBroker(max_queue_size=50, strategy=BackpressureStrategy.DROP_NEWEST)
    topic = "orders"
    queue = await broker.subscribe(topic)
    latencies: list[float] = []
    consumed = 0
    rejections = 0

    async def producer():
        nonlocal rejections
        for i in range(1000):
            event = _make_event(i)
            delivered = await broker.publish(topic, event)
            if not delivered:
                rejections += 1
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal consumed
        while True:
            event = await queue.get()
            if event is None:
                break
            latency = time.monotonic() - event.payload["published_at"]
            latencies.append(latency)
            consumed += 1
            await asyncio.sleep(0.01)

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    await asyncio.sleep(0.5)
    await broker.shutdown()
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000

    print(f"  Queue max depth:    {broker.metrics.max_queue_depth_seen}")
    print(f"  Events consumed:    {consumed} / 1000")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  Events lost:        {broker.metrics.events_dropped}")
    print(f"  Producer rejections:{rejections}")
    print(f"\n  --> Producer is never blocked, but newest events are silently dropped.")
    print(f"      Good when recent data is less important than historical order.")

    return ScenarioResult(
        name="DROP_NEWEST",
        queue_max=broker.metrics.max_queue_depth_seen,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=broker.metrics.events_dropped,
        producer_blocked=broker.metrics.producer_blocked_count,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Scenario 5: Rate-limited consumer
# ---------------------------------------------------------------------------

async def scenario_rate_limited() -> ScenarioResult:
    print(_box("Scenario 5: Rate-Limited Consumer (200 events/sec)"))
    print("Token bucket limits consumer to 200/s for smooth processing.\n")

    queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue()
    limiter = TokenBucketRateLimiter(rate=200, burst=20)
    latencies: list[float] = []
    consumed = 0

    async def handler(event: DomainEvent) -> None:
        pass  # processing is just the rate-limit wait

    consumer_rl = RateLimitedConsumer(handler=handler, rate_limiter=limiter)

    async def producer():
        for i in range(500):
            event = _make_event(i)
            await queue.put(event)
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal consumed
        while True:
            event = await queue.get()
            if event is None:
                break
            await consumer_rl.process(event)
            latency = time.monotonic() - event.payload["published_at"]
            latencies.append(latency)
            consumed += 1

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    await asyncio.sleep(1.0)
    await queue.put(None)
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000
    max_depth = 0  # queue drains smoothly

    print(f"  Events consumed:    {consumed} / 500")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  Rate limiter:       200 events/sec (burst=20)")
    print(f"  Events accepted:    {consumer_rl.metrics.events_accepted}")
    print(f"\n  --> Consumer processes at a smooth, predictable rate.")
    print(f"      Prevents downstream overload even if producer bursts.")

    return ScenarioResult(
        name="Rate Limited",
        queue_max=0,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=0,
        producer_blocked=0,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Scenario 6: Load shedding
# ---------------------------------------------------------------------------

async def scenario_load_shedding() -> ScenarioResult:
    print(_box("Scenario 6: Load Shedding (Priority-Based)"))
    print("When queue > 30, low-priority events are shed. High-priority always processed.\n")

    queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue()
    latencies: list[float] = []
    consumed = 0
    shed_count = 0

    async def handler(event: DomainEvent) -> None:
        await asyncio.sleep(0.005)

    def priority_fn(event: DomainEvent) -> int:
        return 1 if event.payload.get("priority") == "high" else 0

    shedder = LoadShedder(priority_fn=priority_fn, threshold=30, handler=handler)

    async def producer():
        for i in range(500):
            # Every 5th event is high priority
            priority = "high" if i % 5 == 0 else "low"
            event = _make_event(i, priority=priority)
            await queue.put(event)
            await asyncio.sleep(0.001)

    async def consumer():
        nonlocal consumed, shed_count
        while True:
            depth = queue.qsize()
            event = await queue.get()
            if event is None:
                break
            processed = await shedder.process(event, current_queue_depth=depth)
            if processed:
                latency = time.monotonic() - event.payload["published_at"]
                latencies.append(latency)
                consumed += 1
            else:
                shed_count += 1

    prod_task = asyncio.create_task(producer())
    cons_task = asyncio.create_task(consumer())

    await prod_task
    await asyncio.sleep(0.5)
    await queue.put(None)
    await cons_task

    p50 = _percentile(latencies, 50) * 1000
    p99 = _percentile(latencies, 99) * 1000

    print(f"  Events consumed:    {consumed} / 500")
    print(f"  Events shed:        {shedder.metrics.events_shed}")
    print(f"  Events processed:   {shedder.metrics.events_processed}")
    print(f"  Latency p50:        {p50:.1f} ms")
    print(f"  Latency p99:        {p99:.1f} ms")
    print(f"  High-priority:      100 events (every 5th)")
    print(f"  Low-priority:       400 events")
    print(f"\n  --> High-priority events always processed.")
    print(f"      Low-priority events shed when queue depth exceeds threshold.")

    return ScenarioResult(
        name="Load Shedding",
        queue_max=0,
        latency_p50_ms=p50,
        latency_p99_ms=p99,
        events_lost=shedder.metrics.events_shed,
        producer_blocked=0,
        events_consumed=consumed,
    )


# ---------------------------------------------------------------------------
# Memory comparison
# ---------------------------------------------------------------------------

async def memory_comparison() -> None:
    print(_box("Memory: Unbounded vs Bounded"))

    tracemalloc.start()

    # --- Unbounded ---
    snap_before = tracemalloc.take_snapshot()
    unbounded_q: asyncio.Queue[DomainEvent | None] = asyncio.Queue()
    for i in range(10_000):
        await unbounded_q.put(_make_event(i))
    snap_unbounded = tracemalloc.take_snapshot()

    stats_unbounded = snap_unbounded.compare_to(snap_before, "lineno")
    unbounded_bytes = sum(s.size_diff for s in stats_unbounded if s.size_diff > 0)

    # drain
    while not unbounded_q.empty():
        unbounded_q.get_nowait()

    # --- Bounded ---
    snap_before2 = tracemalloc.take_snapshot()
    bounded_q: asyncio.Queue[DomainEvent | None] = asyncio.Queue(maxsize=50)
    for i in range(50):
        await bounded_q.put(_make_event(i))
    snap_bounded = tracemalloc.take_snapshot()

    stats_bounded = snap_bounded.compare_to(snap_before2, "lineno")
    bounded_bytes = sum(s.size_diff for s in stats_bounded if s.size_diff > 0)

    tracemalloc.stop()

    print(f"  Unbounded queue (10,000 events): ~{unbounded_bytes / 1024:.0f} KB")
    print(f"  Bounded queue   (50 events):     ~{bounded_bytes / 1024:.0f} KB")
    if unbounded_bytes > 0:
        ratio = unbounded_bytes / max(bounded_bytes, 1)
        print(f"  Memory ratio:                    {ratio:.0f}x")
    print(f"\n  --> Bounded queues cap memory regardless of producer speed.")


# ---------------------------------------------------------------------------
# Comparison table
# ---------------------------------------------------------------------------

def print_comparison_table(results: list[ScenarioResult]) -> None:
    print(_box("Comparison Table"))
    print()

    header = (
        f"  {'Strategy':<14} | {'Queue Max':>9} | {'Latency p50':>11} | "
        f"{'Latency p99':>11} | {'Events Lost':>11} | {'Producer Blocked':>16}"
    )
    sep = "  " + "-" * (len(header) - 2)

    print(header)
    print(sep)

    for r in results:
        print(
            f"  {r.name:<14} | {r.queue_max:>9} | {r.latency_p50_ms:>9.1f}ms | "
            f"{r.latency_p99_ms:>9.1f}ms | {r.events_lost:>11} | {r.producer_blocked:>16}"
        )
    print()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    print(_box("BACKPRESSURE HARDENING DEMO"))
    print()
    print("  THE SCENE: It's Black Friday. Order volume spikes 10x.")
    print("  Your analytics consumer can process 100 events/sec but the")
    print("  order service is pushing 1000/sec. Without backpressure,")
    print("  the queue grows without bound -- 900 events/sec accumulating")
    print("  in memory. In 10 minutes, that's 540,000 queued events.")
    print("  Your service OOMs and crashes.")
    print()
    print("  Let's see how different strategies handle this.\n")

    results: list[ScenarioResult] = []

    r1 = await scenario_unbounded()
    results.append(r1)

    r2 = await scenario_block()
    results.append(r2)

    r3 = await scenario_drop_oldest()
    results.append(r3)

    r4 = await scenario_drop_newest()
    results.append(r4)

    r5 = await scenario_rate_limited()
    results.append(r5)

    r6 = await scenario_load_shedding()
    results.append(r6)

    print_comparison_table(results)

    await memory_comparison()

    print(_box("KEY TAKEAWAYS"))
    print()
    print("  1. NEVER use unbounded queues in production event systems.")
    print("  2. BLOCK is safest (no data loss) but throttles producers.")
    print("  3. DROP_OLDEST keeps consumers current; DROP_NEWEST preserves order.")
    print("  4. Rate limiting smooths burst traffic for downstream protection.")
    print("  5. Load shedding preserves high-value work under extreme load.")
    print("  6. Bounded queues cap memory -- the difference is 100x+ at scale.")
    print()
