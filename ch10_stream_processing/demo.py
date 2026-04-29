"""Ch10: Stream Processing — transform event streams in flight, not at rest.

Benchmark: generate 1000 order events with simulated timestamps, process them
through tumbling windows, sliding windows, session windows, stream-table joins,
and running aggregations. Measure throughput and window latency.
"""

from __future__ import annotations

import random
import statistics
import time
import uuid
from datetime import datetime, timezone

from fooddash.clock import SimClock
from fooddash.domain import (
    DomainEvent,
    EventType,
    fake_order,
    order_placed_event,
)

from .aggregations import AvgAggregation, CountAggregation, SumAggregation
from .joins import StreamTableJoin, StreamStreamJoin
from .stream import EventStream, events_from_list
from .windows import TumblingWindow, SlidingWindow, SessionWindow

NUM_EVENTS = 1000
TUMBLING_SIZE = 5.0  # seconds
SLIDING_SIZE = 10.0
SLIDING_STEP = 2.0
SESSION_GAP = 3.0
STREAM_DURATION = 60.0  # simulated seconds span

# Restaurants for the demo — fixed set so we can do stream-table joins
RESTAURANTS = {
    "rest_01": {"name": "Mario's Pizzeria", "cuisine": "Italian"},
    "rest_02": {"name": "Sakura Sushi", "cuisine": "Japanese"},
    "rest_03": {"name": "El Fuego Tacos", "cuisine": "Mexican"},
    "rest_04": {"name": "Spice Route", "cuisine": "Indian"},
    "rest_05": {"name": "Thai Palace", "cuisine": "Thai"},
    "rest_06": {"name": "Burger Barn", "cuisine": "American"},
    "rest_07": {"name": "Dragon Wok", "cuisine": "Chinese"},
    "rest_08": {"name": "Seoul Kitchen", "cuisine": "Korean"},
}

RESTAURANT_IDS = list(RESTAURANTS.keys())


def _generate_events(n: int, duration: float, seed: int = 42) -> list[DomainEvent]:
    """Generate n order events spread across `duration` simulated seconds."""
    rng = random.Random(seed)
    events: list[DomainEvent] = []
    for i in range(n):
        order = fake_order()
        # Override restaurant_id with one from our fixed set
        rest_id = rng.choice(RESTAURANT_IDS)
        order.restaurant_id = rest_id
        # Spread timestamps across the duration
        event_time_offset = rng.uniform(0, duration)
        evt = order_placed_event(order, sequence=i + 1)
        # Store the simulated event time in payload for windowing
        evt.payload["restaurant_id"] = rest_id
        evt.payload["_event_time"] = event_time_offset
        events.append(evt)

    # Sort by event time (this is event-time ordering)
    events.sort(key=lambda e: e.payload["_event_time"])
    return events


def _generate_late_arrivals(
    events: list[DomainEvent], fraction: float = 0.05, max_delay: float = 10.0, seed: int = 99
) -> list[DomainEvent]:
    """Shuffle some events to arrive late (processing time != event time).

    Returns a new list with the same events but some moved later in
    processing order while retaining their original event time.
    """
    rng = random.Random(seed)
    result = list(events)
    n_late = int(len(result) * fraction)
    late_indices = rng.sample(range(len(result)), n_late)

    for idx in late_indices:
        # Move this event later in the processing order
        evt = result.pop(idx)
        new_pos = min(idx + rng.randint(10, 50), len(result))
        result.insert(new_pos, evt)

    return result


def _fmt_time(seconds: float) -> str:
    """Format seconds as M:SS."""
    m, s = divmod(int(seconds), 60)
    return f"{m}:{s:02d}"


async def main() -> None:
    print()
    print("+" + "=" * 62 + "+")
    print("|  Chapter 10: Stream Processing                               |")
    print("+" + "=" * 62 + "+")
    print("""
  THE SCENE
  ---------
  You need real-time analytics. How many orders per restaurant
  in the last 5 minutes? What's the running average order value?
  What's the revenue trend?

  These are streaming questions -- you don't query a database,
  you process events as they flow. Events arrive continuously,
  and you need answers that update in real time.

  Stream processing = transform event streams in flight, not
  at rest. Instead of storing everything and querying later,
  you define computations that run as events pass through:
  windows, joins, aggregations.

  This is what Kafka Streams and Flink do. We'll build it
  in pure Python to understand the concepts.
""")

    print(f"  Generating {NUM_EVENTS} order events across {STREAM_DURATION:.0f} simulated seconds...")
    print(f"  8 restaurants, tumbling={TUMBLING_SIZE:.0f}s, sliding={SLIDING_SIZE:.0f}s/{SLIDING_STEP:.0f}s, session gap={SESSION_GAP:.0f}s")
    print()

    # ── Generate events ──────────────────────────────────────────────
    events = _generate_events(NUM_EVENTS, STREAM_DURATION)
    # Create a version with late arrivals for the late-arrival demo
    events_with_late = _generate_late_arrivals(events, fraction=0.05)

    # ── 1. Tumbling Window ───────────────────────────────────────────
    print("  1. TUMBLING WINDOW (fixed {:.0f}-second buckets)".format(TUMBLING_SIZE))
    print("  " + "-" * 50)

    tumbling = TumblingWindow(TUMBLING_SIZE)
    tumbling_latencies: list[float] = []
    t_start = time.monotonic()

    for evt in events:
        t0 = time.monotonic()
        tumbling.add(evt, evt.payload["_event_time"])
        tumbling_latencies.append((time.monotonic() - t0) * 1_000_000)  # microseconds

    # Flush remaining
    tumbling.flush()
    tumbling_elapsed = time.monotonic() - t_start

    # Show sample windows
    all_tumbling = tumbling.all_results
    # Group by window
    windows_by_range: dict[tuple[float, float], dict[str, int]] = {}
    for wr in all_tumbling:
        key = (wr.window_start, wr.window_end)
        if key not in windows_by_range:
            windows_by_range[key] = {}
        windows_by_range[key][wr.key] = wr.count

    sample_windows = sorted(windows_by_range.items())[:4]
    for (ws, we), counts in sample_windows:
        parts = ", ".join(f"{RESTAURANTS.get(k, {}).get('name', k)[:10]}={v}" for k, v in sorted(counts.items(), key=lambda x: -x[1])[:3])
        print(f"    Window [{_fmt_time(ws)}-{_fmt_time(we)}]: {parts} ...")

    total_windows = len(windows_by_range)
    print(f"    ... {total_windows} total windows, {len(all_tumbling)} key-window results")
    print(f"    Throughput: {NUM_EVENTS / tumbling_elapsed:,.0f} events/sec")
    print(f"    Per-event latency: {statistics.median(tumbling_latencies):.1f} us (p50)")
    print()

    # ── 2. Sliding Window ────────────────────────────────────────────
    print("  2. SLIDING WINDOW ({:.0f}s window, {:.0f}s slide)".format(SLIDING_SIZE, SLIDING_STEP))
    print("  " + "-" * 50)

    sliding = SlidingWindow(SLIDING_SIZE, SLIDING_STEP)
    sliding_latencies: list[float] = []
    t_start = time.monotonic()

    for evt in events:
        t0 = time.monotonic()
        sliding.add(evt, evt.payload["_event_time"])
        sliding_latencies.append((time.monotonic() - t0) * 1_000_000)

    sliding.flush()
    sliding_elapsed = time.monotonic() - t_start

    all_sliding = sliding.all_results
    # Show a few sliding windows (global count)
    sliding_by_range: dict[tuple[float, float], int] = {}
    for wr in all_sliding:
        key = (wr.window_start, wr.window_end)
        sliding_by_range[key] = sliding_by_range.get(key, 0) + wr.count

    sample_sliding = sorted(sliding_by_range.items())[:5]
    for (ws, we), count in sample_sliding:
        bar = "#" * min(count // 2, 30)
        print(f"    [{_fmt_time(ws)}-{_fmt_time(we)}]: {count:>4} events {bar}")

    print(f"    ... {len(sliding_by_range)} sliding windows total")
    print(f"    Throughput: {NUM_EVENTS / sliding_elapsed:,.0f} events/sec")
    print()

    # ── 3. Session Window ────────────────────────────────────────────
    print("  3. SESSION WINDOW ({:.0f}s inactivity gap, per restaurant)".format(SESSION_GAP))
    print("  " + "-" * 50)

    session = SessionWindow(SESSION_GAP, key_fn=lambda e: e.payload.get("restaurant_id", "?"))
    session_latencies: list[float] = []
    t_start = time.monotonic()

    for evt in events:
        t0 = time.monotonic()
        session.add(evt, evt.payload["_event_time"])
        session_latencies.append((time.monotonic() - t0) * 1_000_000)

    session.flush()
    session_elapsed = time.monotonic() - t_start

    all_sessions = session.all_results
    # Show session stats per restaurant
    sessions_per_key: dict[str, int] = {}
    events_per_key: dict[str, int] = {}
    for sr in all_sessions:
        sessions_per_key[sr.key] = sessions_per_key.get(sr.key, 0) + 1
        events_per_key[sr.key] = events_per_key.get(sr.key, 0) + sr.count

    for rid in sorted(sessions_per_key.keys())[:4]:
        name = RESTAURANTS.get(rid, {}).get("name", rid)[:15]
        print(f"    {name:<15} {sessions_per_key[rid]:>3} sessions, {events_per_key[rid]:>4} events")

    print(f"    ... {len(all_sessions)} total sessions across {len(sessions_per_key)} restaurants")
    print(f"    Throughput: {NUM_EVENTS / session_elapsed:,.0f} events/sec")
    print()

    # ── 4. Stream-Table Join ─────────────────────────────────────────
    print("  4. STREAM-TABLE JOIN (enrich orders with restaurant data)")
    print("  " + "-" * 50)

    join_table = StreamTableJoin(
        table=RESTAURANTS,
        stream_key_fn=lambda e: e.payload.get("restaurant_id", ""),
    )
    join_latencies: list[float] = []
    t_start = time.monotonic()

    enriched = []
    for evt in events:
        t0 = time.monotonic()
        enriched_evt = join_table.join(evt)
        join_latencies.append((time.monotonic() - t0) * 1_000_000)
        enriched.append(enriched_evt)

    join_elapsed = time.monotonic() - t_start

    # Show samples
    for e in enriched[:3]:
        name = e.enrichment.get("name", "?")
        cuisine = e.enrichment.get("cuisine", "?")
        total = e.original.payload.get("total_cents", 0) / 100
        print(f"    Order {e.aggregate_id[:8]}... + {name} ({cuisine}) = ${total:.2f}")

    stats = join_table.stats
    print(f"    Hit rate: {stats['hit_rate']:.1%} ({stats['hits']} hits, {stats['misses']} misses)")
    print(f"    Throughput: {NUM_EVENTS / join_elapsed:,.0f} events/sec")
    print()

    # ── 5. Stream-Stream Join ────────────────────────────────────────
    print("  5. STREAM-STREAM JOIN (order + confirmation within 5s)")
    print("  " + "-" * 50)

    # Generate confirmation events (same order IDs, slightly later)
    rng = random.Random(77)
    confirmation_events: list[DomainEvent] = []
    for evt in events:
        if rng.random() < 0.9:  # 90% get confirmed
            delay = rng.uniform(0.5, 4.0)
            conf = DomainEvent(
                event_id=uuid.uuid4().hex[:12],
                event_type=EventType.ORDER_CONFIRMED,
                aggregate_id=evt.aggregate_id,
                payload={
                    "order_id": evt.aggregate_id,
                    "_event_time": evt.payload["_event_time"] + delay,
                },
                timestamp=evt.timestamp,
                sequence_number=evt.sequence_number + 1000,
            )
            confirmation_events.append(conf)

    ss_join = StreamStreamJoin(window_seconds=5.0)
    ss_latencies: list[float] = []
    t_start = time.monotonic()

    # Feed both streams
    for evt in events:
        t0 = time.monotonic()
        ss_join.add_left(evt, evt.payload["_event_time"])
        ss_latencies.append((time.monotonic() - t0) * 1_000_000)

    for evt in confirmation_events:
        t0 = time.monotonic()
        ss_join.add_right(evt, evt.payload["_event_time"])
        ss_latencies.append((time.monotonic() - t0) * 1_000_000)

    ss_elapsed = time.monotonic() - t_start
    ss_results = ss_join.all_results

    print(f"    {len(events)} order events + {len(confirmation_events)} confirmations")
    print(f"    Matched: {len(ss_results)} pairs within 5s window")
    if ss_results:
        avg_diff = statistics.mean(r.time_diff_seconds for r in ss_results)
        print(f"    Avg time between order and confirmation: {avg_diff:.2f}s")
    print(f"    Throughput: {(len(events) + len(confirmation_events)) / ss_elapsed:,.0f} events/sec")
    print()

    # ── 6. Running Aggregations ──────────────────────────────────────
    print("  6. RUNNING AGGREGATIONS")
    print("  " + "-" * 50)

    counter = CountAggregation()
    summer = SumAggregation()
    averager = AvgAggregation()

    agg_latencies: list[float] = []
    t_start = time.monotonic()

    for evt in events:
        t0 = time.monotonic()
        counter.add(evt)
        summer.add(evt)
        averager.add(evt)
        agg_latencies.append((time.monotonic() - t0) * 1_000_000)

    agg_elapsed = time.monotonic() - t_start

    print("    Revenue by restaurant (top 4):")
    for r in summer.results[:4]:
        name = RESTAURANTS.get(r.key, {}).get("name", r.key)[:15]
        print(f"      {name:<15} ${r.value / 100:>10,.2f}  ({r.event_count} orders)")

    print("    Average order value by restaurant (top 4):")
    for r in averager.results[:4]:
        name = RESTAURANTS.get(r.key, {}).get("name", r.key)[:15]
        print(f"      {name:<15} ${r.value / 100:>8,.2f}")

    print(f"    Throughput: {NUM_EVENTS / agg_elapsed:,.0f} events/sec (3 aggregations)")
    print()

    # ── 7. Late Arrivals ─────────────────────────────────────────────
    print("  7. LATE ARRIVALS (event time vs processing time)")
    print("  " + "-" * 50)

    # Process events with late arrivals through tumbling window
    tumbling_late = TumblingWindow(TUMBLING_SIZE)
    late_count = 0
    on_time_count = 0
    max_event_time_seen = -1.0

    for proc_idx, evt in enumerate(events_with_late):
        event_time = evt.payload["_event_time"]
        # An event is "late" if we've already seen events with later event times
        # (meaning in a real system, its window might already have been closed)
        if event_time < max_event_time_seen - 0.5:
            late_count += 1
        else:
            on_time_count += 1
        max_event_time_seen = max(max_event_time_seen, event_time)
        tumbling_late.add(evt, event_time)

    tumbling_late.flush()

    print(f"    {NUM_EVENTS} events with 5% shuffled to arrive late")
    print(f"    On-time: {on_time_count}, Late: {late_count}")
    print(f"    Late arrivals can land in already-closed windows!")
    print()
    print("    In production, you handle late arrivals with:")
    print("      - Watermarks: track how far event time has progressed")
    print("      - Allowed lateness: keep windows open longer")
    print("      - Side outputs: route late events to a separate stream")
    print()

    # ── 8. EventStream API demo ──────────────────────────────────────
    print("  8. COMPOSABLE STREAM API")
    print("  " + "-" * 50)

    stream = EventStream(events_from_list(events[:20]))
    # Filter to one restaurant, then count
    target_rest = RESTAURANT_IDS[0]
    target_name = RESTAURANTS[target_rest]["name"]
    filtered = stream.filter(lambda e: e.payload.get("restaurant_id") == target_rest)
    collected = await filtered.collect()
    print(f"    EventStream(1000 events)")
    print(f"      .filter(restaurant == '{target_name}')")
    print(f"      .collect() -> {len(collected)} events (from first 20)")
    print()

    # ── WHAT THE NUMBERS TELL US ─────────────────────────────────────
    print("  WHAT THE NUMBERS TELL US")
    print("  " + "-" * 40)
    print("  Stream processing is FAST. Pure Python handles hundreds of")
    print("  thousands of events/sec through windows and aggregations.")
    print("  The bottleneck in production is I/O (network, disk), not")
    print("  the stream processing logic itself.")
    print()
    print("  Tumbling windows are the simplest: fixed buckets, no overlap,")
    print("  each event in exactly one window. Sliding windows give")
    print("  smoother results but each event is in multiple windows.")
    print("  Session windows are key-scoped and data-driven.")
    print()
    print("  The join hit rate should be ~100% because we control both")
    print("  the event generator and the restaurant table. In production,")
    print("  misses happen when the table hasn't been updated yet or")
    print("  when events reference deleted entities.")
    print()
    print("  Late arrivals (5% of events) show why event time != processing")
    print("  time matters. A tumbling window that closes at T=5s might")
    print("  later receive an event with event_time=3s. You need a")
    print("  strategy: drop it, recompute the window, or side-output it.")

    # ── Comparison table ─────────────────────────────────────────────
    overall_throughput = NUM_EVENTS / tumbling_elapsed
    print()
    print("  Across all chapters:")
    print("  +-------------------+--------+----------+-------------------------+")
    print("  | Pattern           | Consist| p50 Lat  | Key characteristic      |")
    print("  +-------------------+--------+----------+-------------------------+")
    print("  | Ch01 Naive        | ~95%   | ~0ms     | Fast but lossy          |")
    print("  | Ch02 Outbox       | 100%*  | N/A      | Write-side only         |")
    print("  | Ch03 Poll 50ms    | 100%   | ~250ms   | Reliable but laggy      |")
    print("  | Ch04 CDC          | 100%   | ~15ms    | Low latency, DB tied    |")
    print("  | Ch05 Event Src    | 100%   | ~0.3ms   | Events ARE the truth    |")
    print("  | Ch06 CQRS         | 100%   | <1ms     | Separate read/write     |")
    print("  | Ch07 Mat. Views   | 100%   | <0.1ms   | Multiple read models    |")
    print("  | Ch08 Idempotent   | 100%   | ~0.1ms   | Safe duplicate handling |")
    print("  | Ch09 Saga         | ~86%   | <1ms     | Distributed txn w/comp  |")
    tumbling_p50 = statistics.median(tumbling_latencies)
    print(f"  | Ch10 Streaming    | 100%   | {tumbling_p50:>5.1f}us  | Real-time analytics     |")
    print("  +-------------------+--------+----------+-------------------------+")
    print("  * write-side only")

    # ── Trade-offs ───────────────────────────────────────────────────
    print()
    print("  THE TRADE-OFFS")
    print("  " + "-" * 40)
    print("  Gained: real-time analytics without querying a database")
    print("          composable operators: filter, map, window, join, aggregate")
    print("          event-time semantics (process events by when they happened)")
    print("          horizontal scalability (partition by key)")
    print()
    print("  Paid:   state management (windows buffer events in memory)")
    print("          late arrivals need watermarks and allowed-lateness policies")
    print("          exactly-once is hard (need checkpointing + idempotency)")
    print("          debugging is harder than SQL queries on a database")
    print("          event ordering assumptions can be violated")

    # ── Bridge ───────────────────────────────────────────────────────
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "-" * 40)
    print("  We can now process events in real time with windows, joins,")
    print("  and aggregations. But we've been running everything in a")
    print("  single process. What happens when one consumer falls behind,")
    print("  or we need to reprocess historical events?")
    print()
    print("  We need backpressure, consumer groups, and replayable logs.")
    print("  The stream needs to be a durable, partitioned commit log")
    print("  that consumers can read at their own pace.")
    print()
    print("  -> Chapter 11: Event-Driven Architecture")
    print()
