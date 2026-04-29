"""Hardening: Snapshots — caching aggregate state to skip full replay.

THE SCENE: Your event store has 10,000 events for a single order. To get
the current status, you replay all 10,000. This takes 50ms. Multiply by
1,000 concurrent orders and your p99 latency is through the roof.

Snapshots are a cache. The event log is the source of truth. If the
snapshot is wrong or missing, full replay gives you the correct state —
just slower.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import EventType, OrderStatus, fake_order
from ch05_event_sourcing.event_store import EventStore, StoredEvent

from .snapshot_store import SnapshotStore, SNAPSHOT_SCHEMA
from .snapshotted_aggregate import SnapshottedEventStore, SnapshottedOrderAggregate

EVENT_DB = "hardening_snap_events.db"
SNAP_DB = "hardening_snap_snapshots.db"

# Event counts to benchmark
BENCHMARK_SIZES = [100, 1_000, 5_000]


# ── Helpers ──────────────────────────────────────────────────────────


def _make_status_cycle_events(
    stream_id: str,
    order: dict,
    n: int,
) -> list[dict]:
    """Generate N events for a single stream.

    The first event is always OrderPlaced.  After that we cycle through
    confirm -> kitchen_started -> confirm -> kitchen_started ...
    (resetting status so the cycle can continue).

    This simulates a long-lived order with many status changes — the
    kind of stream where snapshots matter.
    """
    events: list[dict] = []
    now = datetime.now(timezone.utc).isoformat()

    # Event 1: place the order
    events.append({
        "event_type": EventType.ORDER_PLACED.value,
        "payload": order,
        "timestamp": now,
    })

    # Remaining events: cycle through confirm / kitchen
    cycle = [
        EventType.ORDER_CONFIRMED.value,
        EventType.KITCHEN_STARTED.value,
    ]
    for i in range(1, n):
        events.append({
            "event_type": cycle[i % len(cycle)],
            "payload": {"order_id": stream_id},
            "timestamp": now,
        })

    return events


async def _populate_stream(
    event_store: EventStore,
    stream_id: str,
    n_events: int,
) -> None:
    """Append n_events to a stream in batches."""
    order = fake_order(order_id=stream_id)
    all_events = _make_status_cycle_events(stream_id, order.to_dict(), n_events)

    batch_size = 500
    version = 0
    for start in range(0, len(all_events), batch_size):
        batch = all_events[start : start + batch_size]
        version = await event_store.append(stream_id, version, batch)


def _bench_sync(fn):
    """Time an async function synchronously (for demo display)."""
    import asyncio

    t0 = time.perf_counter()
    result = asyncio.get_event_loop().run_until_complete(fn)
    elapsed_ms = (time.perf_counter() - t0) * 1000
    return result, elapsed_ms


# ── Main demo ────────────────────────────────────────────────────────


async def main() -> None:
    WIDTH = 64

    print()
    print("+" + "=" * WIDTH + "+")
    print("|  Hardening: Snapshots                                          |")
    print("+" + "=" * WIDTH + "+")
    print("""
  THE SCENE
  ---------
  Your event store has 10,000 events for a single order. To get the
  current status, you replay all 10,000.  This takes 50ms.  Multiply
  by 1,000 concurrent orders and your p99 latency is through the roof.

  The fix: periodically snapshot the aggregate state.  On load, restore
  from the snapshot and replay only the events that came after it.
  10,000 events -> snapshot at 9,500 -> replay 500.  20x speedup.
""")

    # ── Phase 1: Build streams and benchmark full replay ─────────────

    print("  Phase 1: Full replay benchmark (no snapshots)")
    print("  " + "-" * 54)

    full_replay_times: dict[int, float] = {}
    snapshot_replay_times: dict[int, float] = {}
    events_replayed_with_snap: dict[int, int] = {}

    for n in BENCHMARK_SIZES:
        # Fresh DB for each size to avoid cross-contamination
        event_store = await EventStore.create(EVENT_DB)
        snap_store = await SnapshotStore.create(SNAP_DB)
        snapped_store = SnapshottedEventStore(event_store, snap_store)

        stream_id = f"order-bench-{n}"
        await _populate_stream(event_store, stream_id, n)

        # Benchmark: full replay (no snapshot)
        times = []
        for _ in range(5):
            t0 = time.perf_counter()
            agg = await snapped_store.load_aggregate(stream_id)
            elapsed = (time.perf_counter() - t0) * 1000
            times.append(elapsed)

        full_replay_times[n] = sum(times) / len(times)
        print(f"    N={n:>5}  full replay: {full_replay_times[n]:>8.2f}ms  "
              f"(replayed {snapped_store.events_replayed} events)")

        # ── Phase 2: Save snapshot at midpoint ───────────────────────

        mid_version = n // 2
        # Load aggregate to midpoint
        events = await event_store.load_stream(stream_id)
        mid_agg = SnapshottedOrderAggregate.rebuild(events[:mid_version])
        mid_agg.version = mid_version  # ensure version matches
        await snapped_store.save_snapshot(stream_id, mid_agg)

        # Benchmark: replay from snapshot
        times = []
        for _ in range(5):
            t0 = time.perf_counter()
            agg = await snapped_store.load_aggregate(stream_id)
            elapsed = (time.perf_counter() - t0) * 1000
            times.append(elapsed)

        snapshot_replay_times[n] = sum(times) / len(times)
        events_replayed_with_snap[n] = snapped_store.events_replayed

        await event_store.close()
        await snap_store.close()

    # ── Phase 3: Print speedup table ─────────────────────────────────

    print()
    print("  Phase 2: Snapshot replay benchmark (snapshot at N/2)")
    print("  " + "-" * 54)
    for n in BENCHMARK_SIZES:
        print(f"    N={n:>5}  from snapshot: {snapshot_replay_times[n]:>8.2f}ms  "
              f"(replayed {events_replayed_with_snap[n]} events)")

    print()
    print("  " + "=" * 58)
    print("  SPEEDUP TABLE")
    print("  " + "-" * 58)
    print(f"  {'N':>7}  {'Full (ms)':>10}  {'Snap (ms)':>10}  "
          f"{'Replayed':>9}  {'Speedup':>8}")
    print("  " + "-" * 58)

    for n in BENCHMARK_SIZES:
        full_ms = full_replay_times[n]
        snap_ms = snapshot_replay_times[n]
        replayed = events_replayed_with_snap[n]
        if snap_ms > 0:
            speedup = full_ms / snap_ms
            pct = (1 - snap_ms / full_ms) * 100
        else:
            speedup = float("inf")
            pct = 100.0
        print(f"  {n:>7}  {full_ms:>10.2f}  {snap_ms:>10.2f}  "
              f"{replayed:>9}  {speedup:>6.1f}x ({pct:.0f}%)")

    print("  " + "-" * 58)

    # ── Phase 4: Graceful fallback ───────────────────────────────────

    print()
    print("  Phase 3: Graceful fallback (snapshot deleted)")
    print("  " + "-" * 54)

    # Use the last benchmark size
    n = BENCHMARK_SIZES[-1]
    event_store = await EventStore.create(EVENT_DB)
    snap_store = await SnapshotStore.create(SNAP_DB)
    snapped_store = SnapshottedEventStore(event_store, snap_store)

    stream_id = f"order-fallback-{n}"
    await _populate_stream(event_store, stream_id, n)

    # Save a snapshot
    events = await event_store.load_stream(stream_id)
    mid_agg = SnapshottedOrderAggregate.rebuild(events[: n // 2])
    mid_agg.version = n // 2
    await snapped_store.save_snapshot(stream_id, mid_agg)

    # Load with snapshot
    t0 = time.perf_counter()
    agg_with_snap = await snapped_store.load_aggregate(stream_id)
    snap_ms = (time.perf_counter() - t0) * 1000
    snap_replayed = snapped_store.events_replayed
    snap_state = agg_with_snap.to_snapshot()

    print(f"    With snapshot:    {snap_ms:>8.2f}ms  "
          f"(replayed {snap_replayed} of {n} events)")
    print(f"    Aggregate state:  order_id={agg_with_snap.order_id}, "
          f"status={agg_with_snap.status.value if agg_with_snap.status else 'None'}, "
          f"version={agg_with_snap.version}")

    # Delete snapshot
    await snap_store.delete_snapshots(stream_id)
    print()
    print("    >>> Snapshot DELETED — simulating cache invalidation <<<")
    print()

    # Load without snapshot (full replay)
    t0 = time.perf_counter()
    agg_full = await snapped_store.load_aggregate(stream_id)
    full_ms = (time.perf_counter() - t0) * 1000
    full_replayed = snapped_store.events_replayed
    full_state = agg_full.to_snapshot()

    print(f"    Without snapshot: {full_ms:>8.2f}ms  "
          f"(replayed {full_replayed} of {n} events)")
    print(f"    Aggregate state:  order_id={agg_full.order_id}, "
          f"status={agg_full.status.value if agg_full.status else 'None'}, "
          f"version={agg_full.version}")

    # Verify states match
    states_match = (snap_state == full_state)
    print()
    if states_match:
        print("    States match: YES — full replay produces identical state")
    else:
        print("    States match: NO — BUG! snapshot and full replay diverged")
        print(f"    Snap state: {snap_state}")
        print(f"    Full state: {full_state}")

    await event_store.close()
    await snap_store.close()

    # ── Phase 5: auto-snapshot interval demo ─────────────────────────

    print()
    print("  Phase 4: Auto-snapshot every 100 events")
    print("  " + "-" * 54)

    event_store = await EventStore.create(EVENT_DB)
    snap_store = await SnapshotStore.create(SNAP_DB)
    snapped_store = SnapshottedEventStore(event_store, snap_store)

    stream_id = "order-auto-snap"
    order = fake_order(order_id=stream_id)
    all_events = _make_status_cycle_events(stream_id, order.to_dict(), 500)

    snapshots_saved = 0
    version = 0
    batch_size = 50
    for start in range(0, len(all_events), batch_size):
        batch = all_events[start : start + batch_size]
        version = await event_store.append(stream_id, version, batch)

        # Check if we should snapshot
        agg = await snapped_store.load_aggregate(stream_id)
        saved = await snapped_store.save_snapshot_if_needed(
            stream_id, agg, interval=100
        )
        if saved:
            snapshots_saved += 1
            print(f"    Auto-snapshot saved at version {agg.version}")

    print(f"    Total events: {version}, snapshots saved: {snapshots_saved}")

    # Final load — should use the latest snapshot
    t0 = time.perf_counter()
    final_agg = await snapped_store.load_aggregate(stream_id)
    final_ms = (time.perf_counter() - t0) * 1000
    print(f"    Final load: {final_ms:.2f}ms, "
          f"replayed {snapped_store.events_replayed} events "
          f"(of {version} total)")

    await event_store.close()
    await snap_store.close()

    # ── Key insight ──────────────────────────────────────────────────

    print()
    print("  " + "=" * 58)
    print("  KEY INSIGHT")
    print("  " + "-" * 58)
    print("  Snapshots are a CACHE. The event log is the source of truth.")
    print("  If the snapshot is wrong or missing, full replay gives you")
    print("  the correct state — just slower.")
    print()
    print("  This is why event sourcing is resilient: you can always")
    print("  rebuild any aggregate from scratch. Snapshots just make it")
    print("  fast enough for production traffic.")
    print()

    # ── Trade-offs ───────────────────────────────────────────────────

    print("  THE TRADE-OFFS")
    print("  " + "-" * 58)
    print("  Gained: O(1)-ish aggregate load instead of O(n) replay")
    print("          graceful degradation when snapshots are missing")
    print("          configurable snapshot interval (tune cache vs storage)")
    print()
    print("  Paid:   extra storage for snapshot table")
    print("          snapshot schema must evolve with aggregate schema")
    print("          stale snapshots need cleanup / compaction")
    print("          snapshot serialisation adds code complexity")
    print()

    # ── When to snapshot ─────────────────────────────────────────────

    print("  WHEN TO SNAPSHOT")
    print("  " + "-" * 58)
    print("  - Streams with > 100 events (below that, full replay is fine)")
    print("  - Aggregates loaded on the hot path (order lookup, cart view)")
    print("  - After every N events (100-1000) or on explicit save points")
    print("  - NOT for rarely-accessed audit/history streams")
    print()

    print("+" + "=" * WIDTH + "+")
    print()
