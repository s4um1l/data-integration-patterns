"""Ch05 Recovery: Event Sourcing read-model rebuild demonstration.

Scenario: build a read model -> destroy it -> rebuild from event log
-> verify exact match. The event log is immutable truth.
"""

from __future__ import annotations

import asyncio
import time

from fooddash.domain import EventType, fake_order

from .event_store import EventStore, DB_NAME, StoredEvent
from .aggregates import OrderAggregate

NUM_ORDERS = 500
RECOVERY_DB = "ch05_recovery.db"


def build_read_model(events: list[StoredEvent]) -> dict[str, dict]:
    """Build a read model dict: order_id -> {status, total_cents} by replaying events."""
    model: dict[str, dict] = {}
    for event in events:
        stream_id = event.stream_id
        if stream_id not in model:
            model[stream_id] = {"status": None, "total_cents": 0}

        if event.event_type == EventType.ORDER_PLACED.value:
            model[stream_id]["status"] = "placed"
            model[stream_id]["total_cents"] = event.payload.get("total_cents", 0)
        elif event.event_type == EventType.ORDER_CONFIRMED.value:
            model[stream_id]["status"] = "confirmed"
        elif event.event_type == EventType.KITCHEN_STARTED.value:
            model[stream_id]["status"] = "preparing"
        elif event.event_type == EventType.ORDER_CANCELLED.value:
            model[stream_id]["status"] = "cancelled"

    return model


async def run_recovery_demo() -> None:
    print()
    print("=" * 64)
    print("  RECOVERY DEMONSTRATION: Ch05 Event Sourcing")
    print("=" * 64)
    print()

    # ── Step 1: Create event store and append events ─────────────
    store = await EventStore.create(RECOVERY_DB)

    print(f"  Step 1: Appending events for {NUM_ORDERS} orders...")
    order_ids: list[str] = []

    for i in range(NUM_ORDERS):
        order = fake_order()
        agg = OrderAggregate()
        events = agg.place_order(order)
        await store.append(order.order_id, expected_version=0, events=events)
        order_ids.append(order.order_id)

        # Confirm every 3rd order (adds lifecycle events)
        if i % 3 == 0:
            stream = await store.load_stream(order.order_id)
            agg2 = OrderAggregate.rebuild(stream)
            confirm_events = agg2.confirm_order()
            await store.append(order.order_id, expected_version=agg2.version - 1, events=confirm_events)

    total_events = await store.event_count()
    print(f"         {total_events} total events stored ({NUM_ORDERS} orders,")
    confirmed_count = sum(1 for i in range(NUM_ORDERS) if i % 3 == 0)
    print(f"         {confirmed_count} confirmed with extra lifecycle events).")
    print()

    # ── Step 2: Build original read model ────────────────────────
    print("  Step 2: Building read model by replaying all events...")
    t0 = time.monotonic()
    all_events = await store.load_all(from_position=0)
    original_model = build_read_model(all_events)
    build_time_ms = (time.monotonic() - t0) * 1000
    print(f"         Read model built: {len(original_model)} orders, {build_time_ms:.1f} ms")

    # Show sample orders
    sample_ids = order_ids[:5]
    print("         Sample orders:")
    for oid in sample_ids:
        entry = original_model.get(oid, {})
        print(f"           {oid}: status={entry.get('status')}, total_cents={entry.get('total_cents')}")
    print()

    # ── Step 3: DESTROY — clear the read model ───────────────────
    print("  Step 3: DESTROY — clearing read model entirely (simulating corruption)...")
    original_model_copy = {k: dict(v) for k, v in original_model.items()}
    original_model.clear()
    print(f"         Read model now has {len(original_model)} entries (wiped).")
    print()

    # ── Step 4: REBUILD — replay ALL events from event store ─────
    print("  Step 4: REBUILD — replaying ALL events from EventStore...")
    rebuild_start = time.monotonic()
    all_events_replay = await store.load_all(from_position=0)
    rebuilt_model = build_read_model(all_events_replay)
    rebuild_time_ms = (time.monotonic() - rebuild_start) * 1000
    events_replayed = len(all_events_replay)

    print(f"         Read model rebuilt: {len(rebuilt_model)} orders")
    print(f"         Events replayed: {events_replayed}")
    print(f"         Rebuild time: {rebuild_time_ms:.1f} ms")
    print()

    # ── Step 5: VERIFY — compare rebuilt to original ─────────────
    print("  Step 5: Verifying rebuilt model matches original...")
    mismatches = 0
    for oid in order_ids:
        orig = original_model_copy.get(oid, {})
        rebuilt = rebuilt_model.get(oid, {})
        if orig != rebuilt:
            mismatches += 1
            print(f"         MISMATCH: {oid}")
            print(f"           original: {orig}")
            print(f"           rebuilt:  {rebuilt}")

    missing_in_rebuilt = set(original_model_copy.keys()) - set(rebuilt_model.keys())
    extra_in_rebuilt = set(rebuilt_model.keys()) - set(original_model_copy.keys())

    print("         Sample rebuilt orders:")
    for oid in sample_ids:
        entry = rebuilt_model.get(oid, {})
        print(f"           {oid}: status={entry.get('status')}, total_cents={entry.get('total_cents')}")
    print()

    await store.close()

    # ── Results ──────────────────────────────────────────────────
    print("  " + "-" * 56)
    print("  RESULTS")
    print("  " + "-" * 56)
    print(f"  Total orders:                {NUM_ORDERS}")
    print(f"  Total events in store:       {total_events}")
    print(f"  Events replayed:             {events_replayed}")
    print(f"  Original read model size:    {len(original_model_copy)}")
    print(f"  Rebuilt read model size:     {len(rebuilt_model)}")
    print(f"  Mismatches:                  {mismatches}")
    print(f"  Missing in rebuilt:          {len(missing_in_rebuilt)}")
    print(f"  Extra in rebuilt:            {len(extra_in_rebuilt)}")
    print(f"  Rebuild time:                {rebuild_time_ms:.1f} ms")
    print()

    # ── Key insight ──────────────────────────────────────────────
    print("  KEY INSIGHT")
    print("  " + "-" * 56)
    print("  The event log is immutable truth. Read models are disposable")
    print("  -- drop and rebuild anytime. The event store never loses data,")
    print("  so any derived view can be reconstructed from scratch by")
    print("  replaying events from position 0.")
    print()

    # ── Verification ─────────────────────────────────────────────
    passed = (
        mismatches == 0
        and len(missing_in_rebuilt) == 0
        and len(extra_in_rebuilt) == 0
        and len(rebuilt_model) == len(original_model_copy)
    )
    if passed:
        print("  VERIFICATION: PASS — rebuilt read model matches original exactly.")
    else:
        print("  VERIFICATION: FAIL")
        print(f"    Mismatches: {mismatches}")
        print(f"    Missing: {len(missing_in_rebuilt)}, Extra: {len(extra_in_rebuilt)}")
    print()
