"""Ch06 CQRS Recovery — destroy the read model, rebuild from event store, verify zero data loss.

Demonstrates the core CQRS guarantee: the event store is the source of truth.
Delete the entire read database. Replay all events. Every order reappears.
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime

from fooddash.broker import InMemoryBroker
from fooddash.db import reset_db
from fooddash.domain import DomainEvent, EventType, fake_order

from .command_side import (
    CommandHandler,
    EventStore,
    PlaceOrder,
    WRITE_DB,
)
from .query_side import ReadModelProjection, READ_DB


NUM_ORDERS = 500


async def run_recovery_demo() -> None:
    """Run the CQRS read-model recovery demonstration."""

    print("=" * 72)
    print("  RECOVERY DEMONSTRATION: CQRS Read-Model Rebuild")
    print("=" * 72)
    print()

    # ------------------------------------------------------------------
    # Phase 1: Set up event store + read model, place 500 orders
    # ------------------------------------------------------------------
    print("[Phase 1] Setting up event store and placing orders ...")

    await reset_db(WRITE_DB)
    await reset_db(READ_DB)

    broker = InMemoryBroker()
    store = await EventStore.create(WRITE_DB)
    projection = await ReadModelProjection.create(READ_DB)
    handler = CommandHandler(store, broker)

    # We subscribe to the broker manually to feed projection directly
    queue = await broker.subscribe("orders")

    order_ids: list[str] = []
    expected_totals: dict[str, int] = {}  # order_id -> total_cents

    t0 = time.monotonic()
    for i in range(NUM_ORDERS):
        order = fake_order()
        await handler.handle(PlaceOrder(order=order))
        order_ids.append(order.order_id)
        expected_totals[order.order_id] = order.total_cents

    # Drain the broker queue into the projection
    events_synced = 0
    while not queue.empty():
        event = queue.get_nowait()
        if event is not None:
            await projection.apply_event(event)
            events_synced += 1

    phase1_ms = (time.monotonic() - t0) * 1000

    # Verify read model has all orders
    before_count = await projection.get_order_count()
    before_status = await projection.get_status_summary()

    # Spot-check a few orders
    spot_checks_before: dict[str, dict] = {}
    for oid in order_ids[:5]:
        row = await projection.get_order(oid)
        if row:
            spot_checks_before[oid] = row

    print(f"  Orders placed:          {NUM_ORDERS}")
    print(f"  Events synced to read:  {events_synced}")
    print(f"  Read model order count: {before_count}")
    print(f"  Status summary:         {before_status}")
    print(f"  Time:                   {phase1_ms:.1f} ms")
    print()

    # ------------------------------------------------------------------
    # Phase 2: DESTROY the read model
    # ------------------------------------------------------------------
    print("[Phase 2] DESTROYING the read model database ...")

    await projection.close()
    await reset_db(READ_DB)

    # Verify it is gone
    destroyed_projection = await ReadModelProjection.create(READ_DB)
    destroyed_count = await destroyed_projection.get_order_count()
    await destroyed_projection.close()
    await reset_db(READ_DB)

    print(f"  Read model deleted. Orders remaining: {destroyed_count}")
    print()

    # ------------------------------------------------------------------
    # Phase 3: REBUILD from event store
    # ------------------------------------------------------------------
    print("[Phase 3] REBUILDING read model by replaying all events ...")

    t_rebuild = time.monotonic()

    # Load every event from the event store
    all_events = await store.load_all(from_position=0)
    events_to_replay = len(all_events)

    # Create a fresh read model
    rebuilt_projection = await ReadModelProjection.create(READ_DB)

    # Replay each stored event through the projection
    for stored_event in all_events:
        # Convert StoredEvent back to DomainEvent for the projection
        domain_event = DomainEvent(
            event_id=f"{stored_event.stream_id}-v{stored_event.version}",
            event_type=EventType(stored_event.event_type),
            aggregate_id=stored_event.stream_id,
            payload=stored_event.payload,
            timestamp=datetime.fromisoformat(stored_event.timestamp),
            sequence_number=stored_event.global_position,
        )
        await rebuilt_projection.apply_event(domain_event)

    rebuild_ms = (time.monotonic() - t_rebuild) * 1000

    after_count = await rebuilt_projection.get_order_count()
    after_status = await rebuilt_projection.get_status_summary()

    print(f"  Events replayed:        {events_to_replay}")
    print(f"  Read model order count: {after_count}")
    print(f"  Status summary:         {after_status}")
    print(f"  Rebuild time:           {rebuild_ms:.1f} ms")
    print()

    # ------------------------------------------------------------------
    # Phase 4: VERIFY zero data loss
    # ------------------------------------------------------------------
    print("[Phase 4] Verifying zero data loss ...")

    errors: list[str] = []

    if after_count != before_count:
        errors.append(f"Count mismatch: before={before_count}, after={after_count}")

    if after_status != before_status:
        errors.append(f"Status mismatch: before={before_status}, after={after_status}")

    # Spot-check individual orders
    mismatched_orders = 0
    for oid in order_ids:
        row = await rebuilt_projection.get_order(oid)
        if row is None:
            errors.append(f"Order {oid} missing from rebuilt read model")
            mismatched_orders += 1
        elif row["total_cents"] != expected_totals[oid]:
            errors.append(
                f"Order {oid} total mismatch: expected={expected_totals[oid]}, got={row['total_cents']}"
            )
            mismatched_orders += 1

    print(f"  Orders before destroy:  {before_count}")
    print(f"  Orders after rebuild:   {after_count}")
    print(f"  Status before:          {before_status}")
    print(f"  Status after:           {after_status}")
    print(f"  Orders verified:        {NUM_ORDERS - mismatched_orders}/{NUM_ORDERS}")
    print()

    # Cleanup
    await rebuilt_projection.close()
    await store.close()

    # ------------------------------------------------------------------
    # Result
    # ------------------------------------------------------------------
    print("-" * 72)
    if not errors:
        print("  RESULT: PASS")
        print("  Delete the entire read database. Rebuild from events. Zero data loss.")
    else:
        print("  RESULT: FAIL")
        for err in errors[:10]:
            print(f"    - {err}")
    print("-" * 72)
