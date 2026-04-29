"""Schema evolution demo.

THE SCENE: It's month 6 at FoodDash. The product team wants to add
delivery fees. Simple -- add a ``delivery_fee_cents`` field to
OrderPlaced events. But your event store has 6 months of historical
events without that field. Your projections crash with
``KeyError: 'delivery_fee_cents'``. Your replay pipeline breaks. You
can't migrate the event store -- events are immutable. You need schema
evolution.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from datetime import datetime, timezone

from fooddash.db import reset_db

from ch05_event_sourcing.event_store import EventStore

from .compatibility import CompatibilityChecker, CompatibilityLevel, EventSchema
from .upcasters import (
    OrderPlacedV1ToV2,
    OrderPlacedV2ToV3,
    UpcasterChain,
    UpcastingEventStore,
    build_default_chain,
)
from .versioned_events import (
    ORDER_PLACED_V1,
    ORDER_PLACED_V2,
    ORDER_PLACED_V3,
    build_default_registry,
)

DB_NAME = "hardening_schema.db"
STREAM_ID = "all_orders"


def _make_v1_event(seq: int) -> dict:
    """Create a v1 OrderPlaced event payload."""
    order_id = uuid.uuid4().hex[:12]
    items = [
        {"item_id": uuid.uuid4().hex[:8], "name": "Margherita Pizza", "quantity": 1, "price_cents": 1299},
        {"item_id": uuid.uuid4().hex[:8], "name": "Caesar Salad", "quantity": 1, "price_cents": 899},
    ]
    total = sum(i["price_cents"] * i["quantity"] for i in items)
    return {
        "event_type": "order_placed",
        "payload": {
            "order_id": order_id,
            "customer_id": uuid.uuid4().hex[:8],
            "restaurant_id": uuid.uuid4().hex[:8],
            "items": items,
            "status": "placed",
            "total_cents": total,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "schema_version": 1,
        },
    }


def _make_v2_event(seq: int, delivery_fee: int = 500) -> dict:
    """Create a v2 OrderPlaced event payload."""
    order_id = uuid.uuid4().hex[:12]
    items = [
        {"item_id": uuid.uuid4().hex[:8], "name": "Pad Thai", "quantity": 2, "price_cents": 1199},
    ]
    total = sum(i["price_cents"] * i["quantity"] for i in items)
    return {
        "event_type": "order_placed",
        "payload": {
            "order_id": order_id,
            "customer_id": uuid.uuid4().hex[:8],
            "restaurant_id": uuid.uuid4().hex[:8],
            "items": items,
            "status": "placed",
            "total_cents": total,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "delivery_fee_cents": delivery_fee,
            "currency": "USD",
            "schema_version": 2,
        },
    }


def _make_v3_event(seq: int) -> dict:
    """Create a v3 OrderPlaced event payload."""
    order_id = uuid.uuid4().hex[:12]
    items = [
        {"item_id": uuid.uuid4().hex[:8], "name": "Sushi Roll", "quantity": 3, "price_cents": 1599},
    ]
    subtotal = sum(i["price_cents"] * i["quantity"] for i in items)
    delivery_fee = 350
    return {
        "event_type": "order_placed",
        "payload": {
            "order_id": order_id,
            "customer_id": uuid.uuid4().hex[:8],
            "restaurant_id": uuid.uuid4().hex[:8],
            "items": items,
            "status": "placed",
            "subtotal_cents": subtotal,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "delivery_fee_cents": delivery_fee,
            "currency": "USD",
            "total_with_fee_cents": subtotal + delivery_fee,
            "schema_version": 3,
        },
    }


def _v3_consumer(payload: dict) -> dict:
    """A v3 consumer that expects subtotal_cents and total_with_fee_cents."""
    return {
        "order_id": payload["order_id"],
        "subtotal": payload["subtotal_cents"],
        "total": payload["total_with_fee_cents"],
        "fee": payload["delivery_fee_cents"],
        "currency": payload["currency"],
    }


# ── Main ─────────────────────────────────────────────────────────────


async def main() -> None:
    print()
    print("+" + "=" * 70 + "+")
    print("|  Hardening: Schema Evolution                                         |")
    print("+" + "=" * 70 + "+")
    print("""
  THE SCENE
  ---------
  It's month 6 at FoodDash. The product team wants to add delivery
  fees. Simple -- add a delivery_fee_cents field to OrderPlaced events.
  But your event store has 6 months of historical events without that
  field. Your projections crash with KeyError: 'delivery_fee_cents'.
  Your replay pipeline breaks. You can't migrate the event store --
  events are immutable. You need schema evolution.
""")

    # ── 1. The Problem ──────────────────────────────────────────────
    print("  SCENARIO 1: THE PROBLEM")
    print("  " + "-" * 50)
    print("  Storing 500 v1 events (no delivery_fee_cents)...")
    print("  Then reading with a v3 consumer that expects subtotal_cents")
    print("  and total_with_fee_cents...")
    print()

    await reset_db(DB_NAME)
    store = await EventStore.create(DB_NAME)

    # Store 500 v1 events
    for i in range(500):
        event = _make_v1_event(i)
        stream = f"order-{i:04d}"
        await store.append(stream, 0, [event])

    # Try reading with v3 consumer
    events = await store.load_all()
    crashes = 0
    for e in events[:5]:
        try:
            _v3_consumer(e.payload)
        except KeyError as exc:
            crashes += 1
            if crashes <= 3:
                print(f"    CRASH: KeyError: {exc}  (event has schema_version={e.payload.get('schema_version', '?')})")

    print(f"\n    Result: {crashes}/5 events crashed the v3 consumer")
    print("    The old events don't have the fields the new code expects!")
    print()

    # ── 2. Register Schemas ─────────────────────────────────────────
    print("  SCENARIO 2: REGISTER SCHEMAS")
    print("  " + "-" * 50)

    registry = build_default_registry()
    print("  Schema evolution history for 'order_placed':")
    print()
    print("  +-----+--------------------------------------+--------------------+")
    print("  | Ver | Fields                               | Changes            |")
    print("  +-----+--------------------------------------+--------------------+")

    v1 = registry.get("order_placed", 1)
    v2 = registry.get("order_placed", 2)
    v3 = registry.get("order_placed", 3)

    v1_fields = ", ".join(sorted(v1.fields.keys()))
    print(f"  | v1  | {v1_fields:<36} | Original schema    |")

    v2_new = sorted(set(v2.fields.keys()) - set(v1.fields.keys()))
    print(f"  | v2  | + {', '.join(v2_new):<34} | Add fee + currency |")

    v3_changes = "rename total_cents"
    v3_new = sorted(set(v3.fields.keys()) - set(v2.fields.keys()))
    print(f"  | v3  | + {', '.join(v3_new):<34} | {v3_changes:<18} |")
    print(f"  |     | - total_cents -> subtotal_cents     | + total_with_fee   |")
    print("  +-----+--------------------------------------+--------------------+")
    print()
    print(f"    Latest version: v{registry.latest_version('order_placed')}")
    print(f"    Total versions: {len(registry.all_versions('order_placed'))}")
    print()

    # ── 3. Upcaster Chain ───────────────────────────────────────────
    print("  SCENARIO 3: UPCASTER CHAIN")
    print("  " + "-" * 50)
    print("  Installing v1->v2 and v2->v3 upcasters...")
    print("  Reading the same 500 v1 events through UpcastingEventStore...")
    print()

    chain = build_default_chain()
    upcasting_store = UpcastingEventStore(store, chain)

    events = await upcasting_store.load_all()
    successes = 0
    sample_result = None
    for e in events:
        result = _v3_consumer(e.payload)
        successes += 1
        if sample_result is None:
            sample_result = result

    print(f"    Result: {successes}/{len(events)} events processed successfully!")
    print()
    if sample_result:
        print("    Sample upcasted event:")
        print(f"      order_id:           {sample_result['order_id']}")
        print(f"      subtotal_cents:     {sample_result['subtotal']}  (was total_cents)")
        print(f"      delivery_fee_cents: {sample_result['fee']}  (added by v1->v2, default=0)")
        print(f"      total_with_fee:     {sample_result['total']}  (subtotal + fee)")
        print(f"      currency:           {sample_result['currency']}  (added by v1->v2, default=USD)")
    print()
    print(f"    Events upcasted:      {upcasting_store.events_upcasted_count}")
    print(f"    Total chain hops:     {upcasting_store.upcasting_chain_hops_total}")
    print()

    # ── 4. Mixed Stream ─────────────────────────────────────────────
    print("  SCENARIO 4: MIXED VERSION STREAM")
    print("  " + "-" * 50)
    print("  Storing 200 v1 + 200 v2 + 100 v3 events in one store...")
    print()

    await reset_db(DB_NAME)
    mixed_store = await EventStore.create(DB_NAME)

    for i in range(200):
        event = _make_v1_event(i)
        await mixed_store.append(f"order-v1-{i:04d}", 0, [event])

    for i in range(200):
        event = _make_v2_event(i, delivery_fee=500)
        await mixed_store.append(f"order-v2-{i:04d}", 0, [event])

    for i in range(100):
        event = _make_v3_event(i)
        await mixed_store.append(f"order-v3-{i:04d}", 0, [event])

    chain2 = build_default_chain()
    upcasting_mixed = UpcastingEventStore(mixed_store, chain2)
    all_events = await upcasting_mixed.load_all()

    version_counts = {"from_v1": 0, "from_v2": 0, "from_v3": 0}
    all_ok = True
    for e in all_events:
        try:
            result = _v3_consumer(e.payload)
        except KeyError:
            all_ok = False
            continue

        # Detect original version from stream_id
        if e.stream_id.startswith("order-v1"):
            version_counts["from_v1"] += 1
        elif e.stream_id.startswith("order-v2"):
            version_counts["from_v2"] += 1
        elif e.stream_id.startswith("order-v3"):
            version_counts["from_v3"] += 1

    print(f"    All {len(all_events)} events arrive at v3: {'YES' if all_ok else 'NO'}")
    print(f"    From v1 (upcasted v1->v2->v3): {version_counts['from_v1']}")
    print(f"    From v2 (upcasted v2->v3):     {version_counts['from_v2']}")
    print(f"    From v3 (no upcast needed):     {version_counts['from_v3']}")
    print(f"    Events upcasted:               {upcasting_mixed.events_upcasted_count}")
    print(f"    Total chain hops:              {upcasting_mixed.upcasting_chain_hops_total}")
    print()

    # ── 5. Compatibility Checking ───────────────────────────────────
    print("  SCENARIO 5: COMPATIBILITY CHECKING")
    print("  " + "-" * 50)
    print()

    checker = CompatibilityChecker()

    result_v1_v2 = checker.check(ORDER_PLACED_V1, ORDER_PLACED_V2)
    result_v2_v3 = checker.check(ORDER_PLACED_V2, ORDER_PLACED_V3)

    # Hypothetical v4 with required field, no default
    v4_breaking = EventSchema(
        event_type="order_placed",
        version=4,
        fields={**ORDER_PLACED_V3.fields, "tip_cents": "int"},
        required_fields=ORDER_PLACED_V3.required_fields | {"tip_cents"},
        defaults={},
    )
    result_v3_v4 = checker.check(ORDER_PLACED_V3, v4_breaking)

    print("  +------------------+--------------+--------------------------------------+")
    print("  | Transition       | Compatibility| Issues                               |")
    print("  +------------------+--------------+--------------------------------------+")

    for label, result in [("v1 -> v2", result_v1_v2), ("v2 -> v3", result_v2_v3), ("v3 -> v4 (hypo)", result_v3_v4)]:
        level = result.level.value.upper()
        first_issue = result.issues[0] if result.issues else ""
        # Truncate long issues
        if len(first_issue) > 36:
            first_issue = first_issue[:33] + "..."
        print(f"  | {label:<16} | {level:<12} | {first_issue:<36} |")
        for issue in result.issues[1:]:
            if len(issue) > 36:
                issue = issue[:33] + "..."
            print(f"  |                  |              | {issue:<36} |")

    print("  +------------------+--------------+--------------------------------------+")
    print()

    for label, result in [("v1 -> v2", result_v1_v2), ("v2 -> v3", result_v2_v3), ("v3 -> v4", result_v3_v4)]:
        print(f"    {label}: {result.level.value.upper()}")
        for issue in result.issues:
            print(f"      - {issue}")
        print()

    # ── 6. Performance Benchmark ────────────────────────────────────
    print("  SCENARIO 6: UPCASTING PERFORMANCE")
    print("  " + "-" * 50)

    chain_bench = build_default_chain()
    sample_v1 = _make_v1_event(0)["payload"]

    # Warm up
    for _ in range(100):
        chain_bench.upcast_to_latest(sample_v1, 1)

    # Benchmark
    iterations = 10_000
    start = time.perf_counter()
    for _ in range(iterations):
        chain_bench.upcast_to_latest(sample_v1, 1)
    elapsed = time.perf_counter() - start

    per_event_us = (elapsed / iterations) * 1_000_000

    print(f"    Upcasted {iterations:,} events (v1 -> v3, 2 hops)")
    print(f"    Total time:     {elapsed * 1000:.1f} ms")
    print(f"    Per event:      {per_event_us:.1f} us")
    print(f"    Throughput:     {iterations / elapsed:,.0f} events/sec")
    print()
    if per_event_us < 100:
        print("    Verdict: NEGLIGIBLE overhead -- microseconds per event")
    else:
        print(f"    Verdict: {per_event_us:.0f} us/event -- acceptable for most workloads")
    print()

    # ── 7. Summary Tables ───────────────────────────────────────────
    print("  SUMMARY")
    print("  " + "-" * 50)
    print()
    print("  Schema Evolution History:")
    print("  +-----+--------------------+----------------------------+")
    print("  | Ver | Change             | Impact                     |")
    print("  +-----+--------------------+----------------------------+")
    print("  | v1  | Original schema    | 7 fields                   |")
    print("  | v2  | +delivery_fee_cents | +2 fields, defaults added  |")
    print("  |     | +currency          |                            |")
    print("  | v3  | total->subtotal    | rename + computed field    |")
    print("  |     | +total_with_fee    |                            |")
    print("  +-----+--------------------+----------------------------+")
    print()
    print("  Compatibility Results:")
    print("  +------------------+----------+")
    print("  | Transition       | Level    |")
    print("  +------------------+----------+")
    print(f"  | v1 -> v2         | {result_v1_v2.level.value.upper():<8} |")
    print(f"  | v2 -> v3         | {result_v2_v3.level.value.upper():<8} |")
    print(f"  | v3 -> v4 (hypo)  | {result_v3_v4.level.value.upper():<8} |")
    print("  +------------------+----------+")
    print()
    print("  Upcasting Stats:")
    print(f"    Mixed-stream events upcasted: {upcasting_mixed.events_upcasted_count}")
    print(f"    Total chain hops:             {upcasting_mixed.upcasting_chain_hops_total}")
    print(f"    Per-event upcast latency:     {per_event_us:.1f} us")
    print()

    # ── Key Insight ─────────────────────────────────────────────────
    print("  KEY INSIGHT")
    print("  " + "-" * 50)
    print("  Events are immutable -- you can't ALTER TABLE on history.")
    print("  Schema evolution = transform on READ, not on write.")
    print("  Upcasters are pure functions that bring old events to the")
    print("  current schema. The event store never changes; the")
    print("  interpretation evolves.")
    print()
    print("  Write path: always writes at the LATEST schema version.")
    print("  Read path:  upcasters transform old versions on the fly.")
    print("  Result:     6 months of v1 events seamlessly become v3.")
    print()

    # ── Trade-offs ──────────────────────────────────────────────────
    print("  THE TRADE-OFFS")
    print("  " + "-" * 50)
    print("  Gained: immutable event store -- no risky migrations")
    print("          old events stay valid forever")
    print("          new code reads all historical data seamlessly")
    print("          compatibility checks prevent accidental breakage")
    print()
    print("  Paid:   must maintain upcaster chain for every schema change")
    print("          read-time overhead (microseconds, but nonzero)")
    print("          breaking changes require careful upcaster logic")
    print("          testing burden grows with each schema version")
    print()

    # ── Clean up ─────────────────────────────────────────────────────
    await mixed_store.close()
    await reset_db(DB_NAME)
