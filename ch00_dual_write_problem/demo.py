"""Ch00: Demonstrate the dual-write problem — why you can't atomically write to two systems.

This chapter is conceptual. It shows the three failure modes:
1. DB succeeds, event publish fails → lost event
2. Event publishes, DB fails → ghost event
3. Both succeed but in different order to different consumers → inconsistency

No benchmark here — just a clear demonstration of each failure mode.
"""

from __future__ import annotations

import asyncio
import json

from fooddash.domain import fake_order, order_placed_event, Order, DomainEvent
from fooddash.errors import SimulatedNetworkError, SimulatedCrash


async def scenario_1_lost_event() -> None:
    """DB write succeeds, event publish fails. The order exists but no one knows about it."""
    print("\n" + "─" * 64)
    print("  SCENARIO 1: Lost Event")
    print("  DB write succeeds → crash → event never published")
    print("─" * 64)

    order = fake_order()
    event = order_placed_event(order)

    # Step 1: Write to database (succeeds)
    db_state: dict[str, dict] = {}
    db_state[order.order_id] = order.to_dict()
    print(f"  ✓ DB write succeeded: order {order.order_id}")

    # Step 2: Crash before publishing
    try:
        raise SimulatedCrash("Process crashed after DB write, before event publish")
    except SimulatedCrash as e:
        print(f"  ✗ {e}")

    # Step 3: Check state
    broker_events: list[DomainEvent] = []  # empty — nothing was published
    print(f"\n  Result:")
    print(f"    Database:  order {order.order_id} EXISTS")
    print(f"    Broker:    order {order.order_id} MISSING")
    print(f"    Billing:   will NEVER charge for this order")
    print(f"    Kitchen:   will NEVER prepare this order")
    print(f"    Customer:  waiting forever for food that's never coming")


async def scenario_2_ghost_event() -> None:
    """Event publishes first, but DB write fails. Downstream sees an order that doesn't exist."""
    print("\n" + "─" * 64)
    print("  SCENARIO 2: Ghost Event")
    print("  Event published → DB write fails → phantom order in system")
    print("─" * 64)

    order = fake_order()
    event = order_placed_event(order)

    # Step 1: Publish event first (succeeds)
    broker_events: list[DomainEvent] = [event]
    print(f"  ✓ Event published: order {order.order_id}")

    # Step 2: DB write fails
    db_state: dict[str, dict] = {}
    try:
        raise SimulatedNetworkError("Database connection timeout during INSERT")
    except SimulatedNetworkError as e:
        print(f"  ✗ DB write failed: {e}")

    # Step 3: Check state
    print(f"\n  Result:")
    print(f"    Database:  order {order.order_id} MISSING")
    print(f"    Broker:    order {order.order_id} EXISTS")
    print(f"    Billing:   will charge customer for non-existent order")
    print(f"    Kitchen:   will prepare food for non-existent order")
    print(f"    Customer:  gets charged, food arrives, but order 'doesn't exist' in system")


async def scenario_3_ordering() -> None:
    """Both succeed but consumers see events in different orders."""
    print("\n" + "─" * 64)
    print("  SCENARIO 3: Ordering Problem")
    print("  Both writes succeed, but consumers process at different speeds")
    print("─" * 64)

    order = fake_order()

    # Simulate: order placed, then immediately cancelled
    print(f"  ✓ Order {order.order_id} PLACED and written to DB")
    print(f"  ✓ OrderPlaced event published")
    print(f"  ✓ Order {order.order_id} CANCELLED and updated in DB")
    print(f"  ✓ OrderCancelled event published")

    print(f"\n  But consumers process at different speeds:")
    print(f"    Billing (fast):   sees PLACED → CANCELLED → correctly refunds")
    print(f"    Kitchen (slow):   sees PLACED → starts cooking → sees CANCELLED too late")
    print(f"    Analytics (down): sees nothing → metrics show 0 orders for this period")


async def main() -> None:
    print()
    print("╔══════════════════════════════════════════════════════════════╗")
    print("║  Chapter 00: The Dual-Write Problem                        ║")
    print("╚══════════════════════════════════════════════════════════════╝")

    print("""
  THE SCENE
  ─────────
  You're building FoodDash, a food delivery platform. When a customer
  places an order, you need to:

    1. Save the order to your database
    2. Tell billing to charge the customer
    3. Tell the kitchen to start preparing
    4. Tell driver matching to find a driver
    5. Tell analytics to update dashboards
    6. Tell notifications to send a confirmation

  Your first instinct: write to the database, then publish an event
  to a message broker. Two writes, two systems.

  THE PROBLEM
  ───────────
  There is no atomic operation that spans your database AND your
  message broker. They are separate systems with separate failure modes.

    ┌──────────┐     ┌──────────┐
    │ Database │     │  Broker  │
    └────┬─────┘     └────┬─────┘
         │                │
    Write order       Publish event
         │                │
         ▼                ▼
      Success?         Success?

  If BOTH succeed: great.
  If BOTH fail: fine, tell the customer to retry.
  If ONE succeeds and the OTHER fails: DATA INCONSISTENCY.

  This is the dual-write problem. Let's see the three ways it breaks.
""")

    await scenario_1_lost_event()
    await scenario_2_ghost_event()
    await scenario_3_ordering()

    print("\n" + "═" * 64)
    print("  THE FUNDAMENTAL TRUTH")
    print("═" * 64)
    print("""
  You CANNOT make two writes to two different systems atomic without
  a coordination protocol. This isn't a bug you can fix with retries
  or try/catch. It's a fundamental constraint of distributed systems.

  The question isn't IF you'll have inconsistency — it's HOW MUCH
  and what you'll do about it.

  Next chapter: let's measure exactly how bad naive dual writes are
  with a real benchmark. 1000 orders, 5% failure rate.
""")
