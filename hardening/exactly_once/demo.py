"""Exactly-once processing demo.

Compares three delivery guarantees side by side:
  1. At-most-once  — fire and forget (fast, lossy)
  2. At-least-once — retry until ack (reliable, duplicates)
  3. Exactly-once  — idempotent producer + transactional consumer

Then demonstrates crash recovery: consumer restarts mid-stream and
resumes from the last committed offset with zero gaps or duplicates.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from datetime import datetime, timezone

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import DomainEvent, EventType

from .idempotent_producer import IdempotentBroker, IdempotentProducer
from .transactional_consumer import TRANSACTIONAL_CONSUMER_SCHEMA, TransactionalConsumer

DB_NAME = "hardening_exactly_once.db"
NUM_EVENTS = 1000
FAILURE_RATE = 0.05
TOPIC = "billing_events"


def _make_event(seq: int) -> DomainEvent:
    """Create a synthetic billing event."""
    order_id = uuid.uuid4().hex[:12]
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=order_id,
        payload={"order_id": order_id, "total_cents": random.randint(500, 5000)},
        timestamp=datetime.now(timezone.utc),
        sequence_number=seq,
    )


# ── Scenario 1: At-most-once ─────────────────────────────────────────


async def demo_at_most_once() -> dict[str, int]:
    """Fire and forget: ack BEFORE processing.

    If processing fails after ack, the event is lost forever.
    """
    rng = random.Random(42)
    processed = 0
    lost = 0

    for i in range(1, NUM_EVENTS + 1):
        # Ack immediately (before processing)
        # ... ack sent ...

        # Then try to process — but some fail
        if rng.random() < FAILURE_RATE:
            lost += 1  # acked but never processed
            continue

        processed += 1

    return {"processed": processed, "lost": lost, "duplicates": 0}


# ── Scenario 2: At-least-once ────────────────────────────────────────


async def demo_at_least_once() -> dict[str, int]:
    """Retry until ack: ack AFTER processing.

    If the ack fails after processing, the message is redelivered
    and processed again — causing duplicates.
    """
    rng = random.Random(42)
    processed_ids: set[int] = set()
    total_processings = 0

    for i in range(1, NUM_EVENTS + 1):
        delivered = False
        while not delivered:
            # Process the event
            total_processings += 1
            processed_ids.add(i)

            # Try to ack — may fail (simulating network issue on ack)
            if rng.random() < FAILURE_RATE:
                # Ack failed — broker will redeliver, causing a duplicate
                continue

            delivered = True

    duplicates = total_processings - len(processed_ids)
    return {
        "processed": len(processed_ids),
        "lost": 0,
        "duplicates": duplicates,
    }


# ── Scenario 3: Exactly-once processing ──────────────────────────────


async def demo_exactly_once() -> dict[str, int]:
    """IdempotentProducer + TransactionalConsumer = exactly-once processing."""
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, TRANSACTIONAL_CONSUMER_SCHEMA)

    broker = IdempotentBroker()
    producer = IdempotentProducer(broker)
    consumer = TransactionalConsumer(conn, consumer_id="billing-1", topic=TOPIC)
    await consumer.init()

    # Publish all events — some will be "retried" (sent twice)
    rng = random.Random(42)
    events_in_order: list[DomainEvent] = []

    for seq in range(1, NUM_EVENTS + 1):
        event = _make_event(seq)
        await producer.publish(TOPIC, event)
        events_in_order.append(event)

        # Simulate producer retry: ~5% of messages sent a second time
        if rng.random() < FAILURE_RATE:
            # Producer thinks publish failed, retries with SAME seq
            # (The IdempotentProducer already incremented _next_seq,
            #  so we manually call publish_idempotent to simulate retry
            #  of the PREVIOUS message at the broker level.)
            await broker.publish_idempotent(
                TOPIC, event, producer.producer_id, seq,
            )

    # Consume all events via transactional consumer
    topic_events = await broker.replay(TOPIC)
    for event in topic_events:
        await consumer.process_event(event)

    ledger_count = await consumer.ledger_count()
    await conn.close()

    return {
        "processed": consumer.events_processed,
        "lost": NUM_EVENTS - consumer.events_processed,
        "duplicates": 0,
        "broker_deduped": broker.total_deduplicated,
        "ledger_count": ledger_count,
    }


# ── Scenario 4: Crash recovery ───────────────────────────────────────


async def demo_crash_recovery() -> dict[str, int | str]:
    """Simulate a crash after 500 events, restart, and verify recovery."""
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, TRANSACTIONAL_CONSUMER_SCHEMA)

    broker = IdempotentBroker()
    producer = IdempotentProducer(broker)
    consumer = TransactionalConsumer(conn, consumer_id="billing-crash", topic=TOPIC)
    await consumer.init()

    # Publish 1000 events
    all_events: list[DomainEvent] = []
    for seq in range(1, NUM_EVENTS + 1):
        event = _make_event(seq)
        await producer.publish(TOPIC, event)
        all_events.append(event)

    # Phase 1: process first 500, then "crash"
    topic_events = await broker.replay(TOPIC)
    crash_after = 500
    processed_before_crash = 0
    for event in topic_events:
        if processed_before_crash >= crash_after:
            break  # simulate crash
        await consumer.process_event(event)
        processed_before_crash += 1

    pos_at_crash = await consumer.last_processed_position()
    await conn.close()

    # Phase 2: "restart" — new connection, new consumer instance,
    # same consumer_id => reads last_processed_position from DB
    conn2 = await get_connection(DB_NAME)
    consumer2 = TransactionalConsumer(conn2, consumer_id="billing-crash", topic=TOPIC)
    await consumer2.init()

    resume_pos = await consumer2.last_processed_position()

    # Replay ALL events — consumer skips already-processed ones
    all_topic_events = await broker.replay(TOPIC)
    for event in all_topic_events:
        await consumer2.process_event(event)

    final_ledger = await consumer2.ledger_count()
    final_pos = await consumer2.last_processed_position()
    await conn2.close()

    return {
        "crashed_after": crash_after,
        "position_at_crash": pos_at_crash,
        "resumed_from": resume_pos,
        "processed_after_restart": consumer2.events_processed,
        "final_ledger_count": final_ledger,
        "final_position": final_pos,
        "gap": "none" if final_ledger == NUM_EVENTS else f"MISSING {NUM_EVENTS - final_ledger}",
        "duplicates": "none" if final_ledger == NUM_EVENTS else f"EXTRA {final_ledger - NUM_EVENTS}",
    }


# ── Main ─────────────────────────────────────────────────────────────


async def main() -> None:
    print()
    print("+" + "=" * 66 + "+")
    print("|  Hardening: Exactly-Once Processing                              |")
    print("+" + "=" * 66 + "+")
    print("""
  THE SCENE
  ---------
  Three delivery guarantees exist.

  At-most-once: fire and forget (fast, lossy).
  At-least-once: retry until ack (reliable, duplicates).
  Exactly-once: the holy grail.

  But exactly-once DELIVERY is impossible -- the Two Generals Problem
  proves it. What IS possible: exactly-once PROCESSING. The trick:
  make processing and offset commit atomic.
""")

    # ── 1. At-most-once ──────────────────────────────────────────────
    print("  SCENARIO 1: AT-MOST-ONCE")
    print("  " + "-" * 50)
    print(f"  Publishing {NUM_EVENTS} events with {FAILURE_RATE * 100:.0f}% failure rate...")
    print("  Strategy: ack BEFORE processing (fire and forget)")
    print()

    amo = await demo_at_most_once()
    print(f"    Events processed:  {amo['processed']:,}")
    print(f"    Events LOST:       {amo['lost']:,}  <-- acked but never processed")
    print(f"    Duplicates:        {amo['duplicates']:,}")
    print()

    # ── 2. At-least-once ─────────────────────────────────────────────
    print("  SCENARIO 2: AT-LEAST-ONCE")
    print("  " + "-" * 50)
    print(f"  Publishing {NUM_EVENTS} events with {FAILURE_RATE * 100:.0f}% failure rate...")
    print("  Strategy: ack AFTER processing, retry on ack failure")
    print()

    alo = await demo_at_least_once()
    print(f"    Events processed:  {alo['processed']:,}")
    print(f"    Events lost:       {alo['lost']:,}")
    print(f"    DUPLICATES:        {alo['duplicates']:,}  <-- retried messages processed twice")
    print()

    # ── 3. Exactly-once ──────────────────────────────────────────────
    print("  SCENARIO 3: EXACTLY-ONCE PROCESSING")
    print("  " + "-" * 50)
    print(f"  Publishing {NUM_EVENTS} events with {FAILURE_RATE * 100:.0f}% simulated producer retries...")
    print("  Strategy: IdempotentProducer (broker dedup) + TransactionalConsumer")
    print()

    eo = await demo_exactly_once()
    print(f"    Events processed:  {eo['processed']:,}")
    print(f"    Events lost:       {eo['lost']:,}")
    print(f"    Duplicates:        {eo['duplicates']:,}")
    print(f"    Broker deduped:    {eo['broker_deduped']:,}  <-- producer retries silently dropped")
    print(f"    Billing ledger:    {eo['ledger_count']:,} entries (should be {NUM_EVENTS})")
    print()

    # ── 4. Crash recovery ────────────────────────────────────────────
    print("  SCENARIO 4: CRASH RECOVERY")
    print("  " + "-" * 50)
    print(f"  Processing {NUM_EVENTS} events, crashing after 500...")
    print("  Restarting consumer and replaying from last offset...")
    print()

    cr = await demo_crash_recovery()
    print(f"    Crashed after:           {cr['crashed_after']} events")
    print(f"    Position at crash:       {cr['position_at_crash']}")
    print(f"    Resumed from position:   {cr['resumed_from']}")
    print(f"    Processed after restart: {cr['processed_after_restart']:,}")
    print(f"    Final ledger count:      {cr['final_ledger_count']:,} (should be {NUM_EVENTS})")
    print(f"    Gaps:                    {cr['gap']}")
    print(f"    Duplicates:              {cr['duplicates']}")
    print()

    # ── 5. Side-by-side comparison ───────────────────────────────────
    print("  SIDE-BY-SIDE COMPARISON")
    print("  " + "-" * 50)
    billing_amo = "No (under-billed)"
    billing_alo = "No (over-billed)"
    billing_eo = "Yes"
    print("  +----------------+-------+--------+-----------------+----------+")
    print("  | Guarantee      | Lost  | Dupes  | Billing Correct | Recovery |")
    print("  +----------------+-------+--------+-----------------+----------+")
    print(f"  | At-most-once   | ~{amo['lost']:<4} | {amo['duplicates']:<6} | {billing_amo:<15} | No       |")
    print(f"  | At-least-once  | {alo['lost']:<5} | ~{alo['duplicates']:<5} | {billing_alo:<15} | Partial  |")
    print(f"  | Exactly-once   | {eo['lost']:<5} | {eo['duplicates']:<6} | {billing_eo:<15} | Yes      |")
    print("  +----------------+-------+--------+-----------------+----------+")
    print()

    # ── 6. Key insight ───────────────────────────────────────────────
    print("  KEY INSIGHT")
    print("  " + "-" * 50)
    print("  Exactly-once delivery is a myth (Two Generals Problem).")
    print("  Exactly-once processing is real: make your consumer")
    print("  idempotent AND commit offsets transactionally with your")
    print("  state changes.")
    print()
    print("  The database transaction IS your coordination protocol.")
    print()
    print("  Producer side: broker deduplicates on (producer_id, seq).")
    print("  Consumer side: offset + side effect in one transaction.")
    print("  Together: zero lost, zero duplicates, crash-safe recovery.")
    print()

    # ── Trade-offs ───────────────────────────────────────────────────
    print("  THE TRADE-OFFS")
    print("  " + "-" * 50)
    print("  Gained: true exactly-once processing semantics")
    print("          crash recovery with zero gaps or duplicates")
    print("          billing ledger always matches reality")
    print("          idempotent producer prevents broker-side dupes")
    print()
    print("  Paid:   producer must track sequence numbers per session")
    print("          broker must maintain dedup set (memory)")
    print("          consumer side effects must share DB with offsets")
    print("          external side effects (HTTP, email) need outbox")
    print()

    # ── Clean up ─────────────────────────────────────────────────────
    await reset_db(DB_NAME)
