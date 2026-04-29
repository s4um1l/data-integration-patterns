"""Dead letter queue hardening demo — poison message scenario.

THE SCENE: A partner restaurant's POS system starts sending malformed
order events -- missing fields, wrong types, negative prices.  Your
consumer crashes on the first bad message and stops processing ALL
events.  50,000 valid orders are stuck behind one poison message.

This demo shows how a dead letter queue turns a system-stopping failure
into an operational task.
"""

from __future__ import annotations

import asyncio
import json
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import DomainEvent, EventType

from .dlq import DLQ_SCHEMA, DeadLetterQueue, DLQConsumer
from .poison_messages import (
    generate_mixed_stream,
    missing_field_event,
    wrong_type_event,
    negative_price_event,
    unknown_event_type,
    oversized_payload,
)


DB_NAME = "hardening_dlq.db"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _box(title: str) -> str:
    inner = f"  {title}  "
    line = "+" + "=" * len(inner) + "+"
    return f"\n{line}\n|{inner}|\n{line}"


def _strict_validate(event: DomainEvent) -> None:
    """Strict validation — raises on any malformed event."""
    # 1. Event type must be a valid enum member
    if not isinstance(event.event_type, EventType):
        raise ValueError(f"unknown event type: {event.event_type!r}")

    payload = event.payload

    # 2. Required field
    if "order_id" not in payload:
        raise KeyError("required field 'order_id' is missing from payload")

    # 3. Type check
    total = payload.get("total_cents", 0)
    if not isinstance(total, (int, float)):
        raise TypeError(
            f"total_cents must be numeric, got {type(total).__name__}: "
            f"{total!r} (not_a_number)"
        )

    # 4. Business rule
    if isinstance(total, (int, float)) and total < 0:
        raise ValueError(
            f"total_cents must be positive, got {total} (negative price)"
        )

    # 5. Size guard
    payload_size = len(json.dumps(payload))
    if payload_size > 100_000:
        raise ValueError(
            f"payload too large: {payload_size} bytes (oversized, max 100KB)"
        )


async def _strict_handler(event: DomainEvent) -> None:
    """Async handler that validates then 'processes' the event."""
    _strict_validate(event)
    # Processing would go here (billing, inventory, etc.)


# ---------------------------------------------------------------------------
# Scenario 1: Without DLQ — consumer crashes on first poison message
# ---------------------------------------------------------------------------

async def scenario_without_dlq(stream: list[DomainEvent]) -> int:
    print(_box("Scenario 1: WITHOUT Dead Letter Queue"))
    print()
    print("  Processing 110 events (100 valid + 10 poison) through a strict consumer.")
    print("  The consumer has NO error handling — it crashes on the first bad message.\n")

    processed = 0
    crashed_at = -1

    for i, event in enumerate(stream):
        try:
            _strict_validate(event)
            processed += 1
        except Exception as exc:
            crashed_at = i
            print(f"  CRASH at event #{i + 1}: {type(exc).__name__}: {exc}")
            print(f"  Consumer stopped. No more events will be processed.\n")
            break

    stuck = len(stream) - crashed_at - 1 if crashed_at >= 0 else 0
    print(f"  Events processed before crash:  {processed}")
    print(f"  Events stuck behind poison msg: {stuck}")
    print(f"  Total events in stream:         {len(stream)}")
    print(f"\n  --> One bad message blocked {stuck} events from processing.")
    print(f"      In production, that's {stuck} orders not reaching the kitchen.")
    return stuck


# ---------------------------------------------------------------------------
# Scenario 2: With DLQ — consumer keeps running
# ---------------------------------------------------------------------------

async def scenario_with_dlq(stream: list[DomainEvent]) -> DLQConsumer:
    print(_box("Scenario 2: WITH Dead Letter Queue (max_retries=3)"))
    print()
    print("  Same 110 events, same strict validation.")
    print("  DLQConsumer retries failed events 3 times, then routes to DLQ.\n")

    conn = await get_connection(DB_NAME)
    await init_schema(conn, DLQ_SCHEMA)

    dlq = DeadLetterQueue(conn)
    consumer = DLQConsumer(
        handler=_strict_handler,
        dlq=dlq,
        max_retries=3,
        base_backoff=0.001,  # fast backoff for demo
    )

    for event in stream:
        await consumer.process(event)

    print(f"  Events processed successfully:  {consumer.stats.events_processed}")
    print(f"  Events retried (total retries): {consumer.stats.events_retried}")
    print(f"  Events routed to DLQ:           {consumer.stats.events_dlq_routed}")
    print(f"  Total events in stream:         {len(stream)}")
    print(f"\n  --> Consumer processed ALL {consumer.stats.events_processed} valid events.")
    print(f"      {consumer.stats.events_dlq_routed} poison messages quarantined, not lost.")

    await conn.close()
    return consumer


# ---------------------------------------------------------------------------
# Scenario 3: DLQ inspection
# ---------------------------------------------------------------------------

async def scenario_inspect_dlq() -> None:
    print(_box("Scenario 3: DLQ Inspection"))
    print()
    print("  Examining quarantined events by error category:\n")

    conn = await get_connection(DB_NAME)
    dlq = DeadLetterQueue(conn)

    stats = await dlq.stats()

    # By error type
    print("  Error Category    | Count")
    print("  " + "-" * 34)
    for error_type, count in sorted(stats["by_error_type"].items()):
        print(f"  {error_type:<18} | {count}")

    print()

    # Show a sample entry
    pending = await dlq.get_pending()
    if pending:
        sample = pending[0]
        print(f"  Sample DLQ entry (id={sample.id}):")
        print(f"    event_id:      {sample.event_id}")
        print(f"    event_type:    {sample.event_type}")
        print(f"    aggregate_id:  {sample.aggregate_id}")
        print(f"    error_type:    {sample.error_type}")
        print(f"    error_message: {sample.error_message[:80]}...")
        print(f"    status:        {sample.status}")

    print(f"\n  --> Each poison message is preserved with full context.")
    print(f"      Engineers can inspect, fix, and replay without data loss.")

    await conn.close()


# ---------------------------------------------------------------------------
# Scenario 4: Fix and replay
# ---------------------------------------------------------------------------

async def scenario_fix_and_replay() -> int:
    print(_box("Scenario 4: Fix and Replay"))
    print()
    print('  Taking a "missing_field" DLQ entry, fixing it, and replaying.\n')

    conn = await get_connection(DB_NAME)
    dlq = DeadLetterQueue(conn)

    # Find a missing_field entry
    missing = await dlq.get_by_error_type("missing_field")
    replayed = 0

    if missing:
        entry = missing[0]
        print(f"  DLQ entry id={entry.id}:")
        print(f"    error: {entry.error_message}")
        print(f"    payload keys: {list(entry.payload.keys())}")
        print()

        # "Fix" the event — add the missing order_id
        event = await dlq.retry_one(entry.id)
        event.payload["order_id"] = event.aggregate_id
        print(f"    FIX: added order_id = '{event.aggregate_id}'")

        # Replay through the handler
        try:
            await _strict_handler(event)
            print(f"    REPLAY: success! Event processed normally.")
            replayed = 1
        except Exception as exc:
            print(f"    REPLAY: still failed — {exc}")
    else:
        print("  No missing_field entries found in DLQ.")

    print(f"\n  --> {replayed} event fixed and replayed successfully.")
    print(f"      In production, this could be automated for known fix patterns.")

    await conn.close()
    return replayed


# ---------------------------------------------------------------------------
# Stats table
# ---------------------------------------------------------------------------

async def print_stats_table(consumer: DLQConsumer) -> None:
    print(_box("Stats Summary"))
    print()

    conn = await get_connection(DB_NAME)
    dlq = DeadLetterQueue(conn)
    stats = await dlq.stats()

    # Overall stats
    header = (
        f"  {'Metric':<30} | {'Value':>8}"
    )
    sep = "  " + "-" * 43
    print(header)
    print(sep)
    print(f"  {'events_processed':<30} | {consumer.stats.events_processed:>8}")
    print(f"  {'events_retried (total)':<30} | {consumer.stats.events_retried:>8}")
    print(f"  {'events_dlq_routed':<30} | {consumer.stats.events_dlq_routed:>8}")
    # Count retried status entries
    replayed = stats["by_status"].get("retried", 0)
    print(f"  {'events_replayed':<30} | {replayed:>8}")

    print()
    print("  DLQ breakdown by error category:")
    print(sep)
    for error_type, count in sorted(stats["by_error_type"].items()):
        print(f"  {error_type:<30} | {count:>8}")

    print()
    print("  DLQ breakdown by status:")
    print(sep)
    for status, count in sorted(stats["by_status"].items()):
        print(f"  {status:<30} | {count:>8}")

    await conn.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    print(_box("DEAD LETTER QUEUE HARDENING DEMO"))
    print()
    print("  THE SCENE: A partner restaurant's POS system starts sending")
    print("  malformed order events -- missing fields, wrong types, negative")
    print("  prices.  Your consumer crashes on the first bad message and stops")
    print("  processing ALL events.  50,000 valid orders are stuck behind one")
    print("  poison message.")
    print()
    print("  Let's see how a dead letter queue fixes this.\n")

    # Clean slate
    await reset_db(DB_NAME)

    # Generate a mixed stream: 100 valid + 10 poison
    stream = generate_mixed_stream(valid_count=100, poison_count=10, seed=42)

    # Scenario 1: crash without DLQ
    await scenario_without_dlq(stream)

    # Scenario 2: survive with DLQ
    consumer = await scenario_with_dlq(stream)

    # Scenario 3: inspect quarantined events
    await scenario_inspect_dlq()

    # Scenario 4: fix and replay
    await scenario_fix_and_replay()

    # Stats table
    await print_stats_table(consumer)

    # Key insight
    print(_box("KEY INSIGHT"))
    print()
    print("  A DLQ turns a system-stopping failure into an operational task.")
    print("  The consumer keeps processing valid events while bad ones are")
    print("  quarantined for inspection.  No data is lost.  No orders are")
    print("  stuck.  Engineers get full error context for debugging.")
    print()
    print("  Without DLQ:  1 poison message  -->  entire pipeline stops")
    print("  With DLQ:     1 poison message  -->  quarantined, pipeline continues")
    print()
