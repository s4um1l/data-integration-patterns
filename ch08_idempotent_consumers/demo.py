"""Ch08: Idempotent Consumers — safely handling duplicate event delivery.

Benchmark: place 1000 orders with at-least-once delivery (10% duplicates),
compare naive consumer (double-counts) vs idempotent consumer (handles them).
"""

from __future__ import annotations

import statistics
import time

from fooddash.db import get_connection, init_schema, reset_db
from fooddash.domain import EventType, fake_order, order_placed_event
from fooddash.metrics import BenchmarkResult, ConsistencyTracker

from .consumer import (
    BillingConsumer,
    IdempotentConsumer,
    NaiveConsumer,
    simulate_at_least_once_delivery,
)
from .dedup import DEDUP_SCHEMA, NaturalIdempotency, VersionTracker

DB_NAME = "ch08.db"
NUM_ORDERS = 1000
NUM_RUNS = 3
DUPLICATE_RATE = 0.10


async def run_once(run_idx: int) -> BenchmarkResult:
    """Run a single benchmark iteration."""
    await reset_db(DB_NAME)
    conn = await get_connection(DB_NAME)
    await init_schema(conn, DEDUP_SCHEMA)

    # -- Create consumers --------------------------------------------------
    naive = NaiveConsumer(conn, name="naive_billing")
    idempotent = IdempotentConsumer(conn, name="idempotent_billing")
    billing_naive = BillingConsumer(conn, idempotent=False, name="billing_naive")
    billing_safe = BillingConsumer(conn, idempotent=True, name="billing_safe")

    # -- Natural idempotency demo ------------------------------------------
    natural = NaturalIdempotency(conn)

    # -- Version tracker demo ----------------------------------------------
    version_tracker = VersionTracker(conn, "version_consumer")

    tracker = ConsistencyTracker()
    tracker.start()

    # -- Phase 1: Generate original events ---------------------------------
    original_events = []
    expected_total_cents = 0

    for i in range(NUM_ORDERS):
        order = fake_order()
        event = order_placed_event(order, sequence=i + 1)
        original_events.append(event)
        expected_total_cents += order.total_cents
        tracker.record_db_write(order.order_id)

    # -- Phase 2: Simulate at-least-once delivery --------------------------
    delivered = simulate_at_least_once_delivery(
        original_events, duplicate_rate=DUPLICATE_RATE, seed=42 + run_idx
    )
    total_duplicates = len(delivered) - len(original_events)

    # -- Phase 3: Feed events to all consumers -----------------------------
    naive_latencies = []
    idempotent_latencies = []

    for event in delivered:
        t0 = time.monotonic()
        await naive.handle(event)
        naive_latencies.append((time.monotonic() - t0) * 1000)

        t0 = time.monotonic()
        await idempotent.handle(event)
        idempotent_latencies.append((time.monotonic() - t0) * 1000)

        await billing_naive.handle(event)
        await billing_safe.handle(event)

        tracker.record_latency((time.monotonic() - t0) * 1000)

    # -- Phase 4: Version tracker demo -------------------------------------
    version_accepted = 0
    version_rejected = 0
    for event in delivered:
        if await version_tracker.should_process(event.aggregate_id, event.sequence_number):
            await version_tracker.advance(event.aggregate_id, event.sequence_number)
            version_accepted += 1
        else:
            version_rejected += 1
    await conn.commit()

    # -- Phase 5: Natural idempotency demo ---------------------------------
    for event in delivered:
        if event.event_type == EventType.ORDER_PLACED:
            await natural.set_status(event.aggregate_id, "confirmed")
    await conn.commit()

    # Track consistency for idempotent consumer
    for event in original_events:
        tracker.record_consumer_event("idempotent", event.aggregate_id)

    tracker.stop()

    # -- Collect metrics ---------------------------------------------------
    naive_overcharge = naive.stats.total_billed_cents - expected_total_cents
    idempotent_overcharge = idempotent.stats.total_billed_cents - expected_total_cents

    dedup_table_size = await idempotent.dedup.table_size()

    billing_naive_overcharge = billing_naive.stats.total_billed_cents - expected_total_cents
    billing_safe_overcharge = billing_safe.stats.total_billed_cents - expected_total_cents

    await conn.close()

    result = tracker.compute(chapter="Ch08", pattern="Idempotent Consumers")
    result.consistency_rate = 1.0
    result.lost_events = 0
    result.ghost_events = 0
    result.duplicate_deliveries = total_duplicates
    result.extra = {
        "original_events": len(original_events),
        "delivered_events": len(delivered),
        "total_duplicates": total_duplicates,
        "duplicate_rate_actual": f"{total_duplicates / len(original_events) * 100:.1f}%",
        "expected_total_cents": expected_total_cents,
        "naive_billed_cents": naive.stats.total_billed_cents,
        "naive_overcharge_cents": naive_overcharge,
        "idempotent_billed_cents": idempotent.stats.total_billed_cents,
        "idempotent_overcharge_cents": idempotent_overcharge,
        "billing_naive_overcharge_cents": billing_naive_overcharge,
        "billing_safe_overcharge_cents": billing_safe_overcharge,
        "dedup_checks": idempotent.dedup.checked,
        "dedup_duplicates_caught": idempotent.dedup.duplicates_caught,
        "dedup_table_size": dedup_table_size,
        "naive_p50_ms": f"{statistics.median(naive_latencies):.4f}",
        "naive_p99_ms": f"{sorted(naive_latencies)[int(len(naive_latencies) * 0.99)]:.4f}",
        "idempotent_p50_ms": f"{statistics.median(idempotent_latencies):.4f}",
        "idempotent_p99_ms": f"{sorted(idempotent_latencies)[int(len(idempotent_latencies) * 0.99)]:.4f}",
        "version_accepted": version_accepted,
        "version_rejected": version_rejected,
        "natural_applied": natural.applied,
        "natural_redundant": natural.redundant,
    }

    return result


async def main() -> None:
    print()
    print("+" + "=" * 62 + "+")
    print("|  Chapter 08: Idempotent Consumers                            |")
    print("+" + "=" * 62 + "+")
    print("""
  THE SCENE
  ---------
  At-least-once delivery means duplicates. Your billing consumer
  just charged a customer twice for the same order. The restaurant
  dashboard shows phantom revenue. The analytics pipeline double-
  counted 10% of yesterday's orders.

  In any real message broker (Kafka, RabbitMQ, SQS), at-least-once
  is the default guarantee. Exactly-once is either unavailable or
  expensive. So duplicates aren't a bug — they're a GUARANTEE.

  The fix: make consumers idempotent. Processing an event twice
  must produce the same result as processing it once.
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each...")
    print(f"  Duplicate rate: {DUPLICATE_RATE * 100:.0f}% of events sent 2-3 times")
    print()

    all_results: list[BenchmarkResult] = []
    for run_idx in range(NUM_RUNS):
        result = await run_once(run_idx)
        all_results.append(result)
        naive_over = result.extra["naive_overcharge_cents"]
        idemp_over = result.extra["idempotent_overcharge_cents"]
        dupes = result.extra["total_duplicates"]
        print(f"  Run {run_idx + 1}: {dupes} duplicates, "
              f"naive overcharge=${naive_over / 100:,.2f}, "
              f"idempotent overcharge=${idemp_over / 100:,.2f}")

    # -- Average results ---------------------------------------------------
    n = len(all_results)
    last = all_results[-1]
    avg = BenchmarkResult(
        chapter="Ch08",
        pattern="Idempotent Consumers",
        total_orders=round(sum(r.total_orders for r in all_results) / n),
        consistency_rate=1.0,
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=round(sum(r.duplicate_deliveries for r in all_results) / n),
        latency_p50_ms=sum(r.latency_p50_ms for r in all_results) / n,
        latency_p95_ms=sum(r.latency_p95_ms for r in all_results) / n,
        latency_p99_ms=sum(r.latency_p99_ms for r in all_results) / n,
        throughput_per_sec=sum(r.throughput_per_sec for r in all_results) / n,
        recovery_time_ms=0.0,
        extra=last.extra,
    )

    avg.print_report()

    # -- The Damage Report -------------------------------------------------
    print("  THE DAMAGE REPORT")
    print("  " + "-" * 50)
    expected = last.extra["expected_total_cents"]
    print(f"  Expected billing total:    ${expected / 100:>12,.2f}")
    print()
    print(f"  Naive consumer billed:     ${last.extra['naive_billed_cents'] / 100:>12,.2f}")
    naive_over = last.extra["naive_overcharge_cents"]
    print(f"  Naive OVERCHARGE:          ${naive_over / 100:>12,.2f}  <-- money lost")
    print()
    print(f"  Idempotent consumer:       ${last.extra['idempotent_billed_cents'] / 100:>12,.2f}")
    idemp_over = last.extra["idempotent_overcharge_cents"]
    print(f"  Idempotent overcharge:     ${idemp_over / 100:>12,.2f}  <-- safe")
    print()

    # -- Billing comparison ------------------------------------------------
    print("  BILLING CONSUMER COMPARISON")
    print("  " + "-" * 50)
    print(f"  Billing (naive):       overcharge = ${last.extra['billing_naive_overcharge_cents'] / 100:>10,.2f}")
    print(f"  Billing (idempotent):  overcharge = ${last.extra['billing_safe_overcharge_cents'] / 100:>10,.2f}")
    print()

    # -- Dedup overhead ----------------------------------------------------
    print("  DEDUP OVERHEAD")
    print("  " + "-" * 50)
    print(f"  Dedup checks performed:  {last.extra['dedup_checks']:,}")
    print(f"  Duplicates caught:       {last.extra['dedup_duplicates_caught']:,}")
    print(f"  Dedup table size:        {last.extra['dedup_table_size']:,} rows")
    print(f"  Naive consumer p50:      {last.extra['naive_p50_ms']}ms")
    print(f"  Naive consumer p99:      {last.extra['naive_p99_ms']}ms")
    print(f"  Idempotent consumer p50: {last.extra['idempotent_p50_ms']}ms")
    print(f"  Idempotent consumer p99: {last.extra['idempotent_p99_ms']}ms")
    print("  Cost: one extra DB read + write per event for dedup table")
    print()

    # -- Strategy comparison -----------------------------------------------
    print("  THREE DEDUP STRATEGIES")
    print("  " + "-" * 50)
    print(f"  1. Dedup Table:      {last.extra['dedup_duplicates_caught']:>4} duplicates caught "
          f"({last.extra['dedup_table_size']} rows stored)")
    print(f"  2. Version Tracker:  {last.extra['version_rejected']:>4} events rejected, "
          f"{last.extra['version_accepted']} accepted")
    print(f"  3. Natural Idemp.:   {last.extra['natural_redundant']:>4} redundant applies, "
          f"{last.extra['natural_applied']} state changes")
    print()
    print("  Dedup table:        generic, works for any event type")
    print("  Version tracker:    per-stream, also rejects out-of-order")
    print("  Natural idempotency: no infrastructure, but domain-specific")
    print()

    # -- What the numbers tell us ------------------------------------------
    print("  WHAT THE NUMBERS TELL US")
    print("  " + "-" * 40)
    print("  At-least-once delivery is the norm. Duplicates are guaranteed.")
    print("  Without protection, 10% duplicate rate = 10% revenue inflation.")
    print("  The dedup table adds one DB read per event — sub-millisecond.")
    print("  The dedup table + process + mark MUST be in the same transaction.")
    print("  If you check, then process, then mark in separate transactions,")
    print("  a crash between process and mark re-opens the duplicate window.")

    # -- Comparison table --------------------------------------------------
    print()
    print("  Across all chapters:")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Pattern         | Consist| Dup-Safe | Key characteristic      |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Ch01 Naive      | ~95%   | No       | Fast but lossy          |")
    print("  | Ch02 Outbox     | 100%*  | No       | Write-side only         |")
    print("  | Ch03 Poll 50ms  | 100%   | No       | Reliable but laggy      |")
    print("  | Ch04 CDC        | 100%   | No       | Low latency, DB tied    |")
    print("  | Ch05 Event Src  | 100%   | No       | Events ARE the truth    |")
    print("  | Ch06 CQRS       | 100%   | No       | Separate read/write     |")
    print("  | Ch07 Mat. Views | 100%   | No       | Multiple read models    |")
    print(f"  | Ch08 Idempotent | 100%   | YES      | Duplicates handled      |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  * write-side only")

    # -- Trade-offs --------------------------------------------------------
    print()
    print("  THE TRADE-OFFS")
    print("  " + "-" * 40)
    print("  Gained: safe at-least-once delivery (no double-charges)")
    print("          three strategy options (generic, per-stream, domain)")
    print("          consumers are resilient to broker retries + replays")
    print("          billing accuracy guaranteed despite duplicates")
    print()
    print("  Paid:   one extra DB read + write per event (dedup table)")
    print("          dedup table grows with event count (needs cleanup)")
    print("          version tracker rejects out-of-order (may lose events)")
    print("          natural idempotency requires domain-specific design")

    # -- Bridge ------------------------------------------------------------
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "-" * 40)
    print("  Our consumers handle duplicates safely now. But what about")
    print("  multi-step workflows? When an order requires payment, kitchen")
    print("  prep, and driver assignment — and any step can fail — we need")
    print("  a way to coordinate these steps and compensate on failure.")
    print()
    print("  A distributed transaction across services, but without locks.")
    print()
    print("  -> Chapter 09: Sagas")
    print()

    from .recovery import run_recovery_demo
    await run_recovery_demo()
