"""Ch09: Saga Pattern — distributed transactions via compensation.

Benchmark: run 1000 orders through both choreography and orchestration sagas,
each with 5% failure rate per service. Compare success rates, compensation
outcomes, and orphaned state.
"""

from __future__ import annotations

import statistics
import time

from fooddash.db import reset_db
from fooddash.domain import fake_order
from fooddash.metrics import BenchmarkResult

from .choreography import ChoreographySaga, ChoreographyResult
from .orchestrator import SagaOrchestrator, OrchestratorResult, SagaState
from .services import InventoryService, PaymentService, DriverService

NUM_ORDERS = 1000
NUM_RUNS = 3
DB_NAME = "ch09.db"
FAILURE_RATE = 0.05


async def run_choreography(seed_offset: int) -> dict:
    """Run all orders through the choreography saga."""
    inventory = InventoryService(failure_rate=FAILURE_RATE, seed=42 + seed_offset)
    payment = PaymentService(failure_rate=FAILURE_RATE, seed=43 + seed_offset)
    driver = DriverService(failure_rate=FAILURE_RATE, seed=44 + seed_offset)
    saga = ChoreographySaga(inventory, payment, driver)

    results: list[ChoreographyResult] = []
    latencies: list[float] = []

    t_start = time.monotonic()
    for _ in range(NUM_ORDERS):
        order = fake_order()
        t0 = time.monotonic()
        result = await saga.execute(order)
        latencies.append((time.monotonic() - t0) * 1000)
        results.append(result)
    elapsed = time.monotonic() - t_start

    succeeded = sum(1 for r in results if r.success)
    failed = sum(1 for r in results if not r.success)
    total_compensations_needed = sum(r.compensations_needed for r in results)
    total_compensations_succeeded = sum(r.compensations_succeeded for r in results)
    total_compensations_failed = sum(r.compensations_failed for r in results)

    # Orphaned states: orders where compensation was needed but failed
    orphaned = sum(1 for r in results if not r.success and r.compensations_failed > 0)

    # Find example results for display
    example_success = next((r for r in results if r.success), None)
    example_failure = next((r for r in results if not r.success and r.compensations_needed > 0), None)

    return {
        "approach": "Choreography",
        "total": NUM_ORDERS,
        "succeeded": succeeded,
        "failed": failed,
        "success_rate": succeeded / NUM_ORDERS,
        "compensations_needed": total_compensations_needed,
        "compensations_succeeded": total_compensations_succeeded,
        "compensations_failed": total_compensations_failed,
        "compensation_success_rate": (
            total_compensations_succeeded / total_compensations_needed
            if total_compensations_needed > 0 else 1.0
        ),
        "orphaned_states": orphaned,
        "latency_p50_ms": statistics.median(latencies),
        "latency_p95_ms": sorted(latencies)[int(len(latencies) * 0.95)],
        "latency_p99_ms": sorted(latencies)[int(len(latencies) * 0.99)],
        "throughput": NUM_ORDERS / elapsed,
        "elapsed_s": elapsed,
        "example_success": example_success,
        "example_failure": example_failure,
    }


async def run_orchestration(seed_offset: int) -> dict:
    """Run all orders through the orchestration saga."""
    await reset_db(DB_NAME)
    inventory = InventoryService(failure_rate=FAILURE_RATE, seed=42 + seed_offset)
    payment = PaymentService(failure_rate=FAILURE_RATE, seed=43 + seed_offset)
    driver = DriverService(failure_rate=FAILURE_RATE, seed=44 + seed_offset)

    orch = SagaOrchestrator(DB_NAME, inventory, payment, driver)
    await orch.init()

    results: list[OrchestratorResult] = []
    latencies: list[float] = []

    t_start = time.monotonic()
    for _ in range(NUM_ORDERS):
        order = fake_order()
        result = await orch.execute(order)
        latencies.append(result.duration_ms)
        results.append(result)
    elapsed = time.monotonic() - t_start

    await orch.close()

    succeeded = sum(1 for r in results if r.success)
    failed = sum(1 for r in results if not r.success)
    total_compensations_needed = sum(r.compensations_needed for r in results)
    total_compensations_succeeded = sum(r.compensations_succeeded for r in results)
    total_compensations_failed = sum(r.compensations_failed for r in results)
    orphaned = sum(1 for r in results if not r.success and r.compensations_failed > 0)

    # Count final states
    state_counts: dict[str, int] = {}
    for r in results:
        s = r.final_state.value
        state_counts[s] = state_counts.get(s, 0) + 1

    example_success = next((r for r in results if r.success), None)
    example_failure = next((r for r in results if not r.success and r.compensations_needed > 0), None)

    return {
        "approach": "Orchestration",
        "total": NUM_ORDERS,
        "succeeded": succeeded,
        "failed": failed,
        "success_rate": succeeded / NUM_ORDERS,
        "compensations_needed": total_compensations_needed,
        "compensations_succeeded": total_compensations_succeeded,
        "compensations_failed": total_compensations_failed,
        "compensation_success_rate": (
            total_compensations_succeeded / total_compensations_needed
            if total_compensations_needed > 0 else 1.0
        ),
        "orphaned_states": orphaned,
        "state_counts": state_counts,
        "latency_p50_ms": statistics.median(latencies),
        "latency_p95_ms": sorted(latencies)[int(len(latencies) * 0.95)],
        "latency_p99_ms": sorted(latencies)[int(len(latencies) * 0.99)],
        "throughput": NUM_ORDERS / elapsed,
        "elapsed_s": elapsed,
        "example_success": example_success,
        "example_failure": example_failure,
    }


def _print_example_choreography(label: str, result: ChoreographyResult | None) -> None:
    if result is None:
        print(f"    ({label}: no example available)")
        return
    print(f"    {label} (order {result.order_id}):")
    for ev in result.events:
        marker = "+" if "RESERVED" in ev.event_type.value or "CHARGED" in ev.event_type.value or "ASSIGNED" in ev.event_type.value else "-" if "FAILED" in ev.event_type.value or "RELEASED" in ev.event_type.value or "REFUNDED" in ev.event_type.value or "UNASSIGNED" in ev.event_type.value else " "
        print(f"      [{marker}] {ev.event_type.value:<25} {ev.detail}")


def _print_example_orchestration(label: str, result: OrchestratorResult | None) -> None:
    if result is None:
        print(f"    ({label}: no example available)")
        return
    print(f"    {label} (order {result.order_id}, saga {result.saga_id}):")
    for step in result.steps:
        marker = "+" if step.state in ("INVENTORY_RESERVED", "PAYMENT_CHARGED", "DRIVER_ASSIGNED", "COMPLETED") else "-" if step.state in ("COMPENSATING", "FAILED") else "~" if step.state == "COMPENSATED" else " "
        err = f"  ERR: {step.error}" if step.error else ""
        print(f"      [{marker}] {step.step:<25} -> {step.state:<20} {step.detail}{err}")


async def main() -> None:
    print()
    print("+" + "=" * 62 + "+")
    print("|  Chapter 09: Saga Pattern                                    |")
    print("+" + "=" * 62 + "+")
    print("""
  THE SCENE
  ---------
  An order spans multiple services. Inventory is reserved, payment
  is charged, a driver is assigned. If payment fails after inventory
  is reserved, you must compensate -- release the inventory. This
  is a distributed transaction without 2PC.

  Two approaches:
    Choreography: each service reacts to events autonomously.
                  No coordinator. Decentralized but hard to track.
    Orchestration: a central coordinator drives each step and
                  tracks state in a database. Easy to reason about
                  but the coordinator is a bottleneck/SPOF.

  Both use compensating actions (not rollbacks!) on failure.
  A refund is a new forward transaction, not an undo.
""")

    print(f"  Running {NUM_RUNS} benchmark runs, {NUM_ORDERS} orders each,")
    print(f"  {FAILURE_RATE:.0%} failure rate per service...")
    print()

    # -- Run benchmarks -------------------------------------------------------
    all_choreo: list[dict] = []
    all_orch: list[dict] = []

    for run_idx in range(NUM_RUNS):
        choreo = await run_choreography(seed_offset=run_idx * 100)
        orch = await run_orchestration(seed_offset=run_idx * 100)
        all_choreo.append(choreo)
        all_orch.append(orch)
        print(f"  Run {run_idx + 1}: Choreo {choreo['success_rate']:.1%} success, "
              f"Orch {orch['success_rate']:.1%} success, "
              f"orphaned: {choreo['orphaned_states']}/{orch['orphaned_states']}")

    # Average results
    def _avg(runs: list[dict], key: str) -> float:
        return sum(r[key] for r in runs) / len(runs)

    choreo_avg = all_choreo[-1]
    orch_avg = all_orch[-1]

    # -- Print benchmark results ----------------------------------------------
    print()
    print(f"{'=' * 64}")
    print(f"  Ch09: Saga Pattern — Choreography")
    print(f"{'=' * 64}")
    print(f"  Orders processed:       {choreo_avg['total']:,}")
    print(f"  Succeeded:              {choreo_avg['succeeded']:,} ({choreo_avg['success_rate']:.1%})")
    print(f"  Failed:                 {choreo_avg['failed']:,}")
    print(f"  Compensations needed:   {choreo_avg['compensations_needed']}")
    print(f"  Compensations OK:       {choreo_avg['compensations_succeeded']}")
    print(f"  Compensations failed:   {choreo_avg['compensations_failed']}")
    print(f"  Compensation success:   {choreo_avg['compensation_success_rate']:.1%}")
    print(f"  Orphaned states:        {choreo_avg['orphaned_states']}")
    print(f"  Latency p50:            {choreo_avg['latency_p50_ms']:.3f} ms")
    print(f"  Latency p95:            {choreo_avg['latency_p95_ms']:.3f} ms")
    print(f"  Latency p99:            {choreo_avg['latency_p99_ms']:.3f} ms")
    print(f"  Throughput:             {choreo_avg['throughput']:.0f} orders/sec")
    print(f"{'=' * 64}")

    print()
    print(f"{'=' * 64}")
    print(f"  Ch09: Saga Pattern — Orchestration")
    print(f"{'=' * 64}")
    print(f"  Orders processed:       {orch_avg['total']:,}")
    print(f"  Succeeded:              {orch_avg['succeeded']:,} ({orch_avg['success_rate']:.1%})")
    print(f"  Failed:                 {orch_avg['failed']:,}")
    print(f"  Compensations needed:   {orch_avg['compensations_needed']}")
    print(f"  Compensations OK:       {orch_avg['compensations_succeeded']}")
    print(f"  Compensations failed:   {orch_avg['compensations_failed']}")
    print(f"  Compensation success:   {orch_avg['compensation_success_rate']:.1%}")
    print(f"  Orphaned states:        {orch_avg['orphaned_states']}")
    print(f"  Latency p50:            {orch_avg['latency_p50_ms']:.3f} ms")
    print(f"  Latency p95:            {orch_avg['latency_p95_ms']:.3f} ms")
    print(f"  Latency p99:            {orch_avg['latency_p99_ms']:.3f} ms")
    print(f"  Throughput:             {orch_avg['throughput']:.0f} orders/sec")
    if "state_counts" in orch_avg:
        print(f"  Final state breakdown:")
        for st, ct in sorted(orch_avg["state_counts"].items()):
            print(f"    {st:<20} {ct:>5}")
    print(f"{'=' * 64}")

    # -- Step-by-step examples ------------------------------------------------
    print()
    print("  STEP-BY-STEP SAGA EXECUTION")
    print("  " + "-" * 50)

    print()
    print("  Choreography:")
    _print_example_choreography("Successful order", choreo_avg.get("example_success"))
    print()
    _print_example_choreography("Failed order (with compensation)", choreo_avg.get("example_failure"))

    print()
    print("  Orchestration:")
    _print_example_orchestration("Successful order", orch_avg.get("example_success"))
    print()
    _print_example_orchestration("Failed order (with compensation)", orch_avg.get("example_failure"))

    # -- What the numbers tell us ---------------------------------------------
    print()
    print("  WHAT THE NUMBERS TELL US")
    print("  " + "-" * 40)
    print("  With 5% failure per service and 3 steps, ~14% of orders fail.")
    print("  That's expected: P(all succeed) = 0.95^3 ~ 0.857.")
    print()
    print("  Both approaches achieve the same success rate — the difference")
    print("  is in observability and control flow:")
    print("    - Choreography: no single place to query saga state.")
    print("      You'd need to correlate events across services.")
    print("    - Orchestration: SELECT * FROM saga_state WHERE order_id = ?")
    print("      gives you the full history in one row.")
    print()
    print("  Compensation success rate should be ~100% — compensating")
    print("  actions (release, refund) don't use failure injection.")
    print("  In production, compensation CAN fail. You'd need:")
    print("    - Retry with backoff (we do 3 retries)")
    print("    - Dead letter queue for permanently failed compensations")
    print("    - Manual intervention dashboard")

    # -- Comparison table -----------------------------------------------------
    print()
    print("  Across all chapters:")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Pattern         | Consist| p50 Lat  | Key characteristic      |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  | Ch01 Naive      | ~95%   | ~0ms     | Fast but lossy          |")
    print("  | Ch02 Outbox     | 100%*  | N/A      | Write-side only         |")
    print("  | Ch03 Poll 50ms  | 100%   | ~250ms   | Reliable but laggy      |")
    print("  | Ch04 CDC        | 100%   | ~15ms    | Low latency, DB tied    |")
    print("  | Ch05 Event Src  | 100%   | ~0.3ms   | Events ARE the truth    |")
    print("  | Ch06 CQRS       | 100%   | <1ms     | Separate read/write     |")
    print("  | Ch07 Mat. Views | 100%   | <0.1ms   | Multiple read models    |")
    print("  | Ch08 Idempotent | 100%   | ~0.1ms   | Safe duplicate handling |")
    orch_p50 = orch_avg['latency_p50_ms']
    print(f"  | Ch09 Saga       | ~{choreo_avg['success_rate']:.0%}  "
          f"| {orch_p50:>5.1f}ms | Distributed txn w/comp  |")
    print("  +-----------------+--------+----------+-------------------------+")
    print("  * write-side only")

    # -- Trade-offs -----------------------------------------------------------
    print()
    print("  THE TRADE-OFFS")
    print("  " + "-" * 40)
    print("  Gained: distributed transactions without 2PC")
    print("          each service owns its own data and transactions")
    print("          eventual consistency via compensating actions")
    print("          works across service boundaries and databases")
    print()
    print("  Paid:   eventual consistency (not immediate)")
    print("          compensation != rollback (refund is a new txn)")
    print("          what if compensation fails? need retry + dead letter")
    print("          choreography is hard to debug; orchestration is SPOF")
    print("          more code: every action needs a compensating action")

    # -- Bridge ---------------------------------------------------------------
    print()
    print("  BRIDGE TO NEXT CHAPTER")
    print("  " + "-" * 40)
    print("  We can now coordinate multi-service transactions with sagas.")
    print("  But each service still processes commands one at a time.")
    print("  What happens when we need to update a read model, send a")
    print("  notification, AND update analytics — all from one event?")
    print()
    print("  We need to fan out a single event to multiple consumers,")
    print("  each processing it independently. And if one consumer is")
    print("  slow, it shouldn't block the others.")
    print()
    print("  -> Chapter 10: Event-Driven Architecture")
    print()

    from .recovery import run_recovery_demo
    await run_recovery_demo()
