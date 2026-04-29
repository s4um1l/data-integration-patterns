"""Start saga workflow executions and report results.

Launches N order saga workflows against Temporal, waits for all to complete,
and prints a summary comparing results to Ch09's in-memory approach.
"""

from __future__ import annotations

import argparse
import asyncio
import time
import uuid

from temporalio.client import Client

from .workflows import OrderSagaWorkflow

TASK_QUEUE = "fooddash-orders"
TEMPORAL_ADDRESS = "localhost:7233"


async def run_orders(count: int) -> None:
    """Start N order workflows and collect results."""
    print(f"\n{'='*60}")
    print(f"  FoodDash Order Saga - Temporal Production Demo")
    print(f"  Starting {count} order workflows ...")
    print(f"{'='*60}\n")

    client = await Client.connect(TEMPORAL_ADDRESS)

    t0 = time.monotonic()

    # Start all workflows
    handles = []
    for i in range(count):
        order_id = f"order-{uuid.uuid4().hex[:8]}"
        handle = await client.start_workflow(
            OrderSagaWorkflow.run,
            order_id,
            id=f"saga-{order_id}",
            task_queue=TASK_QUEUE,
        )
        handles.append(handle)

    # Wait for all to complete
    results = []
    for handle in handles:
        try:
            result = await handle.result()
            results.append(result)
        except Exception as exc:
            results.append({"status": "failed", "error": str(exc)})

    elapsed = (time.monotonic() - t0) * 1000

    # Tally outcomes
    completed = sum(1 for r in results if r.get("status") == "completed")
    compensated = sum(1 for r in results if r.get("status") == "compensated")
    failed = sum(1 for r in results if r.get("status") == "failed")

    print(f"\n{'='*60}")
    print(f"  Results ({elapsed:.0f} ms)")
    print(f"{'='*60}")
    print(f"  Total orders:  {count}")
    print(f"  Completed:     {completed}")
    print(f"  Compensated:   {compensated}")
    print(f"  Failed:        {failed}")
    print(f"{'='*60}")

    # Print comparison to Ch09
    print(f"\n{'='*60}")
    print(f"  Ch09 (In-memory) vs Production (Temporal)")
    print(f"{'='*60}")
    rows = [
        ("State persistence", "SQLite", "Temporal server"),
        ("Retry logic", "Manual", "Automatic (configurable)"),
        ("Compensation", "Manual chain", "try/except in workflow"),
        ("Visibility", "saga_state table", "Temporal UI (web)"),
        ("Durability", "Process-local", "Survives restarts"),
        ("Scaling", "Single process", "Multiple workers"),
    ]
    print(f"  {'Aspect':<22} {'Ch09':<22} {'Temporal':<22}")
    print(f"  {'-'*22} {'-'*22} {'-'*22}")
    for aspect, ch09, temporal in rows:
        print(f"  {aspect:<22} {ch09:<22} {temporal:<22}")
    print()

    print("  Visit http://localhost:8233 to see the Temporal UI")
    print(f"{'='*60}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run FoodDash order sagas via Temporal")
    parser.add_argument(
        "--count", type=int, default=100, help="Number of orders to process (default: 100)"
    )
    args = parser.parse_args()
    asyncio.run(run_orders(args.count))


if __name__ == "__main__":
    main()
