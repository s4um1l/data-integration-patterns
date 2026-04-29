"""Temporal workflow implementing the FoodDash order saga.

Same 3 steps as Ch09: reserve inventory -> charge payment -> assign driver.
But Temporal handles: durability, retry, compensation, visibility.

Write your workflow as if it can't fail. Temporal makes it durable.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from .activities import (
        assign_driver,
        charge_payment,
        release_inventory,
        refund_payment,
        reserve_inventory,
        unassign_driver,
    )

# Shared activity options
_ACTIVITY_OPTIONS = {
    "start_to_close_timeout": timedelta(seconds=10),
    "retry_policy": RetryPolicy(maximum_attempts=3),
}


@workflow.defn
class OrderSagaWorkflow:
    """Orchestrates the FoodDash order saga using Temporal activities.

    Steps:
      1. Reserve inventory
      2. Charge payment
      3. Assign driver

    On any step failure (after retries exhausted), compensate in reverse order.
    """

    @workflow.run
    async def run(self, order_id: str) -> dict:
        """Execute the saga for a single order.

        Returns a dict with outcome details:
          - status: "completed" | "compensated" | "failed"
          - steps_completed: list of completed step names
          - error: error message if failed
        """
        compensations: list[str] = []  # track what needs compensating
        steps_completed: list[str] = []

        # Step 1: Reserve inventory
        try:
            sku = await workflow.execute_activity(
                reserve_inventory, order_id, **_ACTIVITY_OPTIONS
            )
            steps_completed.append(f"reserve_inventory ({sku})")
            compensations.append("inventory")
        except Exception as exc:
            # Nothing to compensate yet
            return {
                "status": "failed",
                "order_id": order_id,
                "steps_completed": steps_completed,
                "error": f"reserve_inventory failed: {exc}",
            }

        # Step 2: Charge payment
        try:
            txn = await workflow.execute_activity(
                charge_payment, order_id, **_ACTIVITY_OPTIONS
            )
            steps_completed.append(f"charge_payment ({txn})")
            compensations.append("payment")
        except Exception as exc:
            # Compensate: release inventory
            workflow.logger.info("Compensating: releasing inventory for %s", order_id)
            await workflow.execute_activity(
                release_inventory, order_id, **_ACTIVITY_OPTIONS
            )
            return {
                "status": "compensated",
                "order_id": order_id,
                "steps_completed": steps_completed,
                "error": f"charge_payment failed: {exc}",
                "compensations": ["release_inventory"],
            }

        # Step 3: Assign driver
        try:
            driver = await workflow.execute_activity(
                assign_driver, order_id, **_ACTIVITY_OPTIONS
            )
            steps_completed.append(f"assign_driver ({driver})")
        except Exception as exc:
            # Compensate in reverse: refund payment, then release inventory
            workflow.logger.info("Compensating: refund + release for %s", order_id)
            await workflow.execute_activity(
                refund_payment, order_id, **_ACTIVITY_OPTIONS
            )
            await workflow.execute_activity(
                release_inventory, order_id, **_ACTIVITY_OPTIONS
            )
            return {
                "status": "compensated",
                "order_id": order_id,
                "steps_completed": steps_completed,
                "error": f"assign_driver failed: {exc}",
                "compensations": ["refund_payment", "release_inventory"],
            }

        # All steps succeeded
        return {
            "status": "completed",
            "order_id": order_id,
            "steps_completed": steps_completed,
        }
