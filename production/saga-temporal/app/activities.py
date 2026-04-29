"""Temporal activities -- the actual service calls.

Same logic as Ch09's services but as Temporal activities.
Each activity simulates a real service call with configurable failure injection.
Compensating activities undo forward actions (e.g., refund undoes charge).
"""

from __future__ import annotations

import asyncio
import random
import uuid

from temporalio import activity

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

FAILURE_RATE: float = 0.05  # 5% default, same as Ch09


def _maybe_fail(operation: str, failure_rate: float = FAILURE_RATE) -> None:
    """Randomly raise to simulate real-world service failures."""
    if random.random() < failure_rate:
        raise RuntimeError(f"{operation} failed (injected failure)")


# ---------------------------------------------------------------------------
# Forward activities
# ---------------------------------------------------------------------------


@activity.defn
async def reserve_inventory(order_id: str) -> str:
    """Reserve inventory for an order. May fail ~5% of the time."""
    activity.logger.info("Reserving inventory for order %s", order_id)
    await asyncio.sleep(0.1)
    _maybe_fail(f"reserve_inventory({order_id})")
    sku = f"sku-{uuid.uuid4().hex[:6]}"
    activity.logger.info("Reserved %s for order %s", sku, order_id)
    return sku


@activity.defn
async def charge_payment(order_id: str) -> str:
    """Charge payment for an order. May fail ~5% of the time."""
    activity.logger.info("Charging payment for order %s", order_id)
    await asyncio.sleep(0.1)
    _maybe_fail(f"charge_payment({order_id})")
    txn = f"txn-{uuid.uuid4().hex[:8]}"
    activity.logger.info("Charged %s for order %s", txn, order_id)
    return txn


@activity.defn
async def assign_driver(order_id: str) -> str:
    """Assign a driver to an order. May fail ~5% of the time."""
    activity.logger.info("Assigning driver for order %s", order_id)
    await asyncio.sleep(0.1)
    _maybe_fail(f"assign_driver({order_id})")
    driver = f"driver-{uuid.uuid4().hex[:6]}"
    activity.logger.info("Assigned %s to order %s", driver, order_id)
    return driver


# ---------------------------------------------------------------------------
# Compensation activities
# ---------------------------------------------------------------------------


@activity.defn
async def release_inventory(order_id: str) -> str:
    """Compensating action: release previously reserved inventory."""
    activity.logger.info("Releasing inventory for order %s (compensation)", order_id)
    await asyncio.sleep(0.1)
    return f"released-{order_id}"


@activity.defn
async def refund_payment(order_id: str) -> str:
    """Compensating action: refund a previously charged payment."""
    activity.logger.info("Refunding payment for order %s (compensation)", order_id)
    await asyncio.sleep(0.1)
    return f"refunded-{order_id}"


@activity.defn
async def unassign_driver(order_id: str) -> str:
    """Compensating action: unassign a driver from an order."""
    activity.logger.info("Unassigning driver for order %s (compensation)", order_id)
    await asyncio.sleep(0.1)
    return f"unassigned-{order_id}"
