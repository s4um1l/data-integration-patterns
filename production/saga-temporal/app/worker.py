"""Temporal worker -- registers workflows and activities.

Connects to the Temporal server and polls the 'fooddash-orders' task queue
for workflow tasks and activity tasks.
"""

from __future__ import annotations

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import (
    assign_driver,
    charge_payment,
    release_inventory,
    refund_payment,
    reserve_inventory,
    unassign_driver,
)
from .workflows import OrderSagaWorkflow

TASK_QUEUE = "fooddash-orders"
TEMPORAL_ADDRESS = "localhost:7233"


async def run_worker() -> None:
    """Start a Temporal worker that processes order saga workflows."""
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)

    logger.info("Connecting to Temporal at %s ...", TEMPORAL_ADDRESS)
    client = await Client.connect(TEMPORAL_ADDRESS)

    logger.info("Starting worker on task queue '%s'", TASK_QUEUE)
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[OrderSagaWorkflow],
        activities=[
            reserve_inventory,
            charge_payment,
            assign_driver,
            release_inventory,
            refund_payment,
            unassign_driver,
        ],
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(run_worker())
