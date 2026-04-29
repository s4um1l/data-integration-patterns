"""Downstream consumers that process order events.

In FoodDash, three services need to know about every order:
- Billing: charges the customer
- Kitchen: starts food preparation
- Analytics: updates dashboards
"""

from __future__ import annotations

import asyncio

from fooddash.broker import InMemoryBroker
from fooddash.domain import DomainEvent
from fooddash.metrics import ConsistencyTracker


async def run_consumer(
    name: str,
    broker: InMemoryBroker,
    tracker: ConsistencyTracker,
    stop_event: asyncio.Event,
) -> None:
    """A simple consumer that reads from the broker and records what it sees."""
    queue = await broker.subscribe("orders")

    while not stop_event.is_set():
        try:
            event = await asyncio.wait_for(queue.get(), timeout=0.05)
        except asyncio.TimeoutError:
            continue

        if event is None:
            break

        tracker.record_consumer_event(name, event.aggregate_id)
