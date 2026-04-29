"""Choreography-based saga — decentralized, event-driven coordination.

Each service listens for events and reacts autonomously. There is no central
coordinator. The saga progresses through a chain of events:

  OrderPlaced -> InventoryReserved -> PaymentCharged -> DriverAssigned

If a step fails, the failing service emits a failure event, and upstream
services react with compensating actions.

Pros: decentralized, each service is autonomous, easy to add new steps.
Cons: hard to track overall saga state, implicit control flow, debugging is painful.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum

from fooddash.domain import DomainEvent, EventType, Order

from .compensations import CompensationChain
from .services import InventoryService, PaymentService, DriverService


class SagaEventType(Enum):
    """Events specific to the saga choreography."""
    ORDER_PLACED = "order_placed"
    INVENTORY_RESERVED = "inventory_reserved"
    INVENTORY_FAILED = "inventory_failed"
    PAYMENT_CHARGED = "payment_charged"
    PAYMENT_FAILED = "payment_failed"
    DRIVER_ASSIGNED = "driver_assigned"
    DRIVER_FAILED = "driver_failed"
    # Compensation events
    INVENTORY_RELEASED = "inventory_released"
    PAYMENT_REFUNDED = "payment_refunded"
    DRIVER_UNASSIGNED = "driver_unassigned"


@dataclass
class SagaEvent:
    """Lightweight event for saga choreography."""
    event_id: str
    event_type: SagaEventType
    order_id: str
    timestamp: datetime
    detail: str = ""


@dataclass
class ChoreographyResult:
    """Outcome of running a single order through the choreography saga."""
    order_id: str
    success: bool
    events: list[SagaEvent] = field(default_factory=list)
    compensations_needed: int = 0
    compensations_succeeded: int = 0
    compensations_failed: int = 0


class ChoreographySaga:
    """Runs the saga as a chain of reactive event handlers.

    In a real system, each handler would be a separate service subscribing
    to a message bus. Here we simulate the event flow synchronously to
    measure outcomes deterministically.
    """

    def __init__(
        self,
        inventory: InventoryService,
        payment: PaymentService,
        driver: DriverService,
    ):
        self.inventory = inventory
        self.payment = payment
        self.driver = driver

    def _event(self, etype: SagaEventType, order_id: str, detail: str = "") -> SagaEvent:
        return SagaEvent(
            event_id=uuid.uuid4().hex[:12],
            event_type=etype,
            order_id=order_id,
            timestamp=datetime.now(timezone.utc),
            detail=detail,
        )

    async def execute(self, order: Order) -> ChoreographyResult:
        """Run the full choreography saga for one order."""
        oid = order.order_id
        events: list[SagaEvent] = []
        chain = CompensationChain(max_retries=3)

        # Step 0: OrderPlaced (trigger)
        events.append(self._event(SagaEventType.ORDER_PLACED, oid))

        # Step 1: Inventory service reacts to OrderPlaced
        try:
            record = await self.inventory.reserve_inventory(oid)
            events.append(self._event(SagaEventType.INVENTORY_RESERVED, oid, record.detail))
            chain.add("release_inventory", lambda _oid=oid: self.inventory.release_inventory(_oid))
        except Exception:
            events.append(self._event(SagaEventType.INVENTORY_FAILED, oid))
            return ChoreographyResult(order_id=oid, success=False, events=events)

        # Step 2: Payment service reacts to InventoryReserved
        try:
            record = await self.payment.charge_payment(oid, order.total_cents)
            events.append(self._event(SagaEventType.PAYMENT_CHARGED, oid, record.detail))
            chain.add("refund_payment", lambda _oid=oid: self.payment.refund_payment(_oid))
        except Exception:
            events.append(self._event(SagaEventType.PAYMENT_FAILED, oid))
            # Compensate: release inventory
            comp_result = await chain.compensate()
            events.append(self._event(SagaEventType.INVENTORY_RELEASED, oid))
            return ChoreographyResult(
                order_id=oid,
                success=False,
                events=events,
                compensations_needed=comp_result.total_steps,
                compensations_succeeded=comp_result.succeeded,
                compensations_failed=comp_result.failed,
            )

        # Step 3: Driver service reacts to PaymentCharged
        try:
            record = await self.driver.assign_driver(oid)
            events.append(self._event(SagaEventType.DRIVER_ASSIGNED, oid, record.detail))
        except Exception:
            events.append(self._event(SagaEventType.DRIVER_FAILED, oid))
            # Compensate: refund payment, then release inventory
            comp_result = await chain.compensate()
            if any(e.event_type == SagaEventType.PAYMENT_CHARGED for e in events):
                events.append(self._event(SagaEventType.PAYMENT_REFUNDED, oid))
            events.append(self._event(SagaEventType.INVENTORY_RELEASED, oid))
            return ChoreographyResult(
                order_id=oid,
                success=False,
                events=events,
                compensations_needed=comp_result.total_steps,
                compensations_succeeded=comp_result.succeeded,
                compensations_failed=comp_result.failed,
            )

        return ChoreographyResult(order_id=oid, success=True, events=events)
