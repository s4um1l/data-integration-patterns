"""Simulated microservices for the FoodDash order saga.

Each service maintains its own state (dict simulating a service-local DB)
and uses FailureInjector to simulate real-world failures at a configurable rate.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from enum import Enum

from fooddash.errors import FailureInjector


class ServiceStatus(Enum):
    RESERVED = "reserved"
    RELEASED = "released"
    CHARGED = "charged"
    REFUNDED = "refunded"
    ASSIGNED = "assigned"
    UNASSIGNED = "unassigned"


@dataclass
class ServiceRecord:
    """A record of what a service did for a given order."""
    order_id: str
    status: ServiceStatus
    detail: str = ""


class InventoryService:
    """Simulates an inventory microservice with reserve/release operations."""

    def __init__(self, failure_rate: float = 0.05, seed: int | None = None):
        self._injector = FailureInjector(failure_rate=failure_rate, seed=seed)
        self.state: dict[str, ServiceRecord] = {}  # order_id -> record

    async def reserve_inventory(self, order_id: str) -> ServiceRecord:
        """Reserve inventory for an order. May fail ~5% of the time."""
        self._injector.maybe_fail(f"reserve_inventory({order_id})")
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.RESERVED,
            detail=f"sku-{uuid.uuid4().hex[:6]}",
        )
        self.state[order_id] = record
        return record

    async def release_inventory(self, order_id: str) -> ServiceRecord:
        """Compensating action: release previously reserved inventory."""
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.RELEASED,
            detail="compensation",
        )
        self.state[order_id] = record
        return record

    @property
    def injector(self) -> FailureInjector:
        return self._injector


class PaymentService:
    """Simulates a payment microservice with charge/refund operations."""

    def __init__(self, failure_rate: float = 0.05, seed: int | None = None):
        self._injector = FailureInjector(failure_rate=failure_rate, seed=seed)
        self.state: dict[str, ServiceRecord] = {}

    async def charge_payment(self, order_id: str, amount_cents: int) -> ServiceRecord:
        """Charge payment for an order. May fail ~5% of the time."""
        self._injector.maybe_fail(f"charge_payment({order_id})")
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.CHARGED,
            detail=f"txn-{uuid.uuid4().hex[:8]}",
        )
        self.state[order_id] = record
        return record

    async def refund_payment(self, order_id: str) -> ServiceRecord:
        """Compensating action: refund a previously charged payment."""
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.REFUNDED,
            detail="compensation",
        )
        self.state[order_id] = record
        return record

    @property
    def injector(self) -> FailureInjector:
        return self._injector


class DriverService:
    """Simulates a driver assignment microservice."""

    def __init__(self, failure_rate: float = 0.05, seed: int | None = None):
        self._injector = FailureInjector(failure_rate=failure_rate, seed=seed)
        self.state: dict[str, ServiceRecord] = {}

    async def assign_driver(self, order_id: str) -> ServiceRecord:
        """Assign a driver to an order. May fail ~5% of the time."""
        self._injector.maybe_fail(f"assign_driver({order_id})")
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.ASSIGNED,
            detail=f"driver-{uuid.uuid4().hex[:6]}",
        )
        self.state[order_id] = record
        return record

    async def unassign_driver(self, order_id: str) -> ServiceRecord:
        """Compensating action: unassign a driver from an order."""
        record = ServiceRecord(
            order_id=order_id,
            status=ServiceStatus.UNASSIGNED,
            detail="compensation",
        )
        self.state[order_id] = record
        return record

    @property
    def injector(self) -> FailureInjector:
        return self._injector
