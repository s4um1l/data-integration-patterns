"""Orchestration-based saga — centralized coordinator with explicit state machine.

A single SagaOrchestrator drives the saga forward step-by-step, tracking state
in a SQLite table. On failure, the orchestrator walks backwards through
compensation steps.

States:
  STARTED -> INVENTORY_RESERVED -> PAYMENT_CHARGED -> DRIVER_ASSIGNED -> COMPLETED
  Any failure triggers: COMPENSATING -> FAILED (or COMPENSATED)

Pros: easy to reason about, single place to see saga state, simple debugging.
Cons: orchestrator is a bottleneck/SPOF, tighter coupling to the coordinator.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import aiosqlite

from fooddash.db import get_connection, init_schema
from fooddash.domain import Order

from .compensations import CompensationChain, CompensationResult
from .services import InventoryService, PaymentService, DriverService


class SagaState(Enum):
    STARTED = "STARTED"
    INVENTORY_RESERVED = "INVENTORY_RESERVED"
    PAYMENT_CHARGED = "PAYMENT_CHARGED"
    DRIVER_ASSIGNED = "DRIVER_ASSIGNED"
    COMPLETED = "COMPLETED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    FAILED = "FAILED"


SAGA_SCHEMA = """
CREATE TABLE IF NOT EXISTS saga_state (
    saga_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    current_state TEXT NOT NULL,
    history TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


@dataclass
class SagaStep:
    """Record of one step in the saga history."""
    step: str
    state: str
    timestamp: str
    detail: str = ""
    error: str | None = None


@dataclass
class OrchestratorResult:
    """Outcome of running one order through the orchestration saga."""
    order_id: str
    saga_id: str
    final_state: SagaState
    success: bool
    steps: list[SagaStep] = field(default_factory=list)
    compensations_needed: int = 0
    compensations_succeeded: int = 0
    compensations_failed: int = 0
    duration_ms: float = 0.0


class SagaOrchestrator:
    """Central coordinator that drives saga execution and tracks state in SQLite.

    The orchestrator sends commands to services and records every state
    transition in the saga_state table. On failure, it executes compensations
    in reverse order and records the outcome.
    """

    def __init__(
        self,
        db_name: str,
        inventory: InventoryService,
        payment: PaymentService,
        driver: DriverService,
    ):
        self.db_name = db_name
        self.inventory = inventory
        self.payment = payment
        self.driver = driver
        self._conn: aiosqlite.Connection | None = None

    async def init(self) -> None:
        """Initialize the database connection and schema."""
        self._conn = await get_connection(self.db_name)
        await init_schema(self._conn, SAGA_SCHEMA)

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    async def _save_state(
        self,
        saga_id: str,
        order_id: str,
        state: SagaState,
        history: list[SagaStep],
    ) -> None:
        """Persist saga state to SQLite."""
        assert self._conn is not None
        now = datetime.now(timezone.utc).isoformat()
        history_json = json.dumps([
            {"step": s.step, "state": s.state, "timestamp": s.timestamp,
             "detail": s.detail, "error": s.error}
            for s in history
        ])

        await self._conn.execute(
            """INSERT INTO saga_state (saga_id, order_id, current_state, history, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(saga_id) DO UPDATE SET
                 current_state = excluded.current_state,
                 history = excluded.history,
                 updated_at = excluded.updated_at""",
            (saga_id, order_id, state.value, history_json, now, now),
        )
        await self._conn.commit()

    async def execute(self, order: Order) -> OrchestratorResult:
        """Run the full orchestration saga for one order."""
        saga_id = uuid.uuid4().hex[:12]
        oid = order.order_id
        history: list[SagaStep] = []
        chain = CompensationChain(max_retries=3)
        state = SagaState.STARTED
        t0 = time.monotonic()

        def _step(step_name: str, new_state: SagaState, detail: str = "", error: str | None = None) -> SagaStep:
            s = SagaStep(
                step=step_name,
                state=new_state.value,
                timestamp=datetime.now(timezone.utc).isoformat(),
                detail=detail,
                error=error,
            )
            history.append(s)
            return s

        _step("saga_started", SagaState.STARTED)
        await self._save_state(saga_id, oid, state, history)

        # Step 1: Reserve inventory
        try:
            record = await self.inventory.reserve_inventory(oid)
            state = SagaState.INVENTORY_RESERVED
            _step("reserve_inventory", state, detail=record.detail)
            chain.add("release_inventory", lambda _oid=oid: self.inventory.release_inventory(_oid))
            await self._save_state(saga_id, oid, state, history)
        except Exception as exc:
            _step("reserve_inventory", SagaState.FAILED, error=str(exc))
            state = SagaState.FAILED
            await self._save_state(saga_id, oid, state, history)
            duration = (time.monotonic() - t0) * 1000
            return OrchestratorResult(
                order_id=oid, saga_id=saga_id, final_state=state,
                success=False, steps=history, duration_ms=duration,
            )

        # Step 2: Charge payment
        try:
            record = await self.payment.charge_payment(oid, order.total_cents)
            state = SagaState.PAYMENT_CHARGED
            _step("charge_payment", state, detail=record.detail)
            chain.add("refund_payment", lambda _oid=oid: self.payment.refund_payment(_oid))
            await self._save_state(saga_id, oid, state, history)
        except Exception as exc:
            _step("charge_payment", SagaState.COMPENSATING, error=str(exc))
            state = SagaState.COMPENSATING
            await self._save_state(saga_id, oid, state, history)

            comp_result = await chain.compensate()
            _step("compensation_complete", SagaState.COMPENSATED if comp_result.fully_compensated else SagaState.FAILED)
            state = SagaState.COMPENSATED if comp_result.fully_compensated else SagaState.FAILED
            await self._save_state(saga_id, oid, state, history)
            duration = (time.monotonic() - t0) * 1000
            return OrchestratorResult(
                order_id=oid, saga_id=saga_id, final_state=state,
                success=False, steps=history, duration_ms=duration,
                compensations_needed=comp_result.total_steps,
                compensations_succeeded=comp_result.succeeded,
                compensations_failed=comp_result.failed,
            )

        # Step 3: Assign driver
        try:
            record = await self.driver.assign_driver(oid)
            state = SagaState.DRIVER_ASSIGNED
            _step("assign_driver", state, detail=record.detail)
            await self._save_state(saga_id, oid, state, history)
        except Exception as exc:
            _step("assign_driver", SagaState.COMPENSATING, error=str(exc))
            state = SagaState.COMPENSATING
            await self._save_state(saga_id, oid, state, history)

            comp_result = await chain.compensate()
            _step("compensation_complete", SagaState.COMPENSATED if comp_result.fully_compensated else SagaState.FAILED)
            state = SagaState.COMPENSATED if comp_result.fully_compensated else SagaState.FAILED
            await self._save_state(saga_id, oid, state, history)
            duration = (time.monotonic() - t0) * 1000
            return OrchestratorResult(
                order_id=oid, saga_id=saga_id, final_state=state,
                success=False, steps=history, duration_ms=duration,
                compensations_needed=comp_result.total_steps,
                compensations_succeeded=comp_result.succeeded,
                compensations_failed=comp_result.failed,
            )

        # All steps succeeded
        state = SagaState.COMPLETED
        _step("saga_completed", state)
        await self._save_state(saga_id, oid, state, history)
        duration = (time.monotonic() - t0) * 1000

        return OrchestratorResult(
            order_id=oid, saga_id=saga_id, final_state=state,
            success=True, steps=history, duration_ms=duration,
        )
