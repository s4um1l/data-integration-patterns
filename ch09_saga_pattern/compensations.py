"""Compensation chain for saga rollback.

Compensating actions are NOT rollbacks — they are new forward actions that
semantically undo previous work (e.g., a refund is a new payment transaction,
not a deletion of the original charge).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine


class CompensationStatus(Enum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass
class CompensationStep:
    """A single compensating action with metadata."""
    name: str
    action: Callable[[], Coroutine[Any, Any, Any]]
    status: CompensationStatus = CompensationStatus.PENDING
    error: str | None = None
    retries: int = 0


@dataclass
class CompensationResult:
    """Outcome of running the full compensation chain."""
    total_steps: int
    succeeded: int
    failed: int
    steps: list[CompensationStep]

    @property
    def fully_compensated(self) -> bool:
        return self.failed == 0 and self.succeeded == self.total_steps


class CompensationChain:
    """Ordered list of compensating actions, executed in reverse on failure.

    Usage:
        chain = CompensationChain()
        chain.add("release_inventory", lambda: inventory.release(order_id))
        chain.add("refund_payment", lambda: payment.refund(order_id))

        # When something fails:
        result = await chain.compensate()
        # Executes refund_payment first, then release_inventory (reverse order)
    """

    def __init__(self, max_retries: int = 2):
        self._steps: list[CompensationStep] = []
        self._max_retries = max_retries

    def add(self, name: str, action: Callable[[], Coroutine[Any, Any, Any]]) -> None:
        """Add a compensation step. Steps are executed in reverse order."""
        self._steps.append(CompensationStep(name=name, action=action))

    async def compensate(self) -> CompensationResult:
        """Execute all compensation steps in reverse order.

        Each step is retried up to max_retries times on failure.
        If a compensation step fails after all retries, it is marked as failed
        but the chain continues — we must attempt ALL compensations.
        """
        succeeded = 0
        failed = 0

        # Reverse order: last action added is compensated first
        for step in reversed(self._steps):
            success = False
            for attempt in range(1, self._max_retries + 1):
                try:
                    await step.action()
                    step.status = CompensationStatus.SUCCEEDED
                    step.retries = attempt - 1
                    success = True
                    break
                except Exception as exc:
                    step.retries = attempt
                    step.error = str(exc)
                    if attempt < self._max_retries:
                        await asyncio.sleep(0.001 * attempt)

            if success:
                succeeded += 1
            else:
                step.status = CompensationStatus.FAILED
                failed += 1

        return CompensationResult(
            total_steps=len(self._steps),
            succeeded=succeeded,
            failed=failed,
            steps=list(reversed(self._steps)),  # return in compensation order
        )

    def clear(self) -> None:
        self._steps.clear()

    def __len__(self) -> int:
        return len(self._steps)
