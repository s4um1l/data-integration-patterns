"""Order aggregate rebuilt from events.

In event sourcing, there is no mutable Order row. The aggregate is a
transient in-memory object that is reconstituted by replaying events.
Command methods (place_order, confirm_order, ...) produce new events —
they never mutate state directly.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from fooddash.domain import EventType, Order, OrderStatus

from .event_store import StoredEvent


@dataclass
class OrderAggregate:
    """An order reconstituted by replaying its event stream.

    State is ONLY modified via the apply() method, which is called both
    during replay (loading from store) and when handling new commands.
    """

    order_id: str = ""
    customer_id: str = ""
    restaurant_id: str = ""
    items: list[dict] = field(default_factory=list)
    status: OrderStatus | None = None
    total_cents: int = 0
    version: int = 0
    created_at: str = ""
    updated_at: str = ""
    _pending_events: list[dict] = field(default_factory=list)

    # ── Event application ─────────────────────────────────────────

    def apply(self, event: StoredEvent) -> None:
        """Apply a stored event to update aggregate state.

        This is the ONLY place state changes. It is called during replay
        and after producing new events.
        """
        handler = _APPLY_MAP.get(event.event_type)
        if handler:
            handler(self, event)
        self.version = event.version

    def _apply_order_placed(self, event: StoredEvent) -> None:
        payload = event.payload
        self.order_id = payload.get("order_id", self.order_id)
        self.customer_id = payload.get("customer_id", "")
        self.restaurant_id = payload.get("restaurant_id", "")
        self.items = payload.get("items", [])
        self.total_cents = payload.get("total_cents", 0)
        self.status = OrderStatus.PLACED
        self.created_at = payload.get("created_at", event.timestamp)
        self.updated_at = event.timestamp

    def _apply_order_confirmed(self, event: StoredEvent) -> None:
        self.status = OrderStatus.CONFIRMED
        self.updated_at = event.timestamp

    def _apply_payment_processed(self, event: StoredEvent) -> None:
        # Payment doesn't change order status directly, but we track it
        self.updated_at = event.timestamp

    def _apply_kitchen_started(self, event: StoredEvent) -> None:
        self.status = OrderStatus.PREPARING
        self.updated_at = event.timestamp

    def _apply_driver_assigned(self, event: StoredEvent) -> None:
        self.updated_at = event.timestamp

    def _apply_order_picked_up(self, event: StoredEvent) -> None:
        self.status = OrderStatus.PICKED_UP
        self.updated_at = event.timestamp

    def _apply_order_delivered(self, event: StoredEvent) -> None:
        self.status = OrderStatus.DELIVERED
        self.updated_at = event.timestamp

    def _apply_order_cancelled(self, event: StoredEvent) -> None:
        self.status = OrderStatus.CANCELLED
        self.updated_at = event.timestamp

    # ── Command methods (produce events) ──────────────────────────

    def place_order(self, order: Order) -> list[dict]:
        """Produce an OrderPlaced event from a domain Order."""
        event = {
            "event_type": EventType.ORDER_PLACED.value,
            "payload": order.to_dict(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self._pending_events.append(event)
        # Apply immediately so aggregate state is current
        self.apply(StoredEvent(
            global_position=0,
            stream_id=order.order_id,
            version=self.version + 1,
            event_type=event["event_type"],
            payload=order.to_dict(),
            timestamp=event["timestamp"],
        ))
        return [event]

    def confirm_order(self) -> list[dict]:
        """Produce an OrderConfirmed event."""
        assert self.status == OrderStatus.PLACED, f"Cannot confirm from {self.status}"
        event = {
            "event_type": EventType.ORDER_CONFIRMED.value,
            "payload": {"order_id": self.order_id},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self._pending_events.append(event)
        self.apply(StoredEvent(
            global_position=0,
            stream_id=self.order_id,
            version=self.version + 1,
            event_type=event["event_type"],
            payload=event["payload"],
            timestamp=event["timestamp"],
        ))
        return [event]

    def start_preparing(self) -> list[dict]:
        """Produce a KitchenStarted event."""
        assert self.status == OrderStatus.CONFIRMED, f"Cannot start preparing from {self.status}"
        event = {
            "event_type": EventType.KITCHEN_STARTED.value,
            "payload": {"order_id": self.order_id},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self._pending_events.append(event)
        self.apply(StoredEvent(
            global_position=0,
            stream_id=self.order_id,
            version=self.version + 1,
            event_type=event["event_type"],
            payload=event["payload"],
            timestamp=event["timestamp"],
        ))
        return [event]

    def collect_pending(self) -> list[dict]:
        """Return and clear pending events for persistence."""
        events = self._pending_events[:]
        self._pending_events.clear()
        return events

    # ── Rebuild from history ──────────────────────────────────────

    @classmethod
    def rebuild(cls, events: list[StoredEvent]) -> OrderAggregate:
        """Reconstruct an aggregate by replaying its event stream."""
        agg = cls()
        for event in events:
            agg.apply(event)
        return agg

    def state_summary(self) -> dict[str, Any]:
        """Current state as a dict — useful for read models."""
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "restaurant_id": self.restaurant_id,
            "items": self.items,
            "status": self.status.value if self.status else None,
            "total_cents": self.total_cents,
            "version": self.version,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


# Map event type strings to apply methods
_APPLY_MAP: dict[str, Any] = {
    EventType.ORDER_PLACED.value: OrderAggregate._apply_order_placed,
    EventType.ORDER_CONFIRMED.value: OrderAggregate._apply_order_confirmed,
    EventType.PAYMENT_PROCESSED.value: OrderAggregate._apply_payment_processed,
    EventType.KITCHEN_STARTED.value: OrderAggregate._apply_kitchen_started,
    EventType.DRIVER_ASSIGNED.value: OrderAggregate._apply_driver_assigned,
    EventType.ORDER_PICKED_UP.value: OrderAggregate._apply_order_picked_up,
    EventType.ORDER_DELIVERED.value: OrderAggregate._apply_order_delivered,
    EventType.ORDER_CANCELLED.value: OrderAggregate._apply_order_cancelled,
}
