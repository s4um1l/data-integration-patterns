"""Schema version metadata and registry for versioned events.

Each event type can have multiple schema versions. The registry tracks
all known versions and their field definitions, making it possible to
validate events and drive upcasting decisions.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class EventSchema:
    """Describes the shape of an event at a specific version."""

    event_type: str
    version: int
    fields: dict[str, str]  # field_name -> type ("str", "int", "float", "list", "dict")
    required_fields: set[str]
    defaults: dict[str, Any]  # field_name -> default value for new fields


class SchemaRegistry:
    """Central registry of all known event schemas across all versions."""

    def __init__(self) -> None:
        # event_type -> {version -> EventSchema}
        self._schemas: dict[str, dict[int, EventSchema]] = {}

    def register(self, event_type: str, version: int, schema: EventSchema) -> None:
        """Register a schema version for an event type."""
        if event_type not in self._schemas:
            self._schemas[event_type] = {}
        self._schemas[event_type][version] = schema

    def get(self, event_type: str, version: int) -> EventSchema:
        """Lookup a specific schema version."""
        try:
            return self._schemas[event_type][version]
        except KeyError:
            raise KeyError(
                f"No schema registered for {event_type} v{version}"
            )

    def latest_version(self, event_type: str) -> int:
        """Return the highest registered version for an event type."""
        if event_type not in self._schemas:
            raise KeyError(f"No schemas registered for {event_type}")
        return max(self._schemas[event_type].keys())

    def all_versions(self, event_type: str) -> list[EventSchema]:
        """Return all schema versions for an event type, ordered by version."""
        if event_type not in self._schemas:
            raise KeyError(f"No schemas registered for {event_type}")
        return [
            self._schemas[event_type][v]
            for v in sorted(self._schemas[event_type].keys())
        ]


# ── OrderPlaced schema versions ─────────────────────────────────────


ORDER_PLACED_V1 = EventSchema(
    event_type="order_placed",
    version=1,
    fields={
        "order_id": "str",
        "customer_id": "str",
        "restaurant_id": "str",
        "items": "list",
        "status": "str",
        "total_cents": "int",
        "created_at": "str",
    },
    required_fields={"order_id", "customer_id", "restaurant_id", "items", "status", "total_cents", "created_at"},
    defaults={},
)

ORDER_PLACED_V2 = EventSchema(
    event_type="order_placed",
    version=2,
    fields={
        "order_id": "str",
        "customer_id": "str",
        "restaurant_id": "str",
        "items": "list",
        "status": "str",
        "total_cents": "int",
        "created_at": "str",
        "delivery_fee_cents": "int",
        "currency": "str",
    },
    required_fields={"order_id", "customer_id", "restaurant_id", "items", "status", "total_cents", "created_at"},
    defaults={"delivery_fee_cents": 0, "currency": "USD"},
)

ORDER_PLACED_V3 = EventSchema(
    event_type="order_placed",
    version=3,
    fields={
        "order_id": "str",
        "customer_id": "str",
        "restaurant_id": "str",
        "items": "list",
        "status": "str",
        "subtotal_cents": "int",
        "created_at": "str",
        "delivery_fee_cents": "int",
        "currency": "str",
        "total_with_fee_cents": "int",
    },
    required_fields={
        "order_id", "customer_id", "restaurant_id", "items", "status",
        "subtotal_cents", "created_at", "delivery_fee_cents", "currency",
        "total_with_fee_cents",
    },
    defaults={},
)


def build_default_registry() -> SchemaRegistry:
    """Build a registry pre-loaded with all OrderPlaced versions."""
    registry = SchemaRegistry()
    registry.register("order_placed", 1, ORDER_PLACED_V1)
    registry.register("order_placed", 2, ORDER_PLACED_V2)
    registry.register("order_placed", 3, ORDER_PLACED_V3)
    return registry
