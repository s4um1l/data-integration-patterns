"""Generate realistic poison events for DLQ testing.

Each factory produces a DomainEvent that will fail validation in a
different way — missing fields, wrong types, negative values, unknown
event types, and oversized payloads.
"""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone

from fooddash.domain import DomainEvent, EventType, fake_order, order_placed_event


def _base_payload() -> dict:
    """Valid order payload to mutate."""
    order = fake_order()
    return order.to_dict()


def missing_field_event() -> DomainEvent:
    """DomainEvent with payload missing ``order_id``."""
    payload = _base_payload()
    payload.pop("order_id", None)
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=f"poison-missing-{uuid.uuid4().hex[:6]}",
        payload=payload,
        timestamp=datetime.now(timezone.utc),
    )


def wrong_type_event() -> DomainEvent:
    """``total_cents`` is the string ``'not_a_number'`` instead of int."""
    payload = _base_payload()
    payload["total_cents"] = "not_a_number"
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=f"poison-wrongtype-{uuid.uuid4().hex[:6]}",
        payload=payload,
        timestamp=datetime.now(timezone.utc),
    )


def negative_price_event() -> DomainEvent:
    """``total_cents`` is -500."""
    payload = _base_payload()
    payload["total_cents"] = -500
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=f"poison-negative-{uuid.uuid4().hex[:6]}",
        payload=payload,
        timestamp=datetime.now(timezone.utc),
    )


def unknown_event_type() -> DomainEvent:
    """Event with an event_type not in the EventType enum."""
    payload = _base_payload()
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type="TOTALLY_UNKNOWN_EVENT",  # type: ignore[arg-type]
        aggregate_id=f"poison-unknown-{uuid.uuid4().hex[:6]}",
        payload=payload,
        timestamp=datetime.now(timezone.utc),
    )


def oversized_payload() -> DomainEvent:
    """Payload with ~1 MB of junk data."""
    payload = _base_payload()
    payload["junk"] = "X" * (1024 * 1024)  # 1 MB
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=f"poison-oversized-{uuid.uuid4().hex[:6]}",
        payload=payload,
        timestamp=datetime.now(timezone.utc),
    )


def generate_mixed_stream(
    valid_count: int = 100,
    poison_count: int = 10,
    seed: int | None = 42,
) -> list[DomainEvent]:
    """Return a mixed list of valid and poison events, randomly interspersed.

    Poison breakdown (total = *poison_count*, distributed roughly evenly):
      - missing_field
      - wrong_type
      - negative_price
      - unknown_type
      - oversized
    """
    rng = random.Random(seed)

    # Build valid events
    valid_events: list[DomainEvent] = []
    for _ in range(valid_count):
        order = fake_order()
        valid_events.append(order_placed_event(order))

    # Build poison events — specific distribution:
    #   missing_field: 3, wrong_type: 2, negative_price: 2, unknown_type: 2, oversized: 1
    poison_distribution = [
        (missing_field_event, 3),
        (wrong_type_event, 2),
        (negative_price_event, 2),
        (unknown_event_type, 2),
        (oversized_payload, 1),
    ]
    poison_events: list[DomainEvent] = []
    remaining = poison_count
    for factory, count in poison_distribution:
        for _ in range(min(count, remaining)):
            poison_events.append(factory())
            remaining -= 1
        if remaining <= 0:
            break
    # If poison_count > 10, fill with cycling
    poison_factories = [
        missing_field_event, wrong_type_event, negative_price_event,
        unknown_event_type, oversized_payload,
    ]
    idx = 0
    while remaining > 0:
        poison_events.append(poison_factories[idx % len(poison_factories)]())
        idx += 1
        remaining -= 1

    # Merge and shuffle
    stream = valid_events + poison_events
    rng.shuffle(stream)
    return stream
