"""Core domain models for the FoodDash case study."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class OrderStatus(Enum):
    PLACED = "placed"
    CONFIRMED = "confirmed"
    PREPARING = "preparing"
    READY = "ready"
    PICKED_UP = "picked_up"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"


class EventType(Enum):
    ORDER_PLACED = "order_placed"
    ORDER_CONFIRMED = "order_confirmed"
    PAYMENT_PROCESSED = "payment_processed"
    KITCHEN_STARTED = "kitchen_started"
    DRIVER_ASSIGNED = "driver_assigned"
    ORDER_PICKED_UP = "order_picked_up"
    ORDER_DELIVERED = "order_delivered"
    ORDER_CANCELLED = "order_cancelled"
    # Compensation events (for sagas)
    PAYMENT_REFUNDED = "payment_refunded"
    KITCHEN_CANCELLED = "kitchen_cancelled"
    DRIVER_UNASSIGNED = "driver_unassigned"


@dataclass
class OrderItem:
    item_id: str
    name: str
    quantity: int
    price_cents: int


@dataclass
class Order:
    order_id: str
    customer_id: str
    restaurant_id: str
    items: list[OrderItem]
    status: OrderStatus
    total_cents: int
    created_at: datetime
    updated_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "restaurant_id": self.restaurant_id,
            "items": [
                {"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents}
                for i in self.items
            ],
            "status": self.status.value,
            "total_cents": self.total_cents,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


@dataclass
class DomainEvent:
    event_id: str
    event_type: EventType
    aggregate_id: str  # typically order_id
    payload: dict[str, Any]
    timestamp: datetime
    sequence_number: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type.value,
            "aggregate_id": self.aggregate_id,
            "payload": self.payload,
            "timestamp": self.timestamp.isoformat(),
            "sequence_number": self.sequence_number,
        }


@dataclass
class Restaurant:
    restaurant_id: str
    name: str
    cuisine: str


@dataclass
class Driver:
    driver_id: str
    name: str
    latitude: float
    longitude: float
    status: str = "available"


@dataclass
class Customer:
    customer_id: str
    name: str
    address: str


# ---------------------------------------------------------------------------
# Fake data factories
# ---------------------------------------------------------------------------

_CUISINES = ["Italian", "Japanese", "Mexican", "Indian", "Thai", "American", "Chinese", "Korean"]
_RESTAURANTS = ["Mario's", "Sakura", "El Fuego", "Spice Route", "Thai Palace", "Burger Barn", "Dragon Wok", "Seoul Kitchen"]
_ITEMS = [
    ("Margherita Pizza", 1299), ("Pepperoni Pizza", 1499), ("Caesar Salad", 899),
    ("Pad Thai", 1199), ("Chicken Tikka", 1399), ("Sushi Roll", 1599),
    ("Tacos", 999), ("Burger", 1299), ("Ramen", 1399), ("Bibimbap", 1299),
    ("Fries", 499), ("Miso Soup", 399), ("Spring Rolls", 699), ("Naan Bread", 299),
]
_FIRST_NAMES = ["Alice", "Bob", "Carol", "Dave", "Eve", "Frank", "Grace", "Hank", "Ivy", "Jack"]
_LAST_NAMES = ["Smith", "Jones", "Park", "Chen", "Garcia", "Singh", "Kim", "Nguyen", "Brown", "Patel"]


def fake_order(order_id: str | None = None) -> Order:
    now = datetime.now(timezone.utc)
    items = [
        OrderItem(
            item_id=uuid.uuid4().hex[:8],
            name=name,
            quantity=random.randint(1, 3),
            price_cents=price,
        )
        for name, price in random.sample(_ITEMS, k=random.randint(1, 4))
    ]
    return Order(
        order_id=order_id or uuid.uuid4().hex[:12],
        customer_id=uuid.uuid4().hex[:8],
        restaurant_id=uuid.uuid4().hex[:8],
        items=items,
        status=OrderStatus.PLACED,
        total_cents=sum(i.price_cents * i.quantity for i in items),
        created_at=now,
        updated_at=now,
    )


def order_placed_event(order: Order, sequence: int = 1) -> DomainEvent:
    return DomainEvent(
        event_id=uuid.uuid4().hex[:12],
        event_type=EventType.ORDER_PLACED,
        aggregate_id=order.order_id,
        payload=order.to_dict(),
        timestamp=order.created_at,
        sequence_number=sequence,
    )


def fake_restaurant() -> Restaurant:
    return Restaurant(
        restaurant_id=uuid.uuid4().hex[:8],
        name=random.choice(_RESTAURANTS),
        cuisine=random.choice(_CUISINES),
    )


def fake_driver() -> Driver:
    return Driver(
        driver_id=uuid.uuid4().hex[:8],
        name=f"{random.choice(_FIRST_NAMES)} {random.choice(_LAST_NAMES)}",
        latitude=37.7749 + random.uniform(-0.05, 0.05),
        longitude=-122.4194 + random.uniform(-0.05, 0.05),
    )


def fake_customer() -> Customer:
    return Customer(
        customer_id=uuid.uuid4().hex[:8],
        name=f"{random.choice(_FIRST_NAMES)} {random.choice(_LAST_NAMES)}",
        address=f"{random.randint(100, 9999)} {random.choice(['Main', 'Oak', 'Pine', 'Elm', 'Cedar'])} St",
    )
