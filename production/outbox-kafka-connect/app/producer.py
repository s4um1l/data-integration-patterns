"""Write order + outbox event in a single PostgreSQL transaction.
Kafka Connect reads the outbox table and publishes clean domain events."""

from __future__ import annotations

import json
import sys
import time
import uuid
from pathlib import Path

import psycopg2

# Allow imports from project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from fooddash.domain import fake_order, order_placed_event

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "fooddash_outbox",
    "user": "fooddash",
    "password": "fooddash",
}

CREATE_TABLES = """
CREATE TABLE IF NOT EXISTS orders (
    order_id    TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    items       JSONB NOT NULL,
    status      TEXT NOT NULL,
    total_cents INTEGER NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    event_id        TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def create_tables(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLES)
    conn.commit()


def write_order_with_outbox(conn, order, event) -> None:
    """Insert order and outbox event in a single transaction."""
    with conn.cursor() as cur:
        # Insert the order.
        cur.execute(
            """INSERT INTO orders
               (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            (
                order.order_id,
                order.customer_id,
                order.restaurant_id,
                json.dumps([
                    {"item_id": i.item_id, "name": i.name, "quantity": i.quantity, "price_cents": i.price_cents}
                    for i in order.items
                ]),
                order.status.value,
                order.total_cents,
                order.created_at,
                order.updated_at,
            ),
        )

        # Insert the outbox event (Debezium Outbox SMT reads this).
        cur.execute(
            """INSERT INTO outbox_events
               (aggregate_type, aggregate_id, event_type, event_id, payload)
               VALUES (%s, %s, %s, %s, %s)""",
            (
                "Order",
                order.order_id,
                event.event_type.value,
                event.event_id,
                json.dumps(event.payload),
            ),
        )
    conn.commit()


def main(count: int = 5, delay: float = 1.0) -> None:
    print("Connecting to PostgreSQL (localhost:5433)...")
    conn = psycopg2.connect(**DB_CONFIG)
    create_tables(conn)
    print(f"Tables ready. Writing {count} orders with outbox events.\n")

    for i in range(1, count + 1):
        order = fake_order()
        event = order_placed_event(order)

        write_order_with_outbox(conn, order, event)

        items_summary = ", ".join(f"{it.name} x{it.quantity}" for it in order.items)
        print(
            f"[{i}/{count}] Order {order.order_id} | "
            f"${order.total_cents / 100:.2f} | {items_summary}"
        )

        if i < count:
            time.sleep(delay)

    conn.close()
    print(f"\nDone. {count} orders written to PostgreSQL with outbox events.")
    print("Kafka Connect will pick them up and route to fooddash.events.Order topic.")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Produce orders with outbox events")
    parser.add_argument("-n", "--count", type=int, default=5, help="Number of orders")
    parser.add_argument("-d", "--delay", type=float, default=1.0, help="Delay between orders (seconds)")
    args = parser.parse_args()

    main(count=args.count, delay=args.delay)
