"""Write orders to PostgreSQL — plain INSERTs, no outbox, no special code.
Debezium captures changes from the WAL automatically."""

from __future__ import annotations

import argparse
import asyncio
import json

import asyncpg

from fooddash.domain import fake_order


CREATE_TABLE = """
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
"""


async def produce(count: int = 100) -> None:
    """Insert *count* fake orders into PostgreSQL."""
    conn = await asyncpg.connect(
        host="localhost",
        port=5432,
        database="fooddash",
        user="fooddash",
        password="fooddash",
    )

    try:
        await conn.execute(CREATE_TABLE)
        print(f"Inserting {count} orders into PostgreSQL …")

        for i in range(1, count + 1):
            order = fake_order()
            items_json = json.dumps(
                [
                    {
                        "item_id": item.item_id,
                        "name": item.name,
                        "quantity": item.quantity,
                        "price_cents": item.price_cents,
                    }
                    for item in order.items
                ]
            )

            await conn.execute(
                """
                INSERT INTO orders (order_id, customer_id, restaurant_id,
                                    items, status, total_cents,
                                    created_at, updated_at)
                VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8)
                """,
                order.order_id,
                order.customer_id,
                order.restaurant_id,
                items_json,
                order.status.value,
                order.total_cents,
                order.created_at,
                order.updated_at,
            )
            print(f"  [{i:>3}/{count}] order={order.order_id}  "
                  f"status={order.status.value}  total=${order.total_cents / 100:.2f}")

            await asyncio.sleep(0.05)

        print(f"\nDone — {count} orders written to PostgreSQL.")
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce fake orders into PostgreSQL")
    parser.add_argument("--count", type=int, default=100, help="Number of orders to insert")
    args = parser.parse_args()
    asyncio.run(produce(args.count))


if __name__ == "__main__":
    main()
