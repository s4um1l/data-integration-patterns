"""SQLite database helpers — connection factory, schema init, outbox support."""

from __future__ import annotations

import json
import os
from pathlib import Path

import aiosqlite

from .domain import DomainEvent

DATA_DIR = Path(__file__).resolve().parent.parent / "_data"


async def get_connection(db_name: str) -> aiosqlite.Connection:
    """Create a connection to a chapter-specific SQLite database.

    Databases are stored in _data/ (gitignored). WAL mode is enabled
    for better concurrent read/write performance.
    """
    DATA_DIR.mkdir(exist_ok=True)
    db_path = DATA_DIR / db_name
    conn = await aiosqlite.connect(str(db_path))
    await conn.execute("PRAGMA journal_mode=WAL")
    await conn.execute("PRAGMA synchronous=NORMAL")
    conn.row_factory = aiosqlite.Row
    return conn


async def init_schema(conn: aiosqlite.Connection, schema_sql: str) -> None:
    """Execute DDL statements to initialize the schema."""
    await conn.executescript(schema_sql)


async def reset_db(db_name: str) -> None:
    """Delete the database file for a clean demo run."""
    db_path = DATA_DIR / db_name
    if db_path.exists():
        os.remove(db_path)
    # Also remove WAL and SHM files
    for suffix in ("-wal", "-shm"):
        p = db_path.with_name(db_path.name + suffix)
        if p.exists():
            os.remove(p)


# ---------------------------------------------------------------------------
# Outbox support (used from Ch02 onwards)
# ---------------------------------------------------------------------------

OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0
);
"""

ORDERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    items TEXT NOT NULL,
    status TEXT NOT NULL,
    total_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


async def insert_order(conn: aiosqlite.Connection, order_dict: dict) -> None:
    """Insert an order row."""
    await conn.execute(
        """INSERT INTO orders (order_id, customer_id, restaurant_id, items, status, total_cents, created_at, updated_at)
           VALUES (:order_id, :customer_id, :restaurant_id, :items, :status, :total_cents, :created_at, :updated_at)""",
        {
            **order_dict,
            "items": json.dumps(order_dict["items"]),
        },
    )


async def insert_outbox_event(conn: aiosqlite.Connection, event: DomainEvent) -> None:
    """Insert an event into the outbox table."""
    await conn.execute(
        """INSERT INTO outbox (event_id, event_type, aggregate_id, payload, created_at)
           VALUES (?, ?, ?, ?, ?)""",
        (event.event_id, event.event_type.value, event.aggregate_id, json.dumps(event.payload), event.timestamp.isoformat()),
    )


async def insert_order_with_outbox(conn: aiosqlite.Connection, order_dict: dict, event: DomainEvent) -> None:
    """Atomically insert an order AND its outbox event in a single transaction.

    This is the core of the transactional outbox pattern: the business write
    and the event write share the same database transaction. Either both
    succeed or neither does.
    """
    await insert_order(conn, order_dict)
    await insert_outbox_event(conn, event)
    await conn.commit()
