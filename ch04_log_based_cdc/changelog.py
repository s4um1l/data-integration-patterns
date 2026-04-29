"""Change Data Capture via SQLite triggers.

In production CDC (Debezium + PostgreSQL/MySQL), the system reads the
database's transaction log (WAL/binlog) directly. Every committed write
becomes a change event automatically — zero application code changes.

SQLite doesn't expose its WAL for external reading, so we simulate CDC
using triggers. The concept is identical: every INSERT/UPDATE/DELETE on
the orders table automatically generates a change event.

    CREATE TRIGGER orders_insert_cdc AFTER INSERT ON orders
    BEGIN
        INSERT INTO changelog (table_name, operation, row_id, new_data, ...)
    END;

The changelog table IS the change log. The CDC reader tails it.
"""

from __future__ import annotations

import aiosqlite

CHANGELOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS changelog (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    table_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    row_id TEXT NOT NULL,
    old_data TEXT,
    new_data TEXT,
    captured_at TEXT NOT NULL DEFAULT (datetime('now'))
);
"""

# Triggers that automatically capture every change to the orders table.
# This simulates what Debezium does by reading the WAL/binlog.
CDC_TRIGGERS = """
CREATE TRIGGER IF NOT EXISTS orders_insert_cdc
AFTER INSERT ON orders
BEGIN
    INSERT INTO changelog (table_name, operation, row_id, new_data)
    VALUES ('orders', 'INSERT', NEW.order_id,
            json_object(
                'order_id', NEW.order_id,
                'customer_id', NEW.customer_id,
                'restaurant_id', NEW.restaurant_id,
                'items', NEW.items,
                'status', NEW.status,
                'total_cents', NEW.total_cents,
                'created_at', NEW.created_at,
                'updated_at', NEW.updated_at
            ));
END;

CREATE TRIGGER IF NOT EXISTS orders_update_cdc
AFTER UPDATE ON orders
BEGIN
    INSERT INTO changelog (table_name, operation, row_id, old_data, new_data)
    VALUES ('orders', 'UPDATE', NEW.order_id,
            json_object(
                'order_id', OLD.order_id,
                'status', OLD.status,
                'updated_at', OLD.updated_at
            ),
            json_object(
                'order_id', NEW.order_id,
                'customer_id', NEW.customer_id,
                'restaurant_id', NEW.restaurant_id,
                'items', NEW.items,
                'status', NEW.status,
                'total_cents', NEW.total_cents,
                'created_at', NEW.created_at,
                'updated_at', NEW.updated_at
            ));
END;

CREATE TRIGGER IF NOT EXISTS orders_delete_cdc
AFTER DELETE ON orders
BEGIN
    INSERT INTO changelog (table_name, operation, row_id, old_data)
    VALUES ('orders', 'DELETE', OLD.order_id,
            json_object(
                'order_id', OLD.order_id,
                'status', OLD.status
            ));
END;
"""


async def setup_cdc(conn: aiosqlite.Connection) -> None:
    """Install the changelog table and CDC triggers."""
    await conn.executescript(CHANGELOG_SCHEMA)
    await conn.executescript(CDC_TRIGGERS)
