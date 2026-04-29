"""Read clean domain events from Kafka -- routed by the Outbox Event Router SMT."""

from __future__ import annotations

import asyncio
import json
import signal
import sys
from pathlib import Path

from aiokafka import AIOKafkaConsumer

# Allow imports from project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

KAFKA_BOOTSTRAP = "localhost:9093"
TOPIC = "fooddash.events.Order"


async def consume() -> None:
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="outbox-demo-consumer",
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v) if v else None,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
    )

    await consumer.start()
    print(f"Consuming from '{TOPIC}' (Ctrl+C to stop)...\n")
    print(
        "NOTE: Events arrive as CLEAN domain events -- not raw CDC row changes.\n"
        "      The Outbox Event Router SMT extracts the payload and routes by\n"
        "      aggregate_type. Compare this to Ch03's polling publisher which\n"
        "      required custom Python code to poll and publish.\n"
    )

    count = 0
    try:
        async for msg in consumer:
            count += 1
            key = msg.key
            value = msg.value

            if value is None:
                # Tombstone events (deleted outbox rows) -- skip.
                continue

            # The SMT extracts the payload field as the Kafka value.
            # The key is the aggregate_id (order_id).
            event_type = value.get("event_type", "unknown")
            order_id = value.get("order_id", key or "unknown")
            total = value.get("total_cents", 0)
            items = value.get("items", [])
            items_summary = ", ".join(
                f"{it['name']} x{it['quantity']}" for it in items[:3]
            )
            if len(items) > 3:
                items_summary += f" (+{len(items) - 3} more)"

            print(
                f"  [{count}] event_type={event_type} | "
                f"order_id={order_id} | "
                f"${total / 100:.2f} | {items_summary}"
            )
    except asyncio.CancelledError:
        pass
    finally:
        await consumer.stop()
        print(f"\nConsumed {count} events total.")
        print(
            "\nComparison: Ch03 polling publisher vs Kafka Connect\n"
            "  - Ch03: Custom Python loop polls SQLite, publishes manually\n"
            "  - Here: Kafka Connect + Outbox SMT does it automatically\n"
            "  - No custom publisher code needed -- just configure the connector\n"
            "  - Scales horizontally with Connect workers\n"
            "  - Exactly-once semantics possible with Kafka transactions"
        )


def main() -> None:
    loop = asyncio.new_event_loop()

    # Handle Ctrl+C gracefully.
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: loop.stop())

    try:
        loop.run_until_complete(consume())
    except KeyboardInterrupt:
        pass
    finally:
        loop.close()


if __name__ == "__main__":
    main()
