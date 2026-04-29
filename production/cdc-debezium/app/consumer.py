"""Read change events from Kafka — published by Debezium, not by our code."""

from __future__ import annotations

import argparse
import asyncio
import json
import time

from aiokafka import AIOKafkaConsumer


TOPIC = "fooddash.public.orders"

OP_LABELS = {
    "c": "INSERT",
    "u": "UPDATE",
    "d": "DELETE",
    "r": "SNAPSHOT",
}


async def consume(count: int = 50, timeout: int = 30) -> None:
    """Consume up to *count* Debezium change events or until *timeout* seconds."""
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        group_id="cdc-demo-consumer",
        value_deserializer=lambda v: json.loads(v) if v else None,
        key_deserializer=lambda k: json.loads(k) if k else None,
    )

    await consumer.start()
    print(f"Listening on topic '{TOPIC}' (max {count} events, {timeout}s timeout) …\n")

    received = 0
    deadline = time.monotonic() + timeout

    try:
        while received < count and time.monotonic() < deadline:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                break

            batch = await consumer.getmany(timeout_ms=min(remaining_ms, 1000))
            for _tp, messages in batch.items():
                for msg in messages:
                    if msg.value is None:
                        continue  # tombstone

                    payload = msg.value
                    # Debezium envelope: {before, after, op, ...}
                    op = payload.get("op", "?")
                    after = payload.get("after") or {}
                    before = payload.get("before") or {}

                    order_id = after.get("order_id") or before.get("order_id") or "?"
                    status = after.get("status") or before.get("status") or "?"
                    op_label = OP_LABELS.get(op, op)

                    received += 1
                    print(f"  [{received:>3}/{count}] op={op_label:<8}  "
                          f"order={order_id}  status={status}")

                    if received >= count:
                        break

    finally:
        await consumer.stop()

    elapsed = timeout - max(0, deadline - time.monotonic())
    print(f"\nReceived {received} change events in {elapsed:.1f}s.")

    if received < count:
        print(f"  (timed out — expected {count}, got {received})")
    else:
        print("  All expected events received.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume Debezium CDC events from Kafka")
    parser.add_argument("--count", type=int, default=50, help="Number of events to wait for")
    parser.add_argument("--timeout", type=int, default=30, help="Seconds to wait before giving up")
    args = parser.parse_args()
    asyncio.run(consume(args.count, args.timeout))


if __name__ == "__main__":
    main()
