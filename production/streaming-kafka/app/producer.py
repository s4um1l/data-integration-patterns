"""Publish order events to Kafka -- simulating a real event source."""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time

from aiokafka import AIOKafkaProducer

from fooddash.domain import fake_order, order_placed_event

TOPIC = "fooddash.orders"
BOOTSTRAP_SERVERS = "localhost:9094"

# Use a fixed pool of restaurant IDs so the windowed aggregation is meaningful.
RESTAURANT_IDS = [f"rest_{i:04d}" for i in range(20)]


async def produce(count: int, delay_ms: int) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode() if k else None,
    )
    await producer.start()
    try:
        # Spread simulated timestamps across several 5-second windows
        # so the processor has meaningful buckets to aggregate.
        base_ts = time.time()

        for i in range(1, count + 1):
            order = fake_order()
            # Override restaurant_id with one from our fixed pool
            order.restaurant_id = random.choice(RESTAURANT_IDS)

            event = order_placed_event(order, sequence=i)

            # Simulate timestamps spread across time windows (like Ch10)
            simulated_offset = (i / count) * 60  # spread over ~60 seconds
            event_dict = event.to_dict()
            event_dict["simulated_ts"] = base_ts + simulated_offset

            await producer.send_and_wait(
                TOPIC,
                value=event_dict,
                key=order.restaurant_id,
            )

            if i % 100 == 0:
                print(f"  Produced {i}/{count} events")

            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000)

        print(f"  Done: produced {count} events to {TOPIC}")
    finally:
        await producer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka order event producer")
    parser.add_argument("--count", type=int, default=1000, help="Number of events")
    parser.add_argument("--delay-ms", type=int, default=10, help="Delay between events (ms)")
    args = parser.parse_args()

    asyncio.run(produce(args.count, args.delay_ms))


if __name__ == "__main__":
    main()
