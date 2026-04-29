"""Windowed stream processing using Kafka consumer groups.

Same concepts as Ch10 (tumbling windows, aggregations) but with real
Kafka for event transport. This demonstrates:
- Consumer group coordination
- Partition-based parallelism
- Offset management for at-least-once processing
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import defaultdict
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer

TOPIC = "fooddash.orders"
BOOTSTRAP_SERVERS = "localhost:9094"
GROUP_ID = "fooddash-stream-processor"
WINDOW_SIZE = 5.0  # 5-second tumbling windows


class TumblingWindowAggregator:
    """In-memory tumbling window keyed by restaurant_id.

    Mirrors the TumblingWindow from Ch10 but simplified for the
    Kafka demo -- we only track counts, not full event lists.
    """

    def __init__(self, size_seconds: float = WINDOW_SIZE) -> None:
        self.size = size_seconds
        # bucket_start -> restaurant_id -> count
        self._buckets: dict[float, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.total_windows_emitted = 0

    def _bucket_start(self, timestamp: float) -> float:
        return (timestamp // self.size) * self.size

    def add(self, restaurant_id: str, event_time: float) -> list[dict]:
        """Add an event and return any closed window results."""
        bucket = self._bucket_start(event_time)
        self._buckets[bucket][restaurant_id] += 1

        # Close buckets that are strictly before the current one
        results: list[dict] = []
        closed: list[float] = []
        for bstart in sorted(self._buckets.keys()):
            if bstart < bucket:
                for rid, count in self._buckets[bstart].items():
                    results.append({
                        "window_start": bstart,
                        "window_end": bstart + self.size,
                        "restaurant_id": rid,
                        "count": count,
                    })
                closed.append(bstart)

        for bstart in closed:
            del self._buckets[bstart]

        self.total_windows_emitted += len(results)
        return results

    def flush(self) -> list[dict]:
        """Force-close all remaining windows."""
        results: list[dict] = []
        for bstart in sorted(self._buckets.keys()):
            for rid, count in self._buckets[bstart].items():
                results.append({
                    "window_start": bstart,
                    "window_end": bstart + self.size,
                    "restaurant_id": rid,
                    "count": count,
                })
        self.total_windows_emitted += len(results)
        self._buckets.clear()
        return results


def _fmt_ts(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%H:%M:%S")


def _print_results(results: list[dict]) -> None:
    for r in results:
        start_s = _fmt_ts(r["window_start"])
        end_s = _fmt_ts(r["window_end"])
        print(
            f"  Window [{start_s} - {end_s}]: "
            f"restaurant_id={r['restaurant_id']}, count={r['count']}"
        )


async def process(timeout: int, max_count: int) -> None:
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v),
        key_deserializer=lambda k: k.decode() if k else None,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        aggregator = TumblingWindowAggregator()
        processed = 0
        start_time = time.time()
        last_msg_time = time.time()

        print(f"  Processor started (group={GROUP_ID}, timeout={timeout}s)")

        while True:
            # Check termination conditions
            elapsed = time.time() - start_time
            idle = time.time() - last_msg_time
            if elapsed > timeout:
                print(f"  Timeout reached ({timeout}s)")
                break
            if 0 < max_count <= processed:
                print(f"  Count limit reached ({max_count})")
                break
            # If we've been idle for 5s after processing at least one event,
            # assume the producer is done.
            if processed > 0 and idle > 5.0:
                print("  No new messages for 5s -- finishing")
                break

            result = await asyncio.wait_for(
                consumer.getmany(timeout_ms=1000, max_records=100),
                timeout=2.0,
            )

            for tp, messages in result.items():
                for msg in messages:
                    event = msg.value
                    restaurant_id = event.get("payload", {}).get("restaurant_id", "unknown")
                    event_time = event.get("simulated_ts", msg.timestamp / 1000)

                    window_results = aggregator.add(restaurant_id, event_time)
                    _print_results(window_results)

                    processed += 1
                    last_msg_time = time.time()

                    if processed % 100 == 0:
                        print(f"  Processed {processed} events")

        # Flush remaining windows
        final_results = aggregator.flush()
        if final_results:
            print("  Flushing remaining windows:")
            _print_results(final_results)

        print(f"\n  Summary: {processed} events, {aggregator.total_windows_emitted} window results")

    finally:
        await consumer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka stream processor")
    parser.add_argument("--timeout", type=int, default=30, help="Max runtime seconds")
    parser.add_argument("--count", type=int, default=0, help="Stop after N events (0=unlimited)")
    args = parser.parse_args()

    asyncio.run(process(args.timeout, args.count))


if __name__ == "__main__":
    main()
