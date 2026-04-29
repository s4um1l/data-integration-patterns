# Streaming Kafka -- Production Demo

This demo mirrors **Ch10 (Stream Processing)** but replaces the in-memory
`asyncio.Queue` transport with **Apache Kafka**, demonstrating how the same
windowed-aggregation concepts work in a real distributed system.

## What This Demonstrates

- **Tumbling-window aggregation** over a Kafka topic (5-second windows keyed
  by `restaurant_id`).
- **Consumer groups** for coordinated consumption across multiple instances.
- **Partition-based parallelism** -- the `fooddash.orders` topic has 3
  partitions so up to 3 consumers in the same group can process in parallel.
- **Offset management** -- Kafka tracks consumer progress, enabling at-least-once
  processing and replay from any offset.

## Architecture

```
┌──────────────┐        ┌─────────────────────────────────┐
│   Producer   │──────▶ │  Kafka (fooddash.orders topic)  │
│ (fake orders)│        │  3 partitions, keyed by          │
└──────────────┘        │  restaurant_id                   │
                        └──────────┬──────────────────────┘
                                   │
                        ┌──────────▼──────────────────────┐
                        │  Processor (consumer group)      │
                        │  - Reads events                  │
                        │  - 5s tumbling windows           │
                        │  - Counts orders per restaurant  │
                        │  - Emits window results          │
                        └─────────────────────────────────┘
```

## Running the Demo

```bash
# From the repository root:
bash production/streaming-kafka/scripts/run-demo.sh
```

The script will:
1. Start Zookeeper and Kafka via Docker Compose
2. Create the `fooddash.orders` topic (3 partitions)
3. Launch the stream processor in the background
4. Produce 500 order events
5. Wait for the processor to finish
6. Print a comparison table
7. Tear down containers

## Simulation vs Production Comparison

| Aspect            | Ch10 (In-memory)       | Production (Kafka)         |
|-------------------|------------------------|----------------------------|
| Event transport   | `asyncio.Queue`        | Kafka topics               |
| Partitioning      | None                   | 3 partitions               |
| Consumer groups   | None                   | Kafka consumer groups      |
| Offset mgmt      | Manual                 | Kafka offsets              |
| Scaling           | Single process         | Add consumers per partition|
| Throughput        | ~2M events/s (in-mem)  | Network-bound              |
| State             | In-memory              | Persistent (Kafka log)     |

## Why Kafka?

1. **Partitions for parallelism** -- Events with the same key (restaurant_id)
   always land in the same partition, preserving order per key while allowing
   parallel consumption across partitions.

2. **Consumer groups for scaling** -- Multiple processor instances can join the
   same consumer group. Kafka assigns partitions across members automatically.
   Adding a second processor doubles throughput (up to the partition count).

3. **Log retention for replay** -- Kafka retains events for a configurable
   period. A new consumer (or a reset consumer) can re-read the full history,
   enabling reprocessing, backfills, and exactly-once semantics with
   idempotent consumers.

## Files

| File | Purpose |
|------|---------|
| `docker-compose.yml` | Zookeeper + Kafka (ports 2183/9094 to coexist with other demos) |
| `app/producer.py` | Publishes fake order events to Kafka |
| `app/processor.py` | Consumes events, runs tumbling-window aggregation |
| `scripts/run-demo.sh` | End-to-end demo script |
