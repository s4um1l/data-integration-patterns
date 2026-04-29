# Data Integration Patterns

**You wrote to the database. Now how do you reliably tell other services about it?**

This is the question most tutorials skip. You have an orders database and a dozen downstream systems — billing, kitchen, driver matching, analytics, notifications. When a customer places an order, all of them need to know. If billing charges the customer but the kitchen never gets the order, you have an angry customer and a refund to process. If analytics misses 5% of orders, your dashboards lie.

This project teaches data integration patterns through a single evolving case study: **FoodDash**, a food delivery platform. Each chapter introduces a new pattern because the previous one breaks under a new requirement. You feel the pain, then learn the cure.

## The Story in Numbers

Every chapter runs the same benchmark — 1000 orders, 5% simulated failure rate, 3 downstream consumers — and measures the same metrics. The numbers tell the story:

```
Pattern                        Consistency   p50 Latency   What you pay
─────────────────────────────────────────────────────────────────────────
Ch01  Naive Dual Writes             ~95%        0.1ms      Nothing — and it shows
Ch02  Transactional Outbox          100%*       0.1ms      +1 write per order (stuck in DB)
Ch03  Polling Publisher             100%       ~250ms      Poll interval = latency floor
Ch04  CDC (Debezium model)          100%         6ms       Coupling to DB internals
Ch05  Event Sourcing                100%        0.2ms      No direct queries, replay cost
Ch06  CQRS                         100%**       0.2ms      Two models to maintain
Ch08  Idempotent Consumers          100%        0.3ms      Dedup table per consumer
Ch09  Saga (Orchestration)          ~87%        0.3ms      Compensation logic, state machine

  * write-side only   ** eventual consistency   *** multi-service success rate
```

95% consistency sounds fine until you do the math: at 50,000 orders/day, that's **2,500 customers with inconsistent state every day**. The jump from 95% to 100% requires architecture changes, not retry logic. That's what this project teaches.

## How to Read This

### Act 1: The Problem (Ch00–Ch01)

*"Your system is losing data and you can prove it."*

You learn why writing to a database and a message broker can never be atomic — and run a benchmark that measures exactly how many orders go missing.

### Act 2: Fixing the Write Side (Ch02–Ch04)

*"You can make writes reliable, but you pay in latency or complexity."*

The transactional outbox eliminates lost events. Polling publishes them. CDC does it faster. Each solution shifts the trade-off curve.

### Act 3: Rethinking the Model (Ch05–Ch07)

*"What if events were the truth, not a side effect?"*

Event sourcing flips the model: store events, derive state. CQRS separates reads from writes. Materialized views give you any query shape from one event stream.

### Act 4: Hardening (Ch08–Ch09)

*"Reliable delivery isn't enough — you need reliable processing."*

Idempotent consumers handle the duplicates that at-least-once delivery guarantees. Sagas coordinate multi-service transactions with compensation on failure.

### Act 5: Analytics & Synthesis (Ch10–Ch11)

*"Process the stream in real-time, then choose your patterns wisely."*

Stream processing turns event flows into windowed aggregations. The final chapter runs every benchmark live and produces a decision framework: which patterns for which constraints.

## Chapters

| # | Pattern | Run it |
|---|---|---|
| 00 | [The Dual-Write Problem](ch00_dual_write_problem/) | `uv run python -m ch00_dual_write_problem` |
| 01 | [Naive Dual Writes](ch01_naive_dual_writes/) | `uv run python -m ch01_naive_dual_writes` |
| 02 | [Transactional Outbox](ch02_transactional_outbox/) | `uv run python -m ch02_transactional_outbox` |
| 03 | [Polling Publisher](ch03_polling_publisher/) | `uv run python -m ch03_polling_publisher` |
| 04 | [Log-based CDC](ch04_log_based_cdc/) | `uv run python -m ch04_log_based_cdc` |
| 05 | [Event Sourcing](ch05_event_sourcing/) | `uv run python -m ch05_event_sourcing` |
| 06 | [CQRS](ch06_cqrs/) | `uv run python -m ch06_cqrs` |
| 07 | [Materialized Views](ch07_materialized_views/) | `uv run python -m ch07_materialized_views` |
| 08 | [Idempotent Consumers](ch08_idempotent_consumers/) | `uv run python -m ch08_idempotent_consumers` |
| 09 | [Saga Pattern](ch09_saga_pattern/) | `uv run python -m ch09_saga_pattern` |
| 10 | [Stream Processing](ch10_stream_processing/) | `uv run python -m ch10_stream_processing` |
| 11 | [Synthesis](ch11_synthesis/) | `uv run python -m ch11_synthesis` |

Chapters 03, 04, 05, 06, 08, and 09 include **failure recovery demos** — crash the system mid-stream, restart, verify zero data loss.

Each chapter also has a `visual.html` you can open directly in a browser.

## Production Hardening

The chapters teach patterns. These modules teach what breaks when you ship them:

| Module | The Problem | The Fix |
|---|---|---|
| [Snapshots](hardening/snapshots/) | Replaying 10K events to load one aggregate is O(n) and slow | Save state at version N, replay only events after N — 50x speedup |
| [Dead Letter Queue](hardening/dead_letter_queue/) | One poison message crashes the consumer, blocks the entire pipeline | Retry, then quarantine — pipeline keeps running, bad events are inspected |
| [Schema Evolution](hardening/schema_evolution/) | Adding a field to OrderPlaced breaks 6 months of historical events | Upcaster chain transforms old events on read — the store never changes |
| [Exactly-Once](hardening/exactly_once/) | At-least-once delivery means duplicates; at-most-once means loss | Idempotent producer + transactional consumer = 0 lost, 0 duplicated |
| [Backpressure](hardening/backpressure/) | Fast producer + slow consumer = unbounded queue growth = OOM | Bounded queues with block/drop/reject strategies — 280x less memory |

```bash
uv run python -m hardening              # all five
uv run python -m hardening.snapshots    # just one
```

## Production Demos (Docker)

The chapters use SQLite and in-memory queues. These demos use the real tools:

| Demo | What You'll See | Infrastructure |
|---|---|---|
| [CDC Debezium](production/cdc-debezium/) | Zero-code-change CDC from PostgreSQL WAL | PostgreSQL + Kafka + Debezium |
| [Outbox Kafka Connect](production/outbox-kafka-connect/) | Outbox pattern with automatic relay | PostgreSQL + Kafka Connect + Outbox SMT |
| [Saga Temporal](production/saga-temporal/) | Durable saga execution with web UI | Temporal server |
| [Streaming Kafka](production/streaming-kafka/) | Partitioned windowed aggregations | Kafka + consumer groups |

```bash
cd production/cdc-debezium && ./scripts/run-demo.sh
```

Requires Docker. Install production deps: `uv sync --group production`

## Getting Started

```bash
# Install (only dependency: aiosqlite)
uv sync

# Start at the beginning
uv run python -m ch00_dual_write_problem

# Or jump to any chapter
uv run python -m ch04_log_based_cdc

# Run the master benchmark across all chapters
uv run python -m ch11_synthesis

# Open a visualization
open ch01_naive_dual_writes/visual.html
```

## Tech Stack

- **Python 3.12+** with asyncio
- **SQLite** (stdlib) — no PostgreSQL, MySQL, or Kafka required for chapters
- **aiosqlite** — the only external dependency
- **uv** for package management

Every chapter is runnable independently with zero infrastructure setup. Production demos require Docker.
