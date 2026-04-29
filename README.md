# Data Integration Patterns

**Learn how to reliably get data out of a database and into other systems — without losing events or creating inconsistencies.**

This project teaches data integration patterns through a single evolving case study: **FoodDash**, a food delivery platform where an order placement must reliably trigger billing, kitchen prep, driver matching, analytics, and customer notifications.

Each chapter introduces a new pattern because the previous one breaks under a new reliability or scaling requirement. You feel the pain before learning the cure.

## The Question Most Tutorials Skip

> "I wrote to the database — how do I reliably tell other services about it?"

These patterns sit at the intersection of storage, messaging, and consistency.

## Chapters

| Chapter | Pattern | Key Insight |
|---|---|---|
| [Ch00](ch00_dual_write_problem/) | The Dual-Write Problem | You can't atomically write to two systems |
| [Ch01](ch01_naive_dual_writes/) | Naive Dual Writes | Measure the damage: ~5% inconsistency under failures |
| [Ch02](ch02_transactional_outbox/) | Transactional Outbox | Write the event in the same DB transaction |
| [Ch03](ch03_polling_publisher/) | Polling Publisher | Poll the outbox to publish — simple but adds latency |
| [Ch04](ch04_log_based_cdc/) | Log-based CDC | Read the DB's own change log — low latency, no polling |
| [Ch05](ch05_event_sourcing/) | Event Sourcing | Events ARE the source of truth, not a side effect |
| [Ch06](ch06_cqrs/) | CQRS | Separate write model from read model |
| [Ch07](ch07_materialized_views/) | Materialized Views | Build read-optimized projections from events |
| [Ch08](ch08_idempotent_consumers/) | Idempotent Consumers | Handle duplicates safely — at-least-once delivery |
| [Ch09](ch09_saga_pattern/) | Saga Pattern | Coordinate multi-service workflows with compensation |
| [Ch10](ch10_stream_processing/) | Stream Processing | Real-time windowing, joins, aggregations |
| [Ch11](ch11_synthesis/) | Synthesis | Decision framework + master benchmark comparison |

## The Trade-off Story

Every chapter runs the **same benchmark** (1000 orders, 5% failure rate, 3 consumers) and measures the same metrics: consistency rate, lost events, ghost events, duplicates, latency percentiles, and throughput. The numbers tell the story:

- **Ch01**: 95% consistency — 50 angry customers per 1000 orders
- **Ch03**: 99.9% consistency — but 500ms delivery latency
- **Ch04**: 99.9% consistency — 15ms latency, no polling cost
- **Ch06**: 100% consistency — but eventual, and two models to maintain

The final chapter collects all benchmark results into a master comparison table and explains when each pattern is the right choice.

## Running

```bash
# Install
uv sync

# Run any chapter
uv run python -m ch00_dual_write_problem
uv run python -m ch01_naive_dual_writes
# ... etc

# Run with visualization
uv run python -m ch01_naive_dual_writes --visual
```

## Tech Stack

- **Python 3.12+** with asyncio
- **SQLite** (stdlib) — no PostgreSQL, MySQL, or Kafka required
- **aiosqlite** — thin async wrapper (the only external dependency)
- **uv** for package management

Every chapter is runnable independently with zero infrastructure setup.
