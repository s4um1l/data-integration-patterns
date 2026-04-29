# Chapter 07: Materialized Views

## The Scene

One read model wasn't enough. The restaurant team needs orders per restaurant. Finance needs hourly revenue. Operations needs orders by status. Each team has different query patterns, different performance requirements, and different data shapes.

The solution: **materialized views** — multiple independent projections, all built from the same event stream. Each projection subscribes to events and maintains its own denormalized, query-optimized table. Need a new view? Replay historical events. No schema migration, no backfill script, no ETL pipeline.

## The Pattern

```
  Event Store (single source of truth)
       │
       │ load_all(from_position)
       │
       ├──────────────────┬───────────────────┬──────────────────┐
       ▼                  ▼                   ▼                  ▼
  ┌──────────┐     ┌──────────────┐    ┌──────────────┐   ┌──────────┐
  │ Orders   │     │ Restaurant   │    │ Hourly       │   │ Top      │
  │ By       │     │ Dashboard    │    │ Revenue      │   │ Customers│
  │ Status   │     │              │    │              │   │ (new!)   │
  └──────────┘     └──────────────┘    └──────────────┘   └──────────┘
   status→count     rest_id→orders     hour→revenue       cust→spent
                    rest_id→revenue
```

### Key components:

- **Event Store** (`projections.py`): Inline simplified append-only store (self-contained, no ch05 imports). Events have `stream_id`, `version`, and `global_position`.
- **Projections** (`projections.py`): Four independent read models:
  - `OrdersByStatus` — dashboard counters (placed: 667, confirmed: 0, preparing: 167, ...)
  - `RestaurantDashboard` — orders and revenue per restaurant
  - `HourlyRevenue` — revenue aggregated by hour bucket
  - `TopCustomers` — spending per customer (built retroactively from historical events)
- **Rebuilder** (`rebuilder.py`): `rebuild_projection()` replays ALL events from the store into a projection. Drop the view, replay, done.

### The killer feature: retroactive projections

The `TopCustomers` projection doesn't exist when the benchmark starts. After 1000 orders are placed and processed by the first three projections, we create `TopCustomers` and replay the entire event log. The result: a fully populated customer ranking, built from events that were never intended for this use case.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Each event processed by N projections = O(N) per event |
| Disk I/O | One table per projection + event store = (N+1) tables |
| Memory | Projections are stateless processors — low memory per projection |
| Network | No broker in this demo (synchronous); in production, async consumers |
| Latency | Write: event append. Read: direct table query (fast) |
| **Key trade-off** | **Multiple optimized read models vs. storage cost and eventual consistency** |

## Running This Chapter

```bash
uv run python -m ch07_materialized_views
```

Open `visual.html` to see four projection cards updating from a single event stream. Click "Rebuild Projections" to clear all views and replay from the event log. Click "+ New Projection" to build a brand new view from historical events.

## Benchmark Results

| Metric | Value |
|---|---|
| Orders processed | 1,000 |
| Consistency | **100%** (by construction) |
| Lost events | 0 |
| Projections built | 4 (3 live + 1 retroactive) |
| Projection lag p50 | <0.1ms (synchronous in demo) |
| Query latency avg | <0.1ms |
| Rebuild time | ~100-300ms per projection (1,600+ events) |

## What the Numbers Tell Us

**Projections are cheap.** Processing an event through a projection is a single SQL upsert. The per-event cost is negligible. The per-projection cost is one table and one consumer.

**Queries are fast.** Each projection maintains a pre-computed, indexed table. `SELECT * FROM orders_by_status` is O(1) — no event replay, no aggregation at query time.

**Rebuilds are practical.** Replaying ~1,600 events through a projection takes 100-300ms. For production systems with millions of events, you'd use checkpointing (save the last processed position) and only replay new events.

**Retroactive views are the superpower.** Want to know customer spending patterns? Don't write a migration. Don't build an ETL pipeline. Write a projection class, point it at the event store, press play. The data was always there — you just hadn't asked the question yet.

**Full comparison across chapters:**

| Pattern | Consistency | p50 Latency | Read Models | Direct Queries | Complexity |
|---|---|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | 0 | Yes | Minimal |
| Ch02 Outbox | 100% (write) | N/A | 0 | Yes | Low |
| Ch03 Poll 50ms | 100% | ~250ms | 0 | Yes | Medium |
| Ch04 CDC | 100% | ~15ms | 0 | Yes | Medium-High |
| Ch05 Event Sourcing | 100% | ~0.3ms | 0 | No | Medium |
| Ch06 CQRS | 100% | <1ms | 1 | Yes (read side) | Medium |
| **Ch07 Mat. Views** | **100%** | **<0.1ms** | **4** | **Yes** | **Medium** |

## The Trade-offs

**What we gained:**
- Multiple read models from one event stream
- Each projection is independently rebuildable (drop + replay)
- Retroactive projection creation — new views from historical events
- Query-optimized tables for each use case (no joins, no aggregation at read time)
- Projections are disposable — bugs in a projection? Fix the code, rebuild from events

**What we paid:**
- More storage (one table per projection, plus the event store)
- Eventual consistency (projections lag behind the event store)
- Projection code must correctly handle every relevant event type
- Rebuild time grows linearly with event count
- N projections = N times the event processing work

## Bridge to Next Chapter

We can build any read model we want. But there's a subtle problem lurking in production: **at-least-once delivery**.

In a real system, the event bus (Kafka, RabbitMQ, etc.) guarantees at-least-once delivery, not exactly-once. That means our projections WILL see duplicate events. What happens if the billing projection processes the same `OrderPlaced` twice? Revenue doubles. The restaurant dashboard shows phantom orders.

We need consumers that can handle duplicates safely — processing the same event twice must produce the same result as processing it once.

**-> Chapter 08: Idempotent Consumers**
