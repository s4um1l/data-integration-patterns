# Chapter 06: CQRS (Command Query Responsibility Segregation)

## The Scene

Event sourcing (Ch05) solved consistency: events ARE the data, so there's no dual-write problem. But it made reads painful. Want all delivered orders? Replay every order's event stream. Count by status? Replay everything, filter, count. That's O(all events) for queries that should be O(log n).

CQRS splits the **write model** (event store) from the **read model** (materialized projections). Commands append events to the store. Queries hit denormalized tables that subscribe to those events and stay up to date. Each side is optimized for its job.

## The Pattern

```
  Command (PlaceOrder)               Query (GetOrder, GetByStatus)
       |                                      |
       v                                      v
  +-----------------+               +-------------------+
  | Command Handler |               | Read Model        |
  | - validate      |               | (orders_view)     |
  | - load aggregate|               | - indexed SELECT  |
  | - append events |               | - denormalized    |
  +---------+-------+               +-------------------+
            |                                 ^
            v                                 |
  +-----------------+      event bus     +----+----+
  | Event Store     | =================>| Projection|
  | (ch06.db)       |  (InMemoryBroker) | Sync     |
  | append-only     |                   | (updates |
  +-----------------+                   |  read DB)|
                                        +----------+
                                              |
                                              v
                                        +----------+
                                        | Read DB  |
                                        |(ch06_read|
                                        |  .db)    |
                                        +----------+
```

### Key components:

- **Command Side** (`command_side.py`): `CommandHandler` validates commands (`PlaceOrder`, `ConfirmOrder`, `StartPreparing`), loads aggregates from the event store, appends new events, and publishes them to the broker.
- **Query Side** (`query_side.py`): `ReadModelProjection` maintains denormalized SQLite tables (`orders_view`, `orders_by_status`) with indexed query methods (`get_order`, `get_orders_by_status`, `get_order_count`).
- **Sync** (`sync.py`): `ProjectionSync` subscribes to broker events and feeds them into the read model, tracking the lag between write and read sides.
- **Event Store**: Inline simplified version of Ch05's store (no cross-chapter imports). Append-only with optimistic concurrency.

### Two databases, two purposes:

| Database | Purpose | Optimized for |
|---|---|---|
| `ch06.db` | Event store (write model) | Append-only writes, stream loading |
| `ch06_read.db` | Read model (projection) | Indexed queries, denormalized views |

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Projection must process every event (but cheap: simple UPSERTs) |
| Disk I/O | Two databases instead of one (but each is smaller/simpler) |
| Memory | Projection sync runs as a background consumer |
| Network | Event bus between write and read sides |
| Latency | Writes: single append. Reads: indexed SELECT (fast) |
| **Key trade-off** | **Fast reads + fast writes, but eventual consistency** |

## Running This Chapter

```bash
uv run python -m ch06_cqrs
```

Open `visual.html` to see the split view: command side (event store) on the left, query side (read model) on the right, with sync arrows and a lag indicator in the middle.

## Benchmark Results

| Metric | Value |
|---|---|
| Orders processed | 1,000 |
| Consistency | **100%** (events are the truth) |
| Lost events | 0 |
| Ghost events | 0 |
| Total events stored | ~1,666 |
| Write latency p50 | ~0.3ms (append to event store) |
| Read latency (projection) | ~0.02ms (indexed SELECT) |
| Read latency (replay) | ~0.3ms (load stream + rebuild) |
| Read speedup | ~15x faster via projection |
| Projection lag avg | <1ms (in-process broker) |

## What the Numbers Tell Us

**Writes are unchanged** — appending events is still a single INSERT, same as Ch05. The command handler adds validation and broker publishing, but the core write is identical.

**Reads are dramatically faster.** Instead of loading an event stream and replaying it (O(events per order)), we do an indexed SELECT on a denormalized table (O(log n)). For status queries ("all preparing orders"), the difference is even larger: one indexed query vs. replaying every order in the system.

**The cost is eventual consistency.** The read model lags behind the write model. In this benchmark (in-process broker), the lag is sub-millisecond. In production with Kafka, expect 10-100ms. The system is always *eventually* consistent — the read model will catch up — but a query immediately after a write might return stale data.

**Write throughput increases** because reads and writes use separate databases. The event store handles writes without contention from read queries. The read DB handles queries without blocking writes. Each can be scaled independently.

## Full Comparison

| Pattern | Consistency | Read Latency | Direct Queries | Write/Read Independent |
|---|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | Yes | No |
| Ch02 Outbox | 100% (write) | N/A | Yes | No |
| Ch03 Poll 50ms | 100% | ~250ms | Yes | No |
| Ch04 CDC | 100% | ~15ms | Yes | No |
| Ch05 Event Sourcing | 100% | ~0.3ms (replay) | No | No |
| **Ch06 CQRS** | **100%** | **~0.02ms** | **Yes** | **Yes** |

## The Trade-offs

**What we gained:**
- Fast reads via denormalized projections (indexed SELECTs, not event replay)
- Write/read independence — scale each side separately
- Multiple read models from the same event stream (add a "revenue by restaurant" view without touching the write side)
- Still 100% consistent — events remain the source of truth

**What we paid:**
- **Eventual consistency.** Reads may be slightly behind writes. Must design UIs and APIs to tolerate this.
- **More moving parts.** Projection sync, separate read database, event bus.
- **Projection maintenance.** Every new event type needs a handler. A bug in the projection means stale read data.
- **Rebuild cost.** If the projection gets corrupted, you replay all events from scratch.

## Bridge to Next Chapter

One read model isn't enough. What about "orders by restaurant"? "Driver earnings"? "Revenue by hour"? Each needs its own projection, subscribing to the same event stream.

And what happens when a business process spans multiple aggregates? Placing an order involves the Order, Payment, Kitchen, and Driver services. If the kitchen rejects the order, the payment must be refunded. This cross-aggregate coordination requires more than events and projections.

That's the world of **Sagas / Process Managers**.

**-> Chapter 07: Sagas / Process Managers**
