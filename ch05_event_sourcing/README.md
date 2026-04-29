# Chapter 05: Event Sourcing

## The Scene

Every pattern so far treated events as a **side effect** of state changes. We wrote the order row first, then tried to also emit an event. The entire series of chapters — naive dual writes, transactional outbox, polling publisher, CDC — was about one problem: keeping state and events in sync.

What if we eliminated that problem entirely?

In event sourcing, **events are the source of truth**. There is no "orders" table. Instead, we store an append-only log of everything that happened:

1. `OrderPlaced` (11:00:01) — customer placed an order
2. `PaymentProcessed` (11:00:03) — payment went through
3. `OrderConfirmed` (11:00:05) — restaurant accepted
4. `KitchenStarted` (11:00:06) — cooking began

The current state of an order is derived by replaying its events. Want to know the status? Load the stream and fold: `state = reduce(apply, events, initial_state)`.

There is no dual write problem because there is no dual write. Events are the **only** write. State is derived, not stored.

## The Pattern

```
  Command (PlaceOrder)
       │
       ▼
  ┌──────────────────────────┐
  │ Order Aggregate          │
  │  replay(events) → state  │
  │  command → new events    │
  └──────────┬───────────────┘
             │ append(stream_id, expected_version, events)
             ▼
  ┌──────────────────────────┐
  │ Event Store              │
  │  (append-only, immutable)│
  │                          │
  │  stream: ORD-001         │
  │    v1: OrderPlaced       │
  │    v2: OrderConfirmed    │
  │    v3: KitchenStarted    │
  │                          │
  │  stream: ORD-002         │
  │    v1: OrderPlaced       │
  │    ...                   │
  └──────────────────────────┘
             │
             │ load_all(from_position) — global ordered log
             ▼
  ┌──────────────────────────┐
  │ Read Model Builder       │
  │  (replay all events to   │
  │   build queryable state) │
  └──────────────────────────┘
```

### Key components:

- **Event Store** (`event_store.py`): Append-only SQLite store with optimistic concurrency. Events have a `stream_id` (the aggregate ID), a `version` (per-stream sequence), and a `global_position` (total ordering).
- **Order Aggregate** (`aggregates.py`): In-memory object rebuilt by replaying events. Command methods (`place_order`, `confirm_order`, `start_preparing`) produce new events — they never mutate state directly.
- **Optimistic concurrency**: `append(stream_id, expected_version, events)` rejects writes if the stream has been modified since the caller last read it. This prevents conflicting updates without locks.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Replay cost: O(n) per aggregate load, where n = events in stream |
| Disk I/O | Event store grows without bound (every state change is a new row) |
| Memory | Aggregate rebuilt in memory — size proportional to event count |
| Network | No broker needed for the write path (events go to the store) |
| Latency | Write: single append. Read: load stream + replay |
| **Key trade-off** | **Perfect consistency and audit trail vs. no direct queries** |

## Running This Chapter

```bash
uv run python -m ch05_event_sourcing
```

Open `visual.html` to see the event log on the left and derived state on the right. Click "Replay From Scratch" to watch state being rebuilt from events.

## Benchmark Results

| Metric | Value |
|---|---|
| Orders processed | 1,000 |
| Consistency | **100%** (by construction) |
| Lost events | 0 |
| Ghost events | 0 |
| Total events stored | ~1,666 (1,000 placed + ~333 confirmed + ~333 preparing) |
| Append latency p50 | ~0.3ms |
| Rebuild latency (avg) | ~0.3ms per order |
| Full replay (all events) | ~50ms for entire read model |

## What the Numbers Tell Us

**Consistency is 100% by construction.** There is no synchronization problem because events ARE the data. You cannot have a "lost event" — the event IS the write. You cannot have a "ghost event" — if it's in the store, it happened.

**Append latency is fast.** Writing an event is a single INSERT. No outbox, no trigger, no CDC reader in the pipeline.

**Rebuild latency is the cost.** Every time you want the current state of an order, you load and replay its events. For an order with 3 events, this is negligible. For an aggregate with 10,000 events (e.g., a long-running process), this becomes expensive. The solution is **snapshots** — periodically saving the derived state so you only replay events since the last snapshot.

**Full replay enables powerful capabilities:**
- Build a new read model retroactively (add a "revenue by restaurant" view without any schema migration)
- Fix a bug in a projection and replay from the beginning
- Audit: every state transition is recorded with a timestamp

**Full comparison across chapters:**

| Pattern | Consistency | p50 Latency | Audit Trail | Direct Queries | Complexity |
|---|---|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | None | Yes | Minimal |
| Ch02 Outbox | 100% (write) | N/A | Partial | Yes | Low |
| Ch03 Poll 50ms | 100% | ~250ms | Partial | Yes | Medium |
| Ch04 CDC | 100% | ~15ms | Row-level | Yes | Medium-High |
| **Ch05 Event Sourcing** | **100%** | **~0.3ms** | **Complete** | **No** | **Medium** |

## The Trade-offs

**What we gained:**
- Perfect consistency — events ARE the truth, no sync needed
- Complete audit trail — every state transition ever, with timestamps
- Temporal queries — replay to any point in time to see past state
- Replayability — build new read models from the event log retroactively
- Simpler write path — just append events, no outbox/CDC infrastructure

**What we paid:**
- **No direct queries.** You cannot `SELECT * FROM orders WHERE status = 'delivered'`. There is no orders table. To find delivered orders, you'd have to load every order's event stream, replay each one, and check the status. That's O(all events in the system) for a query that should be O(log n).
- **State rebuild latency.** Old aggregates with many events are expensive to load. Mitigation: snapshots.
- **Event store growth.** Every state change adds a row that is never deleted. A busy system accumulates events fast.
- **Schema evolution.** Events are immutable — you can't ALTER an event. When your event schema changes, you need upcasting (transforming old event shapes to new ones during replay).

## Bridge to Next Chapter

Event sourcing makes the **write side** elegant — append events, done. But the **read side** is painful. Common queries are impossible without replaying everything:

- "Show me all orders for customer X" — replay all streams, filter
- "How many orders are PREPARING right now?" — replay all streams, count
- "Revenue by restaurant this week?" — replay all streams, aggregate

The answer: maintain separate **read models** (projections) that subscribe to the event stream and build queryable, denormalized tables. The write path stores events. The read path queries projections. Different models for different concerns.

That's **CQRS: Command Query Responsibility Segregation**.

**-> Chapter 06: CQRS**
