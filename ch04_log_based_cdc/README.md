# Chapter 04: Log-based Change Data Capture (CDC)

## The Scene

The polling publisher (Ch03) is running smoothly. But looking at the metrics, you notice something: 80% of poll cycles return zero rows. The database is being asked "anything new?" twenty times per second, and sixteen of those times the answer is "no."

You know that the database already tracks every change — PostgreSQL writes to the WAL, MySQL writes to the binlog. What if you could just read that log? Every committed write would become a change event automatically. No outbox table, no polling, no application code changes.

That's Change Data Capture: turning the database's own transaction log into an event stream.

## The Pattern

```
  Application writes normally — no outbox, no special code
       │
       ▼
  ┌──────────────────────────────┐
  │ Database                      │
  │  ┌──────────┐  ┌───────────┐ │
  │  │ orders   │  │ changelog │ │  ← trigger captures
  │  │ table    │──│ (WAL sim) │ │    every change
  │  └──────────┘  └─────┬─────┘ │
  └───────────────────────┼──────┘
                          │ CDC reader tails the log
                          ▼
                  ┌───────────────┐
                  │    Broker     │
                  └───────┬───────┘
                     ┌────┼────┐
                     ▼    ▼    ▼
                 Billing Kitchen Analytics
```

In production, **Debezium** reads the WAL/binlog directly — no triggers needed. In this demo, SQLite triggers simulate the same behavior.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Trigger overhead per write (~negligible). CDC reader parsing |
| Disk I/O | Changelog table grows (similar to WAL retention in production) |
| Memory | CDC reader tracks sequence position only |
| Network | One broker call per change event |
| Latency | **Near-real-time** — trigger fires within the same transaction |
| **Key trade-off** | **Zero app code changes vs. coupling to DB internals** |

## Running This Chapter

```bash
uv run python -m ch04_log_based_cdc
```

Open `visual.html` to see INSERT/UPDATE/DELETE operations flowing through the changelog to consumers.

## Benchmark Results

| Metric | Ch03 Poll 50ms | Ch04 CDC | Change |
|---|---|---|---|
| Consistency | ~100% | ~100% | Same |
| Lost events | 0 | 0 | Same |
| Latency p50 | ~250ms | ~15ms | **16x lower** |
| App code changes | Outbox + publisher | **None** | Eliminated |
| Captures UPDATEs | No | **Yes** | New capability |
| DB coupling | Low | **High** | Cost |

## What the Numbers Tell Us

**The latency breakthrough.** CDC delivers events within milliseconds of the commit, not hundreds of milliseconds. The polling publisher's latency floor (half the poll interval) is gone.

**Zero application code changes.** The application just writes to the orders table normally. No outbox INSERT, no transaction wrapping, no publisher process. The database itself is the event source.

**Captures all operations.** Unlike the outbox pattern (which only captures what you explicitly write), CDC captures INSERT, UPDATE, and DELETE. This means you can detect status changes, cancellations, and data corrections automatically.

**The cost is coupling.** CDC ties you to database internals:
- In production: Debezium must understand WAL format (which can change between PostgreSQL versions)
- Change events are row-level (column diffs), not domain-level (OrderPlaced, OrderConfirmed) — you need transformation
- Operational complexity: running and monitoring a Debezium connector cluster

**Full comparison across chapters:**

| Pattern | Consistency | p50 Latency | App Changes | DB Coupling | Complexity |
|---|---|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | None | None | Minimal |
| Ch02 Outbox | 100% (write) | N/A | Outbox INSERT | None | Low |
| Ch03 Poll 500ms | 100% | ~3000ms | Outbox + pub | None | Medium |
| Ch03 Poll 50ms | 100% | ~250ms | Outbox + pub | None | Medium |
| Ch04 CDC | 100% | ~15ms | **None** | **High** | Medium-High |

## Bridge to Next Chapter

Every pattern so far treats events as a **side effect** of state changes. We store the current state (the order row) and derive events from changes to that state.

But what if we flipped this model? What if events were the **primary data**, and the current state was derived by replaying those events?

Instead of storing "Order #4821 is CONFIRMED", we'd store:
1. OrderPlaced (11:00:01)
2. PaymentProcessed (11:00:03)
3. OrderConfirmed (11:00:05)

The current state is just `replay(events)`. The event log is the source of truth.

**→ Chapter 05: Event Sourcing**
