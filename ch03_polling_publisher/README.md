# Chapter 03: Polling Publisher

## The Scene

The outbox table from Ch02 is working perfectly — every order has a matching event row. But those events are sitting in the database, unpublished. Billing isn't charging. Kitchen isn't cooking. The outbox is a parking lot full of cars that no one's driving.

You build the simplest possible relay: a background loop that polls the outbox table every 500ms, reads unpublished rows, sends them to the broker, and marks them as published.

```python
while True:
    rows = SELECT * FROM outbox WHERE published = 0 LIMIT 100
    for row in rows:
        broker.publish(row.event)
        UPDATE outbox SET published = 1 WHERE id = row.id
    sleep(poll_interval)
```

It works. But now you have a new question: how fast should you poll?

## The Pattern

```
  ┌─────────────────────────────────────────────┐
  │ Database (single transaction boundary)       │
  │  ┌──────────┐  ┌──────────┐                 │
  │  │ orders   │  │ outbox   │                 │
  │  │ table    │  │ table    │                 │
  │  └──────────┘  └────┬─────┘                 │
  └──────────────────────┼──────────────────────┘
                         │ poll every N ms
                         ▼
                 ┌───────────────┐
                 │   Polling     │
                 │   Publisher   │
                 └───────┬───────┘
                         │ publish
                         ▼
                 ┌───────────────┐
                 │    Broker     │
                 └───────┬───────┘
                    ┌────┼────┐
                    ▼    ▼    ▼
                Billing Kitchen Analytics
```

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Publisher loop + JSON serialization per event |
| Disk I/O | One SELECT per poll cycle (empty or not) + one UPDATE per event |
| Memory | Batch size controls memory usage (100 events default) |
| Network | One broker call per event |
| Latency | **Bounded by poll interval** — average latency ≈ interval/2 |
| **Key trade-off** | **Lower poll interval = lower latency BUT more DB load** |

## Running This Chapter

```bash
uv run python -m ch03_polling_publisher
```

Open `visual.html` for an interactive pipeline showing orders flowing through outbox → poll → broker → consumers.

## Benchmark Results

| Metric | 500ms Polling | 50ms Polling | Ch01 (Naive) |
|---|---|---|---|
| Consistency | ~100% | ~100% | ~95% |
| Lost events | 0 | 0 | ~50 |
| Latency p50 | ~250ms | ~25ms | ~0.1ms |
| Latency p99 | ~500ms | ~50ms | ~0.2ms |
| Poll cycles | Low | ~10x higher | N/A |
| Empty polls | Few | Many | N/A |

## What the Numbers Tell Us

**Consistency is solved.** Both polling configurations achieve near-perfect end-to-end consistency. The outbox + polling publisher pipeline eliminates the dual-write problem: every order that's in the database eventually reaches all consumers.

**The latency-load trade-off.** This is the fundamental tension of polling:
- 500ms polling → ~250ms average latency. Fine for analytics dashboards. Not great for "your order has been received" notifications.
- 50ms polling → ~25ms average latency. Responsive enough for most use cases. But 10x more database queries, most of them returning empty results.

**The scaling wall.** At FoodDash scale (50K orders/day), both configurations work. But imagine 5M orders/day — that's ~58 orders/second. With 50ms polling and batch size 100, the publisher can keep up. But the empty polls between bursts waste DB capacity. And with multiple publisher instances (for availability), you need coordination to prevent double-publishing.

**Comparison across chapters:**

| Pattern | Consistency | Latency | Complexity | DB Load |
|---|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | Minimal | Low |
| Ch02 Outbox | 100% (write) | N/A | Low | +1 write/order |
| Ch03 Poll 500ms | ~100% | ~250ms | Medium | Poll queries |
| Ch03 Poll 50ms | ~100% | ~25ms | Medium | 10x poll queries |

## Bridge to Next Chapter

Polling has a built-in inefficiency: it asks "anything new?" on a schedule, regardless of whether anything has actually changed. Most polls return empty results — wasted round-trips.

What if the database could **push** changes to us instead? In PostgreSQL, every committed write goes into the Write-Ahead Log (WAL). In MySQL, it's the binlog. What if we could read that log and turn each write into a change event automatically?

That's **Change Data Capture** — reading the database's own transaction log.

**→ Chapter 04: Log-based Change Data Capture (CDC)**
