# Chapter 02: Transactional Outbox

## The Scene

After the Ch01 disaster — 50 lost events per 1000 orders, 2,500 angry customers per day at scale — you sit down to think. The problem is clear: writing to two systems (database + broker) can't be atomic. But writing to one system CAN be.

What if you didn't publish to the broker at all during order placement? Instead, write the event to an **outbox table** in the same database, in the same transaction as the order itself.

```sql
BEGIN TRANSACTION;
    INSERT INTO orders (...);       -- the business data
    INSERT INTO outbox (...);       -- the event, to be published later
COMMIT;
```

The database guarantees: either both rows exist, or neither does. The dual-write problem is solved — at the write side, at least.

## The Pattern

```
  place_order():
      BEGIN TRANSACTION
      ├── INSERT INTO orders (...)    ← business data
      ├── INSERT INTO outbox (...)    ← event to publish later
      COMMIT

  One database. One transaction. Atomic.
```

The outbox table looks like:

```sql
CREATE TABLE outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0
);
```

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Minimal — one extra INSERT per order |
| Disk I/O | +1 write per order (outbox INSERT). With WAL mode, this is efficient |
| Memory | Outbox table grows until a publisher reads it |
| Network | Zero — no broker call during order placement |
| Latency | ~0.1ms — same as Ch01, just one more local INSERT |
| **Key constraint** | **Events are stuck in the outbox — no publisher yet** |

## Running This Chapter

```bash
uv run python -m ch02_transactional_outbox
```

Open `visual.html` to see orders and outbox events appearing atomically.

## Benchmark Results

| Metric | Ch01 (Naive) | Ch02 (Outbox) | Change |
|---|---|---|---|
| Write consistency | ~95% | **100%** | Fixed |
| Lost events | ~50/1000 | **0** | Eliminated |
| Ghost events | 0 | **0** | Same |
| E2E delivery | Yes (lossy) | **No** | Regression! |
| Latency | ~0.1ms | ~0.1ms | Same |
| Extra writes | 0 | +1/order | Cost |

## What the Numbers Tell Us

**The breakthrough**: Write-side consistency jumps from 95% to 100%. Every order in the database has a matching outbox event. Zero lost events, zero ghost events. The database transaction eliminates the gap that caused all the failures in Ch01.

**The cost**: One extra INSERT per order. With SQLite in WAL mode, this adds negligible overhead because both INSERTs are in the same transaction and hit the same WAL file.

**The catch**: Events are stuck in the outbox. No downstream consumer knows about any order. We've solved the "write safely" problem but not the "deliver reliably" problem. The outbox table will grow forever unless something reads it.

**The trade-off**: We gained perfect write atomicity by giving up direct broker publishing. The events are safe (they can't be lost — they're in the same transaction as the order) but they're not delivered yet.

## Bridge to Next Chapter

The outbox table is full of unpublished events. We need a process that:
1. Polls the outbox for rows where `published = 0`
2. Publishes each event to the broker
3. Marks the row as `published = 1`

This is the **Polling Publisher** pattern.

**→ Chapter 03: Polling Publisher**
