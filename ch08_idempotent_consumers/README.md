# Chapter 08: Idempotent Consumers

## The Scene

At-least-once delivery means duplicates. Your billing consumer just charged a customer twice for the same order. The restaurant dashboard shows phantom revenue. The analytics pipeline double-counted 10% of yesterday's orders.

In any real message broker (Kafka, RabbitMQ, SQS), at-least-once is the default guarantee. Exactly-once is either unavailable or prohibitively expensive. Duplicates aren't a bug — they're a **guarantee**.

The fix: make consumers **idempotent**. Processing an event twice must produce the same result as processing it once.

## The Pattern

```
  Event Stream (with duplicates from at-least-once delivery)
       │
       │  evt-001  evt-002  evt-002  evt-003  evt-003  evt-003  evt-004
       │                     ^^^               ^^^      ^^^
       │                   duplicate         duplicates
       │
       ├───────────────────────────────┬──────────────────────────────────┐
       ▼                               ▼                                  ▼
  ┌──────────────┐              ┌──────────────┐               ┌──────────────┐
  │ Naive        │              │ Dedup Table  │               │ Version      │
  │ Consumer     │              │ Consumer     │               │ Tracker      │
  │              │              │              │               │              │
  │ Process ALL  │              │ CHECK dedup  │               │ CHECK seq#   │
  │ events       │              │ PROCESS if   │               │ PROCESS if   │
  │ (WRONG)      │              │  new         │               │  newer       │
  │              │              │ MARK done    │               │ ADVANCE seq  │
  └──────────────┘              │ (one tx)     │               └──────────────┘
                                └──────────────┘
  Total: $11,000                Total: $10,000                 Accepted: 1000
  (overcharged!)                (correct!)                     Rejected: 150
```

### Three deduplication strategies:

1. **DeduplicationTable** (`dedup.py`): Generic strategy. SQLite table stores `(consumer_name, event_id)` pairs. Before processing, check if the event_id exists. After processing, INSERT. The check + process + mark all happen in the same transaction — no gap for duplicates.

2. **VersionTracker** (`dedup.py`): Per-stream strategy. Tracks the last processed `sequence_number` per stream. Only processes events where `sequence_number > last_processed`. Also rejects out-of-order events.

3. **NaturalIdempotency** (`dedup.py`): Domain-specific strategy. Some operations are naturally idempotent — `SET status = 'confirmed'` produces the same result whether applied once or ten times. No extra infrastructure needed, but requires careful domain modeling.

### Consumer implementations:

- **NaiveConsumer** (`consumer.py`): Processes everything, no dedup. Demonstrates the double-counting problem.
- **IdempotentConsumer** (`consumer.py`): Uses DeduplicationTable for safe duplicate handling.
- **BillingConsumer** (`consumer.py`): Concrete billing example. Without dedup: double-charge. With dedup: safe.

### The critical rule:

The dedup table **check + process + mark must be in the same transaction**. If you check in one transaction, process in another, and mark in a third, a crash between process and mark re-opens the duplicate window. The whole point of the dedup table is that it's atomically updated with the business operation.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | One extra DB lookup per event (dedup check) |
| Disk I/O | Dedup table: one read + one write per event |
| Memory | Dedup table grows with event count (needs periodic cleanup) |
| Network | No additional network calls for dedup |
| Latency | Sub-millisecond overhead per event |
| **Key trade-off** | **Duplicate safety vs. one extra DB round-trip per event** |

## Running This Chapter

```bash
uv run python -m ch08_idempotent_consumers
```

Open `visual.html` to see a side-by-side comparison of naive vs. idempotent consumers processing the same event stream with duplicates.

## Benchmark Results

| Metric | Value |
|---|---|
| Orders processed | 1,000 |
| Duplicate rate | ~10% (at-least-once delivery simulation) |
| Naive overcharge | ~10% of total revenue |
| Idempotent overcharge | $0.00 |
| Dedup table size | 1,000 rows (one per unique event) |
| Dedup overhead | <0.1ms per event |
| Consistency | **100%** |

## What the Numbers Tell Us

**Duplicates are not rare.** With a 10% duplicate rate (conservative for production systems), the naive consumer over-bills by ~10% of total revenue. In a system processing $1M/day, that's $100K in phantom charges.

**Dedup is cheap.** One SQLite lookup + one insert per event adds sub-millisecond overhead. The dedup table for 1,000 events is 1,000 rows — trivial.

**The transaction boundary is everything.** Check-then-process-then-mark in separate transactions is almost as bad as no dedup. The gap between "process" and "mark" is exactly where duplicates sneak in after a crash.

**Three strategies serve different needs:**
- Dedup table: generic, works everywhere, small storage cost
- Version tracker: per-stream, also catches out-of-order, but stream-specific
- Natural idempotency: free, but requires domain operations that are inherently safe to repeat

**Full comparison across chapters:**

| Pattern | Consistency | Dup-Safe | p50 Latency | Key characteristic |
|---|---|---|---|---|
| Ch01 Naive | ~95% | No | ~0ms | Fast but lossy |
| Ch02 Outbox | 100% (write) | No | N/A | Write-side only |
| Ch03 Poll 50ms | 100% | No | ~250ms | Reliable but laggy |
| Ch04 CDC | 100% | No | ~15ms | Low latency, DB tied |
| Ch05 Event Sourcing | 100% | No | ~0.3ms | Events ARE the truth |
| Ch06 CQRS | 100% | No | <1ms | Separate read/write |
| Ch07 Mat. Views | 100% | No | <0.1ms | Multiple read models |
| **Ch08 Idempotent** | **100%** | **Yes** | **<0.1ms** | **Duplicates handled** |

## The Trade-offs

**What we gained:**
- Safe at-least-once delivery (no double-charges, no phantom revenue)
- Three strategy options to match different domains and requirements
- Consumers are resilient to broker retries, replays, and network hiccups
- Billing accuracy guaranteed despite duplicate delivery

**What we paid:**
- One extra DB read + write per event (dedup table strategy)
- Dedup table grows with event count (needs periodic cleanup / TTL)
- Version tracker rejects out-of-order events (may lose late-arriving events)
- Natural idempotency requires careful domain-specific design

## Bridge to Next Chapter

Our consumers handle duplicates safely now. But what about multi-step workflows? When an order requires payment processing, kitchen preparation, and driver assignment — and any step can fail — we need a way to coordinate these steps and compensate on failure.

A distributed transaction across services, but without two-phase commit or distributed locks.

**-> Chapter 09: Sagas**
