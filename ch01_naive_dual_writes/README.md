# Chapter 01: Naive Dual Writes

## The Scene

It's month 2 at FoodDash. The CTO asks: "How reliable is our order pipeline?" You don't know — nobody's measured it. So you build a test harness.

You simulate 1000 orders with the current architecture (write to DB, then publish event). You inject a 5% failure rate between the two operations — realistic for network hiccups, brief outages, and process restarts that happen in production.

Three downstream consumers listen: billing, kitchen, and analytics. The question: how many orders will be inconsistent?

The answer is worse than you expected.

## The Problem

```
  place_order():
      db.insert(order)          ← always succeeds in this demo
      ─── THE GAP ───           ← 5% chance of crash/timeout/network error
      broker.publish(event)     ← never reached if the gap kills us
```

The "gap" between the two writes is where data loss lives. Every failure in the gap produces a **lost event**: an order that exists in the database but that no downstream service knows about.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Negligible — two sequential calls |
| Memory | Minimal — no buffering or queuing |
| Disk I/O | One DB write per order |
| Network | One broker call per order (when it works) |
| Latency | Near-zero (~0.1ms) — direct call, no indirection |
| **Key constraint** | **No atomicity between DB and broker** |

## Running This Chapter

```bash
uv run python -m ch01_naive_dual_writes
```

Open `visual.html` in a browser for a live simulation of 1000 orders.

## Benchmark Results

| Metric | Value | Meaning |
|---|---|---|
| Consistency rate | ~95% | 1 in 20 orders has inconsistent state |
| Lost events | ~50 per 1000 | Orders in DB but never received by consumers |
| Ghost events | 0 | No events without DB writes (DB is written first) |
| Duplicate deliveries | 0 | No retry mechanism exists |
| Latency p50 | ~0.1ms | Direct call, no indirection |
| Throughput | High | No overhead beyond the two writes |

## What the Numbers Tell Us

**The good**: Latency is essentially zero. There's no queue, no polling, no relay process. The event goes straight from the order service to the broker. For the 95% of orders where nothing fails, everything is perfect.

**The bad**: 5% failure rate → ~5% inconsistency rate. That's not a coincidence — it's nearly 1:1. Every failure in the gap between DB and broker produces exactly one lost event.

**At FoodDash scale** (50,000 orders/day):
- ~2,500 lost events per day
- 2,500 customers charged but food never prepared, OR
- 2,500 orders prepared but never charged
- This is a company-ending reliability problem

**The pattern**: Naive dual writes give you **zero latency overhead** in exchange for **zero consistency guarantees** under failure. There is no middle ground — either the two writes both happen, or the second one is silently lost.

## Trade-offs vs. Ideal

| Dimension | Naive Dual Writes | What We Want |
|---|---|---|
| Consistency | ~95% under 5% failure | 99.9%+ |
| Latency | 0ms overhead | As low as possible |
| Complexity | 2 lines of code | Willing to pay more |
| Failure handling | Silent data loss | At worst, delayed delivery |
| Recovery | Manual reconciliation | Automatic |

## Bridge to Next Chapter

The insight: we can't make DB + broker atomic, but we CAN make DB + DB atomic. What if instead of publishing directly to the broker, we wrote the event to an **outbox table** in the same database transaction as the order?

The database transaction guarantees atomicity: either both the order AND the outbox row exist, or neither does. A separate process can then read the outbox and publish to the broker.

**→ Chapter 02: Transactional Outbox**
