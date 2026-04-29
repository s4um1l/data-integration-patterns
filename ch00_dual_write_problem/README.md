# Chapter 00: The Dual-Write Problem

## The Scene

It's your first week at FoodDash, a food delivery startup processing 50,000 orders per day. The architecture looks straightforward: when a customer places an order, the Order Service saves it to the database, then calls the Billing Service, Kitchen Service, Driver Service, Analytics Service, and Notification Service.

Then you see the Slack channel: `#order-incidents`. Three messages today:

> "Customer charged $47.20 but restaurant says they never got the order"
> "Driver assigned to order #8812 but that order doesn't exist in the DB"
> "Analytics dashboard shows 49,847 orders yesterday but billing processed 49,902"

You dig into the code. The Order Service does this:

```python
await db.insert(order)          # Step 1: write to database
await broker.publish(event)     # Step 2: publish event
```

Two writes. Two systems. No atomicity between them.

## The Problem

```
  Your Application
       │
       ├──── Write ────→ [ Database ]     ← System A
       │
       └──── Publish ──→ [ Broker ]       ← System B
```

There is no atomic operation that spans both your database and your message broker. They are independent systems with independent failure modes. Between the two writes, anything can happen:

| What happens | DB state | Broker state | Result |
|---|---|---|---|
| Both succeed | ✓ Order saved | ✓ Event published | Consistent |
| DB succeeds, broker fails | ✓ Order saved | ✗ No event | **Lost event** — order exists but no one knows |
| Broker succeeds, DB fails | ✗ No order | ✓ Event published | **Ghost event** — services act on non-existent order |
| Both fail | ✗ No order | ✗ No event | Safe — retry the whole thing |

The dangerous cases are the middle two: **partial success**. And you can't prevent them with try/catch, retries, or "being careful." They are a mathematical consequence of writing to two independent systems without a coordination protocol.

## Systems Constraints

| Constraint | Why It Matters |
|---|---|
| No distributed transactions | 2PC across DB + broker is fragile, slow, and most brokers don't support it |
| Process crashes | Your process can die between step 1 and step 2 |
| Network partitions | You can reach the DB but not the broker (or vice versa) |
| Ordering | Even if both succeed, consumers may see events in unexpected order |

## Running This Chapter

```bash
uv run python -m ch00_dual_write_problem
```

Open `visual.html` in a browser for an interactive animation of the three failure modes.

## Key Takeaway

The dual-write problem isn't a bug — it's a **constraint**. You cannot make two writes to two different systems atomic without additional infrastructure. The rest of this book is about the patterns that solve this problem, each with different trade-offs.

## Bridge to Next Chapter

OK, so dual writes are theoretically unsafe. But how bad is it in practice? If our failure rate is 5%, how many customers get hurt?

**Chapter 01** implements the naive approach, runs 1000 orders with simulated failures, and measures exactly how many are inconsistent.
