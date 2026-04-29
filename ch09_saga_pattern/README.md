# Chapter 09: Saga Pattern

## The Scene

An order spans multiple services. Inventory is reserved, payment is charged, a driver is assigned. If payment fails after inventory is reserved, you must compensate — release the inventory. This is a distributed transaction without two-phase commit (2PC).

Two approaches:
- **Choreography:** each service reacts to events autonomously. No coordinator. Decentralized but hard to track.
- **Orchestration:** a central coordinator drives each step and tracks state in a database. Easy to reason about but the coordinator is a bottleneck/SPOF.

Both use **compensating actions** (not rollbacks!) on failure. A refund is a new forward transaction, not an undo.

## The Pattern

```
  Choreography (decentralized):

  OrderPlaced ──> InventoryService ──> PaymentService ──> DriverService
       │              │ reserves           │ charges           │ assigns
       │              │                    │                   │
       │              ▼                    ▼                   ▼
       │         InventoryReserved    PaymentCharged      DriverAssigned
       │              │                    │
       │         (on failure)         (on failure)
       │              │                    │
       │              ▼                    ▼
       │         InventoryFailed      PaymentFailed ──> release inventory
       │                                   │
       │                              compensation
       │                              path (reverse)

  Orchestration (centralized):

  ┌──────────────────────────────────────────────┐
  │              Saga Orchestrator                │
  │                                              │
  │  STARTED ──> INVENTORY_RESERVED              │
  │                   │                          │
  │                   ▼                          │
  │           PAYMENT_CHARGED                    │
  │                   │                          │
  │                   ▼                          │
  │           DRIVER_ASSIGNED ──> COMPLETED      │
  │                                              │
  │  On failure at any step:                     │
  │    COMPENSATING ──> COMPENSATED or FAILED    │
  │                                              │
  │  State tracked in saga_state SQLite table    │
  └──────────────────────────────────────────────┘
```

### Key components:

- **Services** (`services.py`): `InventoryService`, `PaymentService`, `DriverService` — each with forward actions and compensating actions, 5% failure injection.
- **Compensation** (`compensations.py`): `CompensationChain` executes compensating actions in reverse order with retries.
- **Choreography** (`choreography.py`): `ChoreographySaga` chains event-driven reactions. Each service publishes events; downstream services react.
- **Orchestration** (`orchestrator.py`): `SagaOrchestrator` with explicit state machine. Tracks state in SQLite `saga_state` table. On failure, walks backwards through compensation steps.

### Key teaching points:

1. **Compensation != rollback.** A refund is a new forward transaction. An inventory release is a new write. You cannot "undo" a distributed action — you can only write a new action that semantically reverses it.
2. **What if compensation fails?** You need retry with backoff (we do 3 retries), dead letter queues for permanently failed compensations, and manual intervention dashboards.
3. **Choreography trade-offs:** decentralized (each service autonomous), easy to add steps, but hard to track overall saga state. Debugging requires correlating events across services.
4. **Orchestration trade-offs:** centralized coordinator makes state visible (`SELECT * FROM saga_state`), but the orchestrator is a bottleneck and single point of failure.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Linear: 3 service calls per order + compensation on failure |
| Disk I/O | Orchestration: one SQLite write per state transition |
| Memory | Services track state in-memory (dicts simulating service DBs) |
| Network | Each step = one cross-service call (simulated) |
| Latency | Sum of all step latencies (serial execution) |
| **Key trade-off** | **Distributed consistency via compensation vs. complexity and eventual consistency** |

## Running This Chapter

```bash
uv run python -m ch09_saga_pattern
```

Open `visual.html` to see the saga pipeline animate forward (green) and backward on failure (red/yellow). Select a failure injection point and click "Run Saga" to watch compensation steps animate in reverse. Click "Run 100 Sagas" for statistical outcomes.

## Benchmark Results

| Metric | Choreography | Orchestration |
|---|---|---|
| Orders processed | 1,000 | 1,000 |
| Success rate | ~86% | ~86% |
| Compensation success | ~100% | ~100% |
| Orphaned states | 0 | 0 |
| Latency p50 | <0.1ms | ~1ms (SQLite writes) |
| Throughput | High (no DB) | Lower (state persistence) |

Expected success rate: P(all 3 succeed) = 0.95^3 = 85.7%

## What the Numbers Tell Us

**Both approaches achieve the same success rate.** The difference is in observability and control flow. Choreography has no single place to query saga state — you'd need to correlate events across services. Orchestration gives you `SELECT * FROM saga_state WHERE order_id = ?` for the full history.

**Compensation is reliable when compensating actions don't fail.** In this demo, compensating actions (release, refund) always succeed. In production, compensation CAN fail — you need retry, dead letter queues, and manual intervention.

**Orchestration is slower** due to SQLite state persistence at each step. In production, this overhead is negligible compared to actual network calls between services.

**Full comparison across chapters:**

| Pattern | Consistency | p50 Latency | Key characteristic |
|---|---|---|---|
| Ch01 Naive | ~95% | ~0ms | Fast but lossy |
| Ch02 Outbox | 100% (write) | N/A | Write-side only |
| Ch03 Poll 50ms | 100% | ~250ms | Reliable but laggy |
| Ch04 CDC | 100% | ~15ms | Low latency, DB tied |
| Ch05 Event Sourcing | 100% | ~0.3ms | Events ARE the truth |
| Ch06 CQRS | 100% | <1ms | Separate read/write |
| Ch07 Mat. Views | 100% | <0.1ms | Multiple read models |
| Ch08 Idempotent | 100% | ~0.1ms | Safe duplicate handling |
| **Ch09 Saga** | **~86%** | **<1ms** | **Distributed txn w/comp** |

## The Trade-offs

**What we gained:**
- Distributed transactions without 2PC
- Each service owns its own data and transactions
- Eventual consistency via compensating actions
- Works across service boundaries and databases

**What we paid:**
- Eventual consistency (not immediate)
- Compensation != rollback (refund is a new transaction)
- What if compensation fails? Need retry + dead letter + manual intervention
- Choreography is hard to debug; orchestration is SPOF
- More code: every forward action needs a compensating action

## Bridge to Next Chapter

We can now coordinate multi-service transactions with sagas. But each service still processes commands one at a time. What happens when we need to update a read model, send a notification, AND update analytics — all from one event?

We need to fan out a single event to multiple consumers, each processing it independently. And if one consumer is slow, it shouldn't block the others.

**-> Chapter 10: Event-Driven Architecture**
