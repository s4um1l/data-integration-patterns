# Chapter 11: Synthesis — Choosing Your Patterns

## The Scene

You've seen 10 patterns for reliable data integration. Each solves a real problem, each carries a cost. Now the CTO asks: "Which ones should we actually use?" The answer depends on your specific constraints.

This chapter ties everything together: a master comparison, a decision framework, production references, and the complete FoodDash architecture.

## The Journey (Chapters 0-10)

| Ch | Pattern | Key Insight |
|----|---------|-------------|
| 00 | Dual Write Problem | Two writes without coordination = data loss |
| 01 | Naive Dual Writes | ~95% consistency — sounds fine until you do the math |
| 02 | Transactional Outbox | Atomic write + event in one transaction = 100% write consistency |
| 03 | Polling Publisher | Simple delivery: query the outbox, publish, mark done |
| 04 | Log-Based CDC | Read the DB transaction log for sub-10ms event delivery |
| 05 | Event Sourcing | Events ARE the data — append-only, immutable, complete |
| 06 | CQRS | Separate the write model from read models |
| 07 | Materialized Views | Pre-computed read models for different query patterns |
| 08 | Idempotent Consumers | Handle duplicates safely — at-least-once is inevitable |
| 09 | Saga Pattern | Distributed transactions via compensating actions |
| 10 | Stream Processing | Real-time windowed aggregations over event streams |

## Master Benchmark Comparison

```
Pattern                    Consist   Lost Ghost Dupes   p50 Lat   p99 Lat  Throughput Complexity
─────────────────────────────────────────────────────────────────────────────────────────────────
Ch01 Naive Dual Writes     ~95%      ~50    0     0     0.1ms     0.2ms     4,700/s   Low
Ch02 Transactional Outbox  100%*       0    0     0     0.1ms     0.2ms     8,100/s   Low
Ch03 Polling (500ms)       100%        0    0     0   3,000ms   5,000ms       170/s   Medium
Ch03 Polling (50ms)        100%        0    0     0     250ms     460ms     1,350/s   Medium
Ch04 CDC                   100%        0    0     0       6ms      11ms     4,500/s   Med-High
Ch05 Event Sourcing        100%        0    0     0     0.2ms     0.3ms     2,450/s   High
Ch06 CQRS                  100%**      0    0     0     0.2ms     0.3ms     1,880/s   High
Ch07 Materialized Views    100%**      0    0     0     0.2ms     0.3ms     1,640/s   High
Ch08 Idempotent Consumers  100%        0    0  0***     0.3ms     0.4ms     1,950/s   High
Ch09 Saga (choreography)   87%****   ---  ---   ---    0.01ms    0.02ms    44,600/s   High
Ch09 Saga (orchestration)  87%****   ---  ---   ---     0.3ms     0.5ms     2,850/s   High
Ch10 Stream Processing     100%        0    0     0      ~1ms      ~5ms    ~3,000/s   High
```

Notes:
- `*` write-side only (outbox guarantees the write, not delivery)
- `**` eventual consistency between write and read models
- `***` duplicates detected and rejected, not lost
- `****` multi-service success rate with 5% failure per service

## Decision Framework

### Decision Tree

```
Need strong consistency?
├── YES
│   ├── Need audit trail? → Event Sourcing (Ch05) + CQRS (Ch06)
│   ├── Latency < 50ms? → CDC (Ch04)
│   └── Otherwise → Outbox (Ch02) + Polling (Ch03) or CDC (Ch04)
└── NO (eventual OK)
    ├── Low volume + small team? → Outbox (Ch02) + Polling (Ch03)
    └── High volume? → CDC (Ch04)

Cross-cutting (add as needed):
├── Multiple consumers? → Idempotent Consumers (Ch08)
├── Multi-service transactions? → Sagas (Ch09)
└── Real-time analytics? → Stream Processing (Ch10)
```

### Scenario Recommendations

**A: Small Startup (1K orders/day, small team)**
- Transactional Outbox + Polling Publisher
- Low complexity, no extra infrastructure
- Tools: PostgreSQL

**B: Growing Platform (100K orders/day, real-time tracking)**
- CDC + Idempotent Consumers + Sagas + Stream Processing
- Medium-High complexity
- Tools: Debezium, Kafka, Temporal, Flink

**C: Enterprise (1M orders/day, compliance audit trail)**
- Event Sourcing + CQRS + Materialized Views + Sagas + Stream Processing
- High complexity, requires dedicated platform team
- Tools: EventStoreDB, Kafka, Temporal, Flink

**D: Analytics Team (real-time dashboards, legacy system)**
- CDC + Stream Processing + Idempotent Consumers
- Medium complexity, no app code changes required
- Tools: Debezium, Kafka Connect, Flink/Materialize

## Production References

| Company | Pattern | Details |
|---------|---------|---------|
| Shopify | Outbox + CDC | MySQL transactional outbox with binlog tailer |
| Uber | Event Sourcing | Trip lifecycle as immutable events, multiple projections |
| LinkedIn | CDC (Databus) | DB transaction log to search indexes and caches |
| Netflix | Saga Orchestration | Conductor for cross-service workflow coordination |
| Confluent | Stream Processing | Kafka Streams / ksqlDB for real-time analytics |

### Production Tools

| Tool | Category | Use Case |
|------|----------|----------|
| Debezium | CDC | Open-source CDC for MySQL, PostgreSQL, MongoDB |
| Kafka Connect | Integration | Connector framework for streaming data in/out of Kafka |
| EventStoreDB | Event Sourcing | Purpose-built event store with projections |
| Temporal | Saga Orchestration | Durable execution for long-running workflows |
| Apache Flink | Stream Processing | Stateful stream processing with exactly-once semantics |
| Apache Kafka | Event Streaming | Distributed event log — the backbone |
| Materialize | Streaming SQL | Incremental materialized views over streams |

## The Complete FoodDash Architecture

```
                         API Gateway
                      (orders, queries)
                    ┌────────┴────────┐
                    │ writes     reads │
                    ▼                 ▼
          ┌─────────────────┐  ┌─────────────────┐
          │  Order Service  │  │   Read Models    │
          │  (Ch05 ES)      │  │  (Ch06/07 CQRS) │
          │  ┌────────────┐ │  │  Order View      │
          │  │ Event Store│ │  │  Dashboard View   │
          │  └─────┬──────┘ │  └────────▲─────────┘
          │  ┌─────▼──────┐ │           │
          │  │ Outbox (02)│ │    Projectors (Ch08
          │  └─────┬──────┘ │    idempotent)
          └────────┼────────┘           │
                   ▼                    │
          ┌─────────────────┐           │
          │ CDC/Poll (03/04)├───────────┘
          └────────┬────────┘
                   ▼
          ┌─────────────────────────────┐
          │     Event Bus (Kafka)       │
          └──┬──────────┬──────────┬────┘
             ▼          ▼          ▼
        ┌────────┐ ┌────────┐ ┌────────┐
        │ Saga   │ │ Stream │ │ Other  │
        │ Orch.  │ │ Proc.  │ │ Svcs   │
        │ (Ch09) │ │ (Ch10) │ │        │
        └────────┘ └────────┘ └────────┘
```

**Pattern layering (bottom-up):**
1. **Layer 1:** Transactional Outbox (Ch02) — guarantee events are written
2. **Layer 2:** CDC or Polling (Ch03/04) — deliver events reliably
3. **Layer 3:** Idempotent Consumers (Ch08) — handle duplicates safely
4. **Layer 4:** Event Sourcing + CQRS (Ch05/06) — if audit trail needed
5. **Layer 5:** Materialized Views (Ch07) — multiple read models
6. **Layer 6:** Sagas (Ch09) — cross-service coordination
7. **Layer 7:** Stream Processing (Ch10) — real-time analytics

**Start at Layer 1. Add layers only when you have a concrete need. Most teams should stop at Layer 3.**

## Where to Go from Here

### Books
- *Designing Data-Intensive Applications* by Martin Kleppmann — the bible
- *Enterprise Integration Patterns* by Hohpe & Woolf — messaging patterns catalog
- *Building Event-Driven Microservices* by Adam Bellemare — practical event-driven architecture
- *Microservices Patterns* by Chris Richardson — sagas, CQRS, event sourcing in depth

### Papers
- "Life Beyond Distributed Transactions" by Pat Helland (2007) — why sagas exist
- "The Log: What every software engineer should know" by Jay Kreps (2013) — CDC foundations
- "Command Query Responsibility Segregation" by Greg Young (2010) — CQRS origins

### Projects to Explore
- [Debezium](https://debezium.io/) — CDC with Kafka Connect
- [Temporal](https://temporal.io/) — durable execution / saga orchestration
- [EventStoreDB](https://eventstore.com/) — purpose-built event sourcing database
- [Apache Flink](https://flink.apache.org/) — stateful stream processing
- [Materialize](https://materialize.com/) — streaming SQL / incremental materialized views

## Running

```bash
uv run python -m ch11_synthesis
```

Open `visual.html` in a browser for the interactive decision framework.
