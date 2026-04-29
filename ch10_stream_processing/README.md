# Chapter 10: Stream Processing

## The Scene

You need real-time analytics. How many orders per restaurant in the last 5 minutes? What's the running average order value? What's the revenue trend?

These are streaming questions -- you don't query a database, you process events as they flow. Stream processing = transform event streams in flight, not at rest. Instead of storing everything and querying later, you define computations that run as events pass through: windows, joins, aggregations.

This is what Kafka Streams and Flink do. We build it in pure Python to understand the concepts.

## The Pattern

```
  Event Stream (continuous flow of DomainEvents)
       |
       v
  ┌─────────────────────────────────────────────┐
  │  Stream Processing Pipeline                  │
  │                                              │
  │  1. EventStream: filter, map, merge          │
  │     (composable async iterators)             │
  │                                              │
  │  2. Windows: group events by time            │
  │     Tumbling [0-5) [5-10) [10-15)  fixed     │
  │     Sliding  [0-10) [2-12) [4-14)  overlap   │
  │     Session  [per-key, gap-based]  dynamic    │
  │                                              │
  │  3. Joins: enrich or correlate               │
  │     Stream-Table: lookup restaurant name      │
  │     Stream-Stream: match order + confirmation │
  │                                              │
  │  4. Aggregations: running totals             │
  │     Count, Sum, Average per key              │
  └─────────────────────────────────────────────┘
       |
       v
  Real-time results (emitted as windows close)
```

### Key components:

- **EventStream** (`stream.py`): Wraps an async generator with composable `map()`, `filter()`, `merge()` operators. Async iterator protocol.
- **Windows** (`windows.py`): `TumblingWindow` (fixed buckets), `SlidingWindow` (overlapping), `SessionWindow` (per-key inactivity gap). Each collects events and emits `WindowResult` on close.
- **Joins** (`joins.py`): `StreamTableJoin` enriches events with lookup data. `StreamStreamJoin` correlates two streams within a time window.
- **Aggregations** (`aggregations.py`): `CountAggregation`, `SumAggregation`, `AvgAggregation` -- all incremental, updating state on each event.

### Key teaching points:

1. **Stream processing vs batch processing.** Batch: store everything, query later. Stream: define computations that run as events flow through. Results are emitted continuously.
2. **Windowing.** Tumbling windows are fixed, non-overlapping buckets. Sliding windows overlap (each event in multiple windows). Session windows are per-key and close after inactivity.
3. **Event time vs processing time.** Events can arrive out of order. A tumbling window [0-5s) might receive an event with event_time=3s after it has already processed events at t=7s. This is a late arrival.
4. **Late arrivals.** Events that arrive after their window has closed. Strategies: watermarks, allowed lateness, side outputs.
5. **Stream joins.** Stream-table join is a lookup (like a hash join against a changing table). Stream-stream join correlates events from two streams within a time window.

## Systems Constraints

| Resource | Impact |
|---|---|
| CPU | Linear per event (window lookup + aggregation update) |
| Memory | Windows buffer events until closed; sliding windows duplicate events |
| Disk I/O | None in this demo (pure in-memory); production uses checkpointing |
| Network | None in this demo; production partitions across nodes |
| Latency | Sub-microsecond per event (in-memory); bottleneck is I/O in production |
| **Key trade-off** | **Real-time results vs. state management complexity and late-arrival handling** |

## Running This Chapter

```bash
uv run python -m ch10_stream_processing
```

Open `visual.html` to see the stream processing visualization: scrolling event stream at top, tumbling windows filling and emitting below, and running aggregation bars. Use the speed slider to control event generation rate.

## Benchmark Results

| Metric | Tumbling Window | Sliding Window | Session Window | Aggregations |
|---|---|---|---|---|
| Events processed | 1,000 | 1,000 | 1,000 | 1,000 |
| Throughput | ~500K+ evt/s | ~300K+ evt/s | ~400K+ evt/s | ~500K+ evt/s |
| Per-event latency | <1 us | <2 us | <1 us | <1 us |
| Windows emitted | ~12 per key | ~25+ (overlapping) | Variable | N/A |

## What the Numbers Tell Us

**Stream processing is fast.** Pure Python handles hundreds of thousands of events per second through windows and aggregations. The bottleneck in production is I/O (network, disk), not the processing logic.

**Tumbling windows are simplest:** fixed buckets, no overlap, each event in exactly one window. Sliding windows give smoother results but each event appears in multiple windows (more memory, more computation). Session windows are data-driven and key-scoped.

**Late arrivals matter.** 5% of events arriving out of order shows why event time != processing time. A window that closes at T=5s might later receive an event with event_time=3s. You need a strategy: drop it, recompute, or side-output it.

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
| Ch09 Saga | ~86% | <1ms | Distributed txn w/comp |
| **Ch10 Streaming** | **100%** | **<1 us** | **Real-time analytics** |

## The Trade-offs

**What we gained:**
- Real-time analytics without querying a database
- Composable operators: filter, map, window, join, aggregate
- Event-time semantics (process events by when they happened)
- Horizontal scalability (partition by key)

**What we paid:**
- State management (windows buffer events in memory)
- Late arrivals need watermarks and allowed-lateness policies
- Exactly-once is hard (need checkpointing + idempotency)
- Debugging is harder than SQL queries on a database
- Event ordering assumptions can be violated

## Bridge to Next Chapter

We can now process events in real time with windows, joins, and aggregations. But we've been running everything in a single process. What happens when one consumer falls behind, or we need to reprocess historical events?

We need backpressure, consumer groups, and replayable logs. The stream needs to be a durable, partitioned commit log that consumers can read at their own pace.

**-> Chapter 11: Event-Driven Architecture**
