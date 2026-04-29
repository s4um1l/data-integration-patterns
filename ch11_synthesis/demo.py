"""Ch11: Synthesis — Choosing Your Patterns.

The final chapter. No new patterns to benchmark — instead, we bring together
the benchmarks, trade-offs, and decision framework from all 10 chapters into
one coherent guide for picking the right combination of patterns.

Set DATA_INTEGRATION_FAST=1 to skip live benchmarks and use cached results.
"""

from __future__ import annotations

import os

from fooddash.metrics import BenchmarkResult
from fooddash.unified_benchmark import run_all_benchmarks, format_benchmark_table

from .decision_framework import (
    Requirements,
    recommend_pattern,
    print_recommendation,
)


# Cached results for --fast mode (skip re-running all chapters)
_CACHED_RESULTS: list[BenchmarkResult] | None = None


# ---------------------------------------------------------------------------
# Scenario definitions
# ---------------------------------------------------------------------------
SCENARIOS = [
    (
        "A: Small Startup (1K orders/day, small team)",
        Requirements(
            consistency_needed="strong",
            latency_budget_ms=5000,
            volume_per_day=1_000,
            needs_audit_trail=False,
            num_downstream_services=1,
            team_size_ops_capable=2,
            can_modify_app_code=True,
            needs_real_time_analytics=False,
            multi_service_transactions=False,
        ),
    ),
    (
        "B: Growing Platform (100K orders/day, real-time tracking)",
        Requirements(
            consistency_needed="strong",
            latency_budget_ms=100,
            volume_per_day=100_000,
            needs_audit_trail=False,
            num_downstream_services=4,
            team_size_ops_capable=8,
            can_modify_app_code=True,
            needs_real_time_analytics=True,
            multi_service_transactions=True,
        ),
    ),
    (
        "C: Enterprise (1M orders/day, compliance audit trail)",
        Requirements(
            consistency_needed="strong",
            latency_budget_ms=200,
            volume_per_day=1_000_000,
            needs_audit_trail=True,
            num_downstream_services=8,
            team_size_ops_capable=20,
            can_modify_app_code=True,
            needs_real_time_analytics=True,
            multi_service_transactions=True,
        ),
    ),
    (
        "D: Analytics Team (real-time dashboards, legacy system)",
        Requirements(
            consistency_needed="eventual",
            latency_budget_ms=5000,
            volume_per_day=500_000,
            needs_audit_trail=False,
            num_downstream_services=3,
            team_size_ops_capable=5,
            can_modify_app_code=False,
            needs_real_time_analytics=True,
            multi_service_transactions=False,
        ),
    ),
]


# ---------------------------------------------------------------------------
# Production references
# ---------------------------------------------------------------------------
PRODUCTION_REFS = [
    (
        "Shopify — Transactional Outbox at Scale",
        "Shopify processes millions of orders/day. They use a transactional outbox\n"
        "    pattern backed by MySQL, with a custom log-tailer that reads the binlog\n"
        "    to publish events. This avoids polling overhead while keeping the\n"
        "    atomic write guarantee of the outbox pattern.",
        "Ch02 + Ch04",
    ),
    (
        "Uber — Event Sourcing for Trip Data",
        "Uber's trip lifecycle is modeled as an event-sourced aggregate. Every\n"
        "    state change (request, accept, start, complete, cancel) is an immutable\n"
        "    event. This gives them a complete audit trail for disputes, analytics,\n"
        "    and debugging. They project into multiple read models for different\n"
        "    teams (ops, analytics, billing).",
        "Ch05 + Ch06 + Ch07",
    ),
    (
        "LinkedIn — CDC with Databus",
        "LinkedIn built Databus, an open-source CDC system, to propagate changes\n"
        "    from their primary databases to search indexes, caches, and downstream\n"
        "    services. It reads the database transaction log and publishes events\n"
        "    with guaranteed ordering. This became the blueprint for Debezium.",
        "Ch04",
    ),
    (
        "Netflix — Saga Orchestration for Microservices",
        "Netflix's microservice architecture requires coordinating workflows that\n"
        "    span dozens of services. They built Conductor (now open-source) as a\n"
        "    saga orchestrator that tracks workflow state, handles retries, and\n"
        "    manages compensating actions. Similar to Temporal and AWS Step Functions.",
        "Ch09",
    ),
    (
        "Confluent/Kafka — Stream Processing at Scale",
        "Apache Kafka + Kafka Streams / ksqlDB power real-time analytics at\n"
        "    thousands of companies. Windowed aggregations, stream-table joins,\n"
        "    and exactly-once processing are production-proven. Apache Flink\n"
        "    extends this with more complex event processing and SQL support.",
        "Ch10",
    ),
]


PRODUCTION_TOOLS = [
    ("Debezium",       "CDC",                "Open-source CDC platform for MySQL, PostgreSQL, MongoDB"),
    ("Kafka Connect",  "Integration",        "Connector framework for streaming data in/out of Kafka"),
    ("EventStoreDB",   "Event Sourcing",     "Purpose-built database for event sourcing with projections"),
    ("Temporal",       "Saga Orchestration",  "Durable execution framework for long-running workflows"),
    ("Apache Flink",   "Stream Processing",   "Stateful stream processing with exactly-once semantics"),
    ("Apache Kafka",   "Event Streaming",     "Distributed event log — the backbone of most architectures"),
    ("Materialize",    "Streaming SQL",       "Incremental materialized views over streaming data"),
    ("AWS Step Func.", "Saga Orchestration",  "Managed state machine for coordinating microservices"),
]


# ---------------------------------------------------------------------------
# Code complexity estimates (approx. lines per chapter)
# ---------------------------------------------------------------------------
COMPLEXITY_TABLE = [
    ("Ch00 Dual Write Problem", 80,   "Baseline — just show the problem"),
    ("Ch01 Naive Dual Writes",  120,  "Simple but broken"),
    ("Ch02 Transactional Outbox", 150, "One extra table, one transaction"),
    ("Ch03 Polling Publisher",  200,  "Background loop + delivery tracking"),
    ("Ch04 Log-Based CDC",      280,  "WAL tailing + event parsing"),
    ("Ch05 Event Sourcing",     350,  "Event store + projections + snapshots"),
    ("Ch06 CQRS",               400,  "Separate read/write + projector"),
    ("Ch07 Materialized Views", 420,  "Multiple projections + refresh logic"),
    ("Ch08 Idempotent Consumers", 300, "Dedup table + idempotency keys"),
    ("Ch09 Saga Pattern",       500,  "Orchestrator + compensations + state machine"),
    ("Ch10 Stream Processing",  450,  "Windows + joins + aggregations"),
]


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
async def main() -> None:
    global _CACHED_RESULTS

    print()
    print("+" + "=" * 66 + "+")
    print("|  Chapter 11: Synthesis — Choosing Your Patterns                 |")
    print("+" + "=" * 66 + "+")
    print("""
  THE SCENE
  ---------
  You've seen 10 patterns. Now the CTO asks: "Which ones should we
  actually use?" The answer depends on your specific constraints.

  This chapter brings it all together:
    1. Master benchmark comparison across all chapters (LIVE)
    2. What the numbers actually mean
    3. Decision framework for picking patterns
    4. Production references — who uses what at scale
    5. The complete FoodDash architecture
""")

    # ── SECTION 1: Master Benchmark Comparison (LIVE) ──────────────────
    fast_mode = os.environ.get("DATA_INTEGRATION_FAST", "0") == "1"

    if fast_mode:
        print("  [FAST MODE] Using cached benchmark results")
        print("  Set DATA_INTEGRATION_FAST=0 to run live benchmarks")
        results = None
    else:
        print("  Running live benchmarks across all chapters...")
        print("  (Set DATA_INTEGRATION_FAST=1 to skip)")
        print()
        results = await run_all_benchmarks(num_orders=1000, num_runs=3)
        _CACHED_RESULTS = results

    _print_benchmark_table(results)

    # ── SECTION 2: What the Numbers Mean ────────────────────────────────
    _print_analysis()

    # ── SECTION 3: Decision Framework ───────────────────────────────────
    _print_decision_framework()

    # ── SECTION 4: Production References ────────────────────────────────
    _print_production_references()

    # ── SECTION 5: The Complete FoodDash Architecture ───────────────────
    _print_architecture()

    print()


def _print_benchmark_table(results: list[BenchmarkResult] | None = None) -> None:
    print("  SECTION 1: MASTER BENCHMARK COMPARISON")
    print("  " + "=" * 60)
    print()

    if results:
        print(format_benchmark_table(results))
    else:
        # Fallback: hardcoded table for fast mode
        FALLBACK = [
            ("Ch01 Naive Dual Writes",     "~95%",   "~50", "0",  "0",    "0.1ms",   "0.2ms",   "4,700/s",  "Low"),
            ("Ch02 Transactional Outbox",   "100%*",  "0",   "0",  "0",    "0.1ms",   "0.2ms",   "8,100/s",  "Low"),
            ("Ch03 Polling (500ms)",        "100%",   "0",   "0",  "0",    "3,000ms", "5,000ms", "170/s",    "Medium"),
            ("Ch03 Polling (50ms)",         "100%",   "0",   "0",  "0",    "250ms",   "460ms",   "1,350/s",  "Medium"),
            ("Ch04 CDC",                    "100%",   "0",   "0",  "0",    "6ms",     "11ms",    "4,500/s",  "Med-High"),
            ("Ch05 Event Sourcing",         "100%",   "0",   "0",  "0",    "0.2ms",   "0.3ms",   "2,450/s",  "High"),
            ("Ch06 CQRS",                   "100%**", "0",   "0",  "0",    "0.2ms",   "0.3ms",   "1,880/s",  "High"),
            ("Ch07 Materialized Views",     "100%**", "0",   "0",  "0",    "0.2ms",   "0.3ms",   "1,640/s",  "High"),
            ("Ch08 Idempotent Consumers",   "100%",   "0",   "0",  "0***", "0.3ms",   "0.4ms",   "1,950/s",  "High"),
            ("Ch09 Saga (choreo)",          "~87%",   "---", "---","---",  "0.01ms",  "0.02ms",  "44,600/s", "High"),
            ("Ch09 Saga (orch)",            "~87%",   "---", "---","---",  "0.3ms",   "0.5ms",   "2,850/s",  "High"),
            ("Ch10 Stream Processing",      "100%",   "0",   "0",  "0",    "~1ms",    "~5ms",    "~3,000/s", "High"),
        ]
        hdr = f"  {'Pattern':<30s} {'Consist':>7s} {'Lost':>5s} {'Ghost':>5s} {'Dupes':>5s} {'p50':>8s} {'p99':>8s} {'Thru':>10s} {'Cmplx':>10s}"
        print(hdr)
        print("  " + "-" * (len(hdr) - 2))
        for row in FALLBACK:
            pattern, consist, lost, ghost, dupes, p50, p99, thru, cmplx = row
            print(f"  {pattern:<30s} {consist:>7s} {lost:>5s} {ghost:>5s} {dupes:>5s} {p50:>8s} {p99:>8s} {thru:>10s} {cmplx:>10s}")
        print()
        print("  (Cached results — run without DATA_INTEGRATION_FAST=1 for live benchmarks)")

    print()
    print("  Notes:")
    print("    * write-side only  ** eventual consistency  *** dupes caught")
    print("    Saga consistency = multi-service success rate (5% failure/svc)")
    print()


def _print_analysis() -> None:
    print("  SECTION 2: WHAT THE NUMBERS MEAN")
    print("  " + "=" * 60)
    print()

    print("  The Consistency Cliff")
    print("  " + "-" * 40)
    print("  Ch01 achieves ~95% consistency. Sounds fine until you do the math:")
    print("  at 10,000 orders/day, that's 500 lost events per day. Per month,")
    print("  that's 15,000 orders where your search index, analytics, or")
    print("  downstream services are wrong. Fixing this requires architecture")
    print("  changes (Ch02+), not retry logic.")
    print()

    print("  The Latency-Consistency Spectrum")
    print("  " + "-" * 40)
    print("  Each improvement in consistency adds latency:")
    print("    Naive:   0.1ms  (but ~5% data loss)")
    print("    Outbox:  0.1ms  (write only — need Ch03/Ch04 for delivery)")
    print("    Polling: 250ms+ (reliable but laggy)")
    print("    CDC:     6ms    (best balance of latency + consistency)")
    print("    ES+CQRS: 0.2ms  (fast, but eventual read consistency)")
    print()

    print("  The Complexity Tax")
    print("  " + "-" * 40)
    print("  Lines of code per chapter (approximate):")
    print()
    for ch, lines, note in COMPLEXITY_TABLE:
        bar = "#" * (lines // 10)
        print(f"    {ch:<28} {lines:>4} LOC  {bar}  {note}")
    print()
    print("  The jump from Ch02 (150 LOC) to Ch09 (500 LOC) is 3x more code.")
    print("  More code = more bugs, more tests, more on-call pages.")
    print()

    print("  The Throughput Surprise")
    print("  " + "-" * 40)
    print("  Naive dual writes: 4,700/s. Outbox: 8,100/s. Wait — outbox is")
    print("  FASTER? Yes, because it batches the event write into the same")
    print("  transaction. No extra network hop to a message broker.")
    print()
    print("  CQRS reads are fast because the read model is pre-computed.")
    print("  You pay the write overhead once, then serve reads for free.")
    print()

    print("  When to Stop")
    print("  " + "-" * 40)
    print("  Most systems need: outbox + polling + idempotent consumers.")
    print("  That covers 80% of use cases with moderate complexity.")
    print("  Event sourcing + CQRS is only justified when you need:")
    print("    - Complete audit trail (finance, healthcare, compliance)")
    print("    - Temporal queries (\"what was the state at 3pm yesterday?\")")
    print("    - Multiple divergent read models from one write stream")
    print("  If you don't need these, you're paying the complexity tax")
    print("  for nothing. YAGNI applies to architecture too.")
    print()


def _print_decision_framework() -> None:
    print("  SECTION 3: DECISION FRAMEWORK")
    print("  " + "=" * 60)
    print()
    print("  Running the decision tree for four FoodDash scenarios...")
    print()

    for name, reqs in SCENARIOS:
        report = recommend_pattern(reqs, scenario_name=name)
        print_recommendation(report)


def _print_production_references() -> None:
    print("  SECTION 4: PRODUCTION REFERENCES")
    print("  " + "=" * 60)
    print()

    for title, description, chapters in PRODUCTION_REFS:
        print(f"  {title}")
        print(f"    {description}")
        print(f"    Chapters: {chapters}")
        print()

    print("  Production Tool Reference")
    print("  " + "-" * 40)
    print(f"  {'Tool':<18} {'Category':<22} {'Description'}")
    print(f"  {'─' * 18} {'─' * 22} {'─' * 50}")
    for tool, category, desc in PRODUCTION_TOOLS:
        print(f"  {tool:<18} {category:<22} {desc}")
    print()


def _print_architecture() -> None:
    print("  SECTION 5: THE COMPLETE FOODDASH ARCHITECTURE")
    print("  " + "=" * 60)
    print()
    print("  Combining the patterns into one coherent system:")
    print()
    print(r"""
                        THE COMPLETE FOODDASH ARCHITECTURE
    ┌─────────────────────────────────────────────────────────────────┐
    │                        API Gateway                              │
    │                     (orders, queries)                            │
    └────────────┬──────────────────────────────────┬─────────────────┘
                 │ writes                           │ reads
                 ▼                                  ▼
    ┌────────────────────────┐         ┌─────────────────────────────┐
    │   Order Service (Ch05) │         │  Read Models (Ch06 + Ch07)  │
    │                        │         │                             │
    │  ┌──────────────────┐  │         │  ┌───────────┐ ┌─────────┐ │
    │  │  Event Store     │  │         │  │ Order View│ │Dashboard│ │
    │  │  (append-only)   │  │         │  │  (CQRS)  │ │  View   │ │
    │  └────────┬─────────┘  │         │  └───────────┘ └─────────┘ │
    │           │             │         │       ▲              ▲     │
    │  ┌────────▼─────────┐  │         └───────┼──────────────┼─────┘
    │  │  Outbox Table    │  │                 │              │
    │  │  (Ch02)          │  │                 │              │
    │  └────────┬─────────┘  │         ┌───────┴──────────────┴─────┐
    │           │             │         │     Projectors (Ch06/07)   │
    └───────────┼─────────────┘         │  Idempotent consumers     │
                │                       │  (Ch08)                   │
                │                       └───────────▲───────────────┘
                ▼                                   │
    ┌────────────────────────┐                      │
    │  CDC / Poll Publisher  │──────────────────────┘
    │  (Ch03 or Ch04)        │
    │                        │─────────────┐
    └────────────────────────┘             │
                                           ▼
    ┌──────────────────────────────────────────────────────────────┐
    │                    Event Bus / Log                            │
    │              (Kafka / event stream)                           │
    └───┬──────────────┬──────────────┬────────────────────────────┘
        │              │              │
        ▼              ▼              ▼
    ┌────────┐  ┌────────────┐  ┌─────────────────────┐
    │ Saga   │  │ Stream     │  │ Other Services      │
    │ Orch.  │  │ Processing │  │ (notifications,     │
    │ (Ch09) │  │ (Ch10)     │  │  search index, etc) │
    └───┬────┘  └─────┬──────┘  └─────────────────────┘
        │             │
        ▼             ▼
    ┌────────┐  ┌────────────┐
    │Inventory│  │ Analytics  │
    │Payment  │  │ Dashboards │
    │Driver   │  │ (real-time)│
    └────────┘  └────────────┘
  """)

    print("  Pattern layering (bottom-up):")
    print("    Layer 1: Transactional Outbox (Ch02) — guarantee events are written")
    print("    Layer 2: CDC or Polling (Ch03/04) — deliver events reliably")
    print("    Layer 3: Idempotent Consumers (Ch08) — handle duplicates safely")
    print("    Layer 4: Event Sourcing + CQRS (Ch05/06) — if audit trail needed")
    print("    Layer 5: Materialized Views (Ch07) — multiple read models")
    print("    Layer 6: Sagas (Ch09) — cross-service coordination")
    print("    Layer 7: Stream Processing (Ch10) — real-time analytics")
    print()
    print("  Start at Layer 1. Add layers only when you have a concrete need.")
    print("  Most teams should stop at Layer 3.")
    print()
