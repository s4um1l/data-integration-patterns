"""Decision framework for choosing data integration patterns.

Takes a set of requirements and returns a recommended pattern stack
with reasoning. This is the decision tree distilled from 10 chapters
of benchmarks and trade-off analysis.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Recommendation:
    """A single pattern recommendation with reasoning."""
    pattern: str
    chapter: str
    reason: str
    priority: int  # 1 = primary, 2 = complementary, 3 = optional


@dataclass
class Requirements:
    """Input requirements for the decision framework."""
    consistency_needed: str = "eventual"         # "eventual" or "strong"
    latency_budget_ms: float = 1000.0            # max acceptable p99 latency
    volume_per_day: int = 10_000                 # orders or events per day
    needs_audit_trail: bool = False              # compliance / regulatory
    num_downstream_services: int = 1             # how many consumers
    team_size_ops_capable: int = 3               # team size with ops skills
    can_modify_app_code: bool = True             # can you change the producer?
    needs_real_time_analytics: bool = False       # dashboards, alerting
    multi_service_transactions: bool = False      # cross-service coordination


@dataclass
class RecommendationReport:
    """Full recommendation with reasoning chain."""
    scenario_name: str
    requirements: Requirements
    recommendations: list[Recommendation] = field(default_factory=list)
    reasoning_chain: list[str] = field(default_factory=list)
    complexity_estimate: str = "Low"
    production_tools: list[str] = field(default_factory=list)


def recommend_pattern(requirements: Requirements, scenario_name: str = "Custom") -> RecommendationReport:
    """Decision tree for choosing data integration patterns.

    The tree is evaluated top-to-bottom. Multiple patterns can be recommended
    as they often compose (e.g., outbox + polling + idempotent consumers).
    """
    r = requirements
    report = RecommendationReport(scenario_name=scenario_name, requirements=r)
    chain = report.reasoning_chain
    recs = report.recommendations
    tools = report.production_tools

    # --- Decision 1: Do you need strong consistency? ---
    if r.consistency_needed == "strong":
        chain.append("Strong consistency required -> naive dual writes are out (Ch01 loses ~5%)")

        # --- Decision 1a: Need audit trail? ---
        if r.needs_audit_trail:
            chain.append("Audit trail needed -> event sourcing stores every state change (Ch05)")
            recs.append(Recommendation(
                pattern="Event Sourcing",
                chapter="Ch05",
                reason="Immutable event log provides complete audit trail",
                priority=1,
            ))
            tools.extend(["EventStoreDB", "Axon Framework"])

            chain.append("Event sourcing pairs naturally with CQRS for read performance (Ch06)")
            recs.append(Recommendation(
                pattern="CQRS",
                chapter="Ch06",
                reason="Separate read models from event-sourced write model",
                priority=1,
            ))

            if r.num_downstream_services > 1:
                chain.append("Multiple read models -> materialized views (Ch07)")
                recs.append(Recommendation(
                    pattern="Materialized Views",
                    chapter="Ch07",
                    reason="Pre-computed read models for each downstream need",
                    priority=2,
                ))

            report.complexity_estimate = "High"

        # --- Decision 1b: Low latency + strong consistency? ---
        elif r.latency_budget_ms < 50:
            chain.append(f"Latency budget {r.latency_budget_ms}ms is tight -> CDC captures changes at DB level (Ch04)")
            recs.append(Recommendation(
                pattern="Change Data Capture (CDC)",
                chapter="Ch04",
                reason="Sub-50ms latency by reading the DB transaction log",
                priority=1,
            ))
            tools.extend(["Debezium", "Kafka Connect"])

            if not r.can_modify_app_code:
                chain.append("Cannot modify app code -> CDC is ideal (no code changes needed)")

            report.complexity_estimate = "Medium-High"

        # --- Decision 1c: Default strong consistency path ---
        else:
            chain.append("Strong consistency, moderate latency -> transactional outbox (Ch02)")
            recs.append(Recommendation(
                pattern="Transactional Outbox",
                chapter="Ch02",
                reason="Atomic write + event in same DB transaction",
                priority=1,
            ))
            tools.extend(["PostgreSQL", "Debezium (outbox connector)"])

            if r.latency_budget_ms > 500:
                chain.append(f"Latency budget {r.latency_budget_ms}ms allows polling (Ch03)")
                recs.append(Recommendation(
                    pattern="Polling Publisher",
                    chapter="Ch03",
                    reason="Simple, reliable delivery via periodic polling",
                    priority=1,
                ))
                report.complexity_estimate = "Low-Medium"
            else:
                chain.append(f"Latency budget {r.latency_budget_ms}ms -> pair outbox with CDC for faster delivery (Ch04)")
                recs.append(Recommendation(
                    pattern="CDC (outbox table)",
                    chapter="Ch04",
                    reason="Read outbox table via CDC for low-latency delivery",
                    priority=1,
                ))
                report.complexity_estimate = "Medium"

    else:
        chain.append("Eventual consistency acceptable -> simpler patterns possible")

        if r.volume_per_day < 5_000 and r.team_size_ops_capable < 5:
            chain.append("Low volume + small team -> outbox + polling is sufficient (Ch02 + Ch03)")
            recs.append(Recommendation(
                pattern="Transactional Outbox",
                chapter="Ch02",
                reason="Atomic writes even with small team",
                priority=1,
            ))
            recs.append(Recommendation(
                pattern="Polling Publisher",
                chapter="Ch03",
                reason="No infrastructure overhead, just a periodic query",
                priority=1,
            ))
            report.complexity_estimate = "Low"
        else:
            chain.append(f"Volume {r.volume_per_day:,}/day -> CDC scales better than polling (Ch04)")
            recs.append(Recommendation(
                pattern="Change Data Capture (CDC)",
                chapter="Ch04",
                reason="Scales to high volume without polling overhead",
                priority=1,
            ))
            tools.extend(["Debezium", "Kafka Connect", "Apache Kafka"])
            report.complexity_estimate = "Medium"

    # --- Cross-cutting: multi-service transactions ---
    if r.multi_service_transactions:
        chain.append("Multi-service coordination needed -> sagas (Ch09)")
        recs.append(Recommendation(
            pattern="Saga (Orchestration)",
            chapter="Ch09",
            reason="Coordinate distributed transactions with compensating actions",
            priority=1 if r.num_downstream_services > 2 else 2,
        ))
        tools.extend(["Temporal", "AWS Step Functions"])
        if report.complexity_estimate in ("Low", "Low-Medium"):
            report.complexity_estimate = "Medium-High"

    # --- Cross-cutting: idempotent consumers ---
    if r.num_downstream_services > 1 or r.consistency_needed == "strong":
        chain.append("Multiple consumers or strong consistency -> idempotent consumers are essential (Ch08)")
        recs.append(Recommendation(
            pattern="Idempotent Consumers",
            chapter="Ch08",
            reason="At-least-once delivery means duplicates will happen; handle them",
            priority=2,
        ))

    # --- Cross-cutting: real-time analytics ---
    if r.needs_real_time_analytics:
        chain.append("Real-time analytics needed -> stream processing (Ch10)")
        recs.append(Recommendation(
            pattern="Stream Processing",
            chapter="Ch10",
            reason="Windowed aggregations, joins, and real-time dashboards",
            priority=2 if recs else 1,
        ))
        tools.extend(["Apache Flink", "Apache Kafka Streams", "Materialize"])
        if report.complexity_estimate == "Low":
            report.complexity_estimate = "Medium"

    # --- Sort by priority ---
    recs.sort(key=lambda x: x.priority)
    report.production_tools = list(dict.fromkeys(tools))  # dedupe, preserve order

    return report


def print_recommendation(report: RecommendationReport) -> None:
    """Print a formatted recommendation report."""
    print(f"\n  Scenario: {report.scenario_name}")
    print(f"  {'─' * 56}")

    # Requirements summary
    r = report.requirements
    print(f"    Consistency:   {r.consistency_needed}")
    print(f"    Latency:       {r.latency_budget_ms:.0f}ms budget")
    print(f"    Volume:        {r.volume_per_day:,}/day")
    print(f"    Audit trail:   {'yes' if r.needs_audit_trail else 'no'}")
    print(f"    Downstream:    {r.num_downstream_services} service(s)")
    print(f"    Team size:     {r.team_size_ops_capable}")
    print(f"    Modify code:   {'yes' if r.can_modify_app_code else 'no'}")
    print(f"    Real-time:     {'yes' if r.needs_real_time_analytics else 'no'}")
    print(f"    Multi-svc txn: {'yes' if r.multi_service_transactions else 'no'}")

    # Reasoning chain
    print(f"\n    Reasoning:")
    for i, step in enumerate(report.reasoning_chain, 1):
        print(f"      {i}. {step}")

    # Recommendations
    print(f"\n    Recommended pattern stack:")
    for rec in report.recommendations:
        label = "PRIMARY" if rec.priority == 1 else "COMPLEMENT" if rec.priority == 2 else "OPTIONAL"
        print(f"      [{label:>10}] {rec.chapter} {rec.pattern}")
        print(f"                  {rec.reason}")

    # Complexity and tools
    print(f"\n    Complexity estimate: {report.complexity_estimate}")
    if report.production_tools:
        print(f"    Production tools:   {', '.join(report.production_tools)}")

    print()
