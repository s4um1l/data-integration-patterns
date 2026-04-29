"""Ch09 benchmark: Saga Pattern — choreography vs orchestration."""

from __future__ import annotations

import statistics
import time

from fooddash.db import reset_db
from fooddash.domain import fake_order
from fooddash.metrics import BenchmarkResult

from .choreography import ChoreographySaga, ChoreographyResult
from .orchestrator import SagaOrchestrator, OrchestratorResult, SagaState
from .services import InventoryService, PaymentService, DriverService

NUM_ORDERS = 1000
NUM_RUNS = 3
DB_NAME = "ch09.db"
FAILURE_RATE = 0.05


async def _run_choreography_once(
    num_orders: int, failure_rate: float, seed_offset: int
) -> dict:
    """Run all orders through the choreography saga for one run."""
    inventory = InventoryService(failure_rate=failure_rate, seed=42 + seed_offset)
    payment = PaymentService(failure_rate=failure_rate, seed=43 + seed_offset)
    driver = DriverService(failure_rate=failure_rate, seed=44 + seed_offset)
    saga = ChoreographySaga(inventory, payment, driver)

    results: list[ChoreographyResult] = []
    latencies: list[float] = []

    t_start = time.monotonic()
    for _ in range(num_orders):
        order = fake_order()
        t0 = time.monotonic()
        result = await saga.execute(order)
        latencies.append((time.monotonic() - t0) * 1000)
        results.append(result)
    elapsed = time.monotonic() - t_start

    succeeded = sum(1 for r in results if r.success)
    failed = sum(1 for r in results if not r.success)
    compensations_needed = sum(r.compensations_needed for r in results)
    compensations_ok = sum(r.compensations_succeeded for r in results)
    compensations_failed = sum(r.compensations_failed for r in results)
    orphaned = sum(1 for r in results if not r.success and r.compensations_failed > 0)

    return {
        "succeeded": succeeded,
        "failed": failed,
        "compensations_needed": compensations_needed,
        "compensations_ok": compensations_ok,
        "compensations_failed": compensations_failed,
        "orphaned": orphaned,
        "success_rate": succeeded / num_orders,
        "latencies": latencies,
        "throughput": num_orders / elapsed,
    }


async def _run_orchestration_once(
    num_orders: int, failure_rate: float, seed_offset: int
) -> dict:
    """Run all orders through the orchestration saga for one run."""
    await reset_db(DB_NAME)
    inventory = InventoryService(failure_rate=failure_rate, seed=42 + seed_offset)
    payment = PaymentService(failure_rate=failure_rate, seed=43 + seed_offset)
    driver = DriverService(failure_rate=failure_rate, seed=44 + seed_offset)

    orch = SagaOrchestrator(DB_NAME, inventory, payment, driver)
    await orch.init()

    results: list[OrchestratorResult] = []
    latencies: list[float] = []

    t_start = time.monotonic()
    for _ in range(num_orders):
        order = fake_order()
        result = await orch.execute(order)
        latencies.append(result.duration_ms)
        results.append(result)
    elapsed = time.monotonic() - t_start

    await orch.close()

    succeeded = sum(1 for r in results if r.success)
    failed = sum(1 for r in results if not r.success)
    compensations_needed = sum(r.compensations_needed for r in results)
    compensations_ok = sum(r.compensations_succeeded for r in results)
    compensations_failed = sum(r.compensations_failed for r in results)
    orphaned = sum(1 for r in results if not r.success and r.compensations_failed > 0)

    return {
        "succeeded": succeeded,
        "failed": failed,
        "compensations_needed": compensations_needed,
        "compensations_ok": compensations_ok,
        "compensations_failed": compensations_failed,
        "orphaned": orphaned,
        "success_rate": succeeded / num_orders,
        "latencies": latencies,
        "throughput": num_orders / elapsed,
    }


async def run_benchmark(
    num_orders: int = NUM_ORDERS,
    num_runs: int = NUM_RUNS,
    failure_rate: float = FAILURE_RATE,
) -> list[BenchmarkResult]:
    """Run saga benchmark and return two BenchmarkResults (choreography, orchestration)."""
    choreo_runs: list[dict] = []
    orch_runs: list[dict] = []

    for run_idx in range(num_runs):
        choreo_runs.append(
            await _run_choreography_once(num_orders, failure_rate, seed_offset=run_idx * 100)
        )
        orch_runs.append(
            await _run_orchestration_once(num_orders, failure_rate, seed_offset=run_idx * 100)
        )

    def _avg(runs: list[dict], key: str) -> float:
        return sum(r[key] for r in runs) / len(runs)

    def _avg_int(runs: list[dict], key: str) -> int:
        return round(sum(r[key] for r in runs) / len(runs))

    def _merged_latencies(runs: list[dict]) -> list[float]:
        all_lat: list[float] = []
        for r in runs:
            all_lat.extend(r["latencies"])
        return all_lat

    choreo_lat = _merged_latencies(choreo_runs)
    orch_lat = _merged_latencies(orch_runs)
    sorted_choreo = sorted(choreo_lat)
    sorted_orch = sorted(orch_lat)

    choreo_result = BenchmarkResult(
        chapter="Ch09",
        pattern="Saga (Choreography)",
        total_orders=num_orders,
        consistency_rate=_avg(choreo_runs, "success_rate"),
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=0,
        latency_p50_ms=statistics.median(choreo_lat),
        latency_p95_ms=sorted_choreo[int(len(sorted_choreo) * 0.95)],
        latency_p99_ms=sorted_choreo[int(len(sorted_choreo) * 0.99)],
        throughput_per_sec=_avg(choreo_runs, "throughput"),
        recovery_time_ms=0.0,
        extra={
            "succeeded": _avg_int(choreo_runs, "succeeded"),
            "failed": _avg_int(choreo_runs, "failed"),
            "compensations_needed": _avg_int(choreo_runs, "compensations_needed"),
            "compensations_ok": _avg_int(choreo_runs, "compensations_ok"),
            "orphaned": _avg_int(choreo_runs, "orphaned"),
        },
    )

    orch_result = BenchmarkResult(
        chapter="Ch09",
        pattern="Saga (Orchestration)",
        total_orders=num_orders,
        consistency_rate=_avg(orch_runs, "success_rate"),
        lost_events=0,
        ghost_events=0,
        duplicate_deliveries=0,
        latency_p50_ms=statistics.median(orch_lat),
        latency_p95_ms=sorted_orch[int(len(sorted_orch) * 0.95)],
        latency_p99_ms=sorted_orch[int(len(sorted_orch) * 0.99)],
        throughput_per_sec=_avg(orch_runs, "throughput"),
        recovery_time_ms=0.0,
        extra={
            "succeeded": _avg_int(orch_runs, "succeeded"),
            "failed": _avg_int(orch_runs, "failed"),
            "compensations_needed": _avg_int(orch_runs, "compensations_needed"),
            "compensations_ok": _avg_int(orch_runs, "compensations_ok"),
            "orphaned": _avg_int(orch_runs, "orphaned"),
        },
    )

    return [choreo_result, orch_result]
