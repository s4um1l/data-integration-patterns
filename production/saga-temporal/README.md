# Saga Pattern with Temporal -- Production Demo

This demo mirrors Ch09 (saga pattern for FoodDash orders) but replaces the
in-memory orchestrator with **Temporal** for durable execution. The point:
Temporal handles durability, retry, and visibility automatically -- you just
write the workflow logic.

> Write your workflow as if it can't fail. Temporal makes it durable.

## Architecture

```
                    Temporal Server (Docker)
                    +-----------------------+
                    |  gRPC :7233           |
 starter.py -----> |  Web UI :8233         | <----- worker.py
 (starts            |  SQLite persistence   |        (polls task queue,
  workflows)        +-----------------------+         runs activities)

 Workflow: OrderSagaWorkflow
   Step 1: reserve_inventory  -->  on fail: stop
   Step 2: charge_payment     -->  on fail: release_inventory
   Step 3: assign_driver      -->  on fail: refund_payment, release_inventory
```

The **starter** submits N workflow executions to Temporal. The **worker**
picks them up from the `fooddash-orders` task queue and runs the saga steps
as Temporal activities. Temporal automatically handles:

- **Retry** -- failed activities are retried up to 3 times
- **Durability** -- workflow state survives process/container restarts
- **Visibility** -- every workflow execution is inspectable in the Temporal UI

## Simulation vs Production Comparison

| Aspect            | Ch09 (In-memory)   | Production (Temporal) |
|-------------------|--------------------|-----------------------|
| State persistence | SQLite             | Temporal server       |
| Retry logic       | Manual             | Automatic (configurable) |
| Compensation      | Manual chain       | try/except in workflow |
| Visibility        | saga_state table   | Temporal UI (web)     |
| Durability        | Process-local      | Survives restarts     |
| Scaling           | Single process     | Multiple workers      |

## Prerequisites

- Docker (for the Temporal server)
- Python 3.11+ with the `temporalio` SDK

## Quick Start

```bash
# From the repository root:
bash production/saga-temporal/scripts/run-demo.sh

# Or manually:
docker compose -f production/saga-temporal/docker-compose.yml up -d

# Wait for Temporal to be healthy, then:
python -m production.saga_temporal.app.worker &
python -m production.saga_temporal.app.starter --count 100
```

## Temporal UI

After starting the demo, visit **http://localhost:8233** to see the Temporal UI.
You can inspect:

- **Workflow list** -- all order saga executions with status (Completed/Failed)
- **Workflow detail** -- step-by-step event history for each saga
- **Activity results** -- inputs, outputs, and retry attempts for each activity
- **Pending activities** -- any activities currently being retried

The UI provides the same observability that Ch09 achieved through the
`saga_state` SQLite table, but with no application code required.

## Why Temporal

Ch09 demonstrates the saga pattern from scratch: manual state persistence,
manual retry logic, manual compensation chains. This is valuable for
understanding the pattern. But in production, you want a platform that handles
the infrastructure concerns:

1. **Durability** -- Temporal persists every workflow event. If your worker
   crashes mid-saga, another worker picks up exactly where it left off.

2. **Automatic retries** -- Configure retry policies declaratively. No need
   to write retry loops or exponential backoff.

3. **Compensation as code** -- Compensating actions are just `try/except`
   blocks in your workflow. No separate compensation chain abstraction needed.

4. **Visibility** -- The Temporal UI gives you full workflow execution history,
   searchable and filterable, with no instrumentation code.

5. **Scaling** -- Run multiple workers. Temporal distributes work via task
   queues automatically.

## Cleanup

```bash
docker compose -f production/saga-temporal/docker-compose.yml down
```
