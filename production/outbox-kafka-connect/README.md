# Outbox Pattern with Kafka Connect (Production Demo)

This demo implements the **transactional outbox pattern** using real infrastructure:
PostgreSQL, Apache Kafka, and Kafka Connect with the Debezium Outbox Event Router SMT.

It mirrors **Ch02 (Transactional Outbox)** and **Ch03 (Polling Publisher)** from the
simulation chapters, replacing SQLite and custom Python polling with production-grade
CDC infrastructure.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   Producer (Python)                  │
│                                                      │
│   BEGIN TRANSACTION                                  │
│     INSERT INTO orders (...)                         │
│     INSERT INTO outbox_events (...)                  │
│   COMMIT                                             │
└──────────────────────┬──────────────────────────────┘
                       │ writes to
                       ▼
┌──────────────────────────────────────────────────────┐
│               PostgreSQL (WAL)                        │
│  ┌────────────┐  ┌──────────────────┐                │
│  │   orders    │  │  outbox_events   │                │
│  └────────────┘  └──────────┬───────┘                │
└─────────────────────────────┼────────────────────────┘
                              │ CDC (logical replication)
                              ▼
┌──────────────────────────────────────────────────────┐
│          Kafka Connect + Debezium                     │
│                                                       │
│  PostgresConnector reads outbox_events table          │
│  Outbox Event Router SMT:                             │
│    - Extracts payload as event value                  │
│    - Routes to topic by aggregate_type                │
│    - Sets event key to aggregate_id                   │
└──────────────────────┬───────────────────────────────┘
                       │ clean domain events
                       ▼
┌──────────────────────────────────────────────────────┐
│               Apache Kafka                            │
│                                                       │
│  Topic: fooddash.events.Order                         │
│    key = order_id                                     │
│    value = { order payload }                          │
└──────────────────────┬───────────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────────┐
│              Consumer (Python / aiokafka)              │
│                                                       │
│  Reads clean domain events                            │
│  (NOT raw CDC row changes)                            │
└──────────────────────────────────────────────────────┘
```

## Simulation vs Production

| Aspect | Ch02+Ch03 (SQLite) | Production (Kafka Connect) |
|---|---|---|
| DB | SQLite | PostgreSQL |
| Outbox reader | Python polling loop | Kafka Connect + SMT |
| Event format | Raw outbox rows | Clean domain events |
| Scaling | Single publisher | Connect workers scale |
| Exactly-once | At-least-once | Exactly-once possible |

## Why the Outbox Event Router SMT Matters

Without the SMT, Debezium publishes **raw CDC events** -- they contain the full row
structure (`before`, `after`, `source`, `op` fields) from the outbox table. Downstream
consumers must parse this envelope to extract the actual domain event.

With the Outbox Event Router SMT:
- The **payload** column becomes the Kafka message value (clean JSON).
- Events are **routed to topics** based on `aggregate_type` (e.g., `fooddash.events.Order`).
- The **message key** is set to `aggregate_id` for correct partitioning.
- Consumers see clean domain events, identical to what a custom publisher would produce.

## Prerequisites

- Docker and Docker Compose V2
- Python 3.12+
- `psycopg2` and `aiokafka` packages (`uv add psycopg2-binary aiokafka`)

## Quick Start

```bash
# Run the full demo (starts infra, registers connector, produces, consumes):
./scripts/run-demo.sh

# Or step by step:
docker compose up -d
# Wait for services, then:
curl -X POST http://localhost:8084/connectors \
  -H "Content-Type: application/json" \
  -d @outbox-connector.json

# In terminal 1:
python -m production.outbox-kafka-connect.app.consumer

# In terminal 2:
python -m production.outbox-kafka-connect.app.producer -n 10
```

## Ports

All ports are offset from the cdc-debezium demo so both can run simultaneously:

| Service | Port |
|---|---|
| PostgreSQL | 5433 |
| Zookeeper | 2182 |
| Kafka | 9093 |
| Kafka Connect | 8084 |

## Cleanup

```bash
docker compose down -v
```
