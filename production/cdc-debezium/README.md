# CDC with Debezium -- Production Demo

This demo mirrors **Chapter 04 (Log-based CDC)** but replaces the SQLite
simulation with real production infrastructure: **PostgreSQL + Kafka +
Debezium**.

The key insight: CDC works with **zero application code changes**. The producer
writes plain `INSERT` statements to PostgreSQL. Debezium reads the
write-ahead log (WAL) and publishes change events to Kafka automatically.

## Prerequisites

- **Docker** (with Docker Compose V2)
- **Python 3.12+**
- **uv** for dependency management

## Quick Start

```bash
# From the project root
bash production/cdc-debezium/scripts/run-demo.sh
```

The script will:

1. Start PostgreSQL, Zookeeper, Kafka, and Debezium Connect
2. Register the Debezium connector for the `orders` table
3. Insert 50 orders into PostgreSQL (plain INSERTs)
4. Consume 50 change events from Kafka (captured by Debezium)
5. Print a simulation-vs-production comparison

## Architecture

```
                         PostgreSQL
                        +--------------------+
  producer.py --------->| INSERT INTO orders  |
  (plain SQL)           |                    |
                        | WAL (pgoutput)     |
                        +--------+-----------+
                                 |
                                 v
                        +--------------------+
                        | Debezium Connect   |
                        | (reads WAL via     |
                        |  replication slot) |
                        +--------+-----------+
                                 |
                                 v
                        +--------------------+
                        | Apache Kafka       |
                        | topic:             |
                        | fooddash.public.   |
                        |   orders           |
                        +--------+-----------+
                                 |
                                 v
                        +--------------------+
                        | consumer.py        |
                        | (reads change      |
                        |  events)           |
                        +--------------------+
```

## Simulation vs Production

| Aspect           | Ch04 (SQLite)    | Production (Debezium)  |
| ---------------- | ---------------- | ---------------------- |
| Database         | SQLite           | PostgreSQL 16          |
| Change capture   | Triggers         | WAL / pgoutput         |
| Event transport  | In-memory broker | Apache Kafka           |
| App code changes | None             | None                   |
| Latency          | ~6ms             | ~100-500ms             |
| Scaling          | Single process   | Horizontally scalable  |

## How Debezium Works

1. **WAL**: PostgreSQL writes every change to its write-ahead log. With
   `wal_level=logical`, the WAL includes enough detail for logical
   replication.

2. **Replication slot**: Debezium creates a replication slot
   (`fooddash_slot`) so PostgreSQL retains WAL segments until Debezium
   has consumed them.

3. **pgoutput plugin**: The standard logical decoding plugin ships with
   PostgreSQL. Debezium reads decoded changes through it.

4. **Kafka Connect**: Debezium runs as a Kafka Connect connector. It
   converts WAL changes into structured JSON events and publishes them
   to Kafka topics named `{prefix}.{schema}.{table}`.

5. **Consumers**: Any Kafka consumer can read the change events --
   analytics pipelines, search indexers, cache invalidators, or other
   microservices.

## Connector Configuration

The connector config is in `debezium-connector.json`. Key settings:

- `topic.prefix`: Namespace for Kafka topics (`fooddash`)
- `table.include.list`: Which tables to capture (`public.orders`)
- `plugin.name`: Logical decoding plugin (`pgoutput`)
- `slot.name`: Replication slot name (`fooddash_slot`)

## Cleanup

```bash
# Stop and remove all containers + volumes
docker compose -f production/cdc-debezium/docker-compose.yml down -v
```
