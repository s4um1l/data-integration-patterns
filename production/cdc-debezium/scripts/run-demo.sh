#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
COMPOSE_DIR="$SCRIPT_DIR/.."

cd "$PROJECT_ROOT"

echo "============================================"
echo "  CDC with Debezium — Production Demo"
echo "============================================"
echo ""

# 1. Check Docker
echo "Step 1: Checking Docker …"
python "$PROJECT_ROOT/production/shared/docker_check.py" || exit 1
echo ""

# 2. Start infrastructure
echo "Step 2: Starting infrastructure (PostgreSQL, Kafka, Debezium) …"
docker compose -f "$COMPOSE_DIR/docker-compose.yml" up -d
echo ""

# 3. Wait for services to be healthy
echo "Step 3: Waiting for services to become healthy …"
echo "  (This may take 30–60 seconds on first run)"
echo ""

wait_for_healthy() {
    local service="$1"
    local max_wait=120
    local elapsed=0
    while [ $elapsed -lt $max_wait ]; do
        status=$(docker compose -f "$COMPOSE_DIR/docker-compose.yml" ps --format json "$service" 2>/dev/null \
            | python -c "import sys,json; print(json.loads(sys.stdin.read()).get('Health',''))" 2>/dev/null || echo "")
        if [ "$status" = "healthy" ]; then
            echo "  [$service] Healthy"
            return 0
        fi
        sleep 3
        elapsed=$((elapsed + 3))
        echo -ne "  [$service] Waiting … (${elapsed}s)\r"
    done
    echo "  [$service] TIMED OUT after ${max_wait}s"
    return 1
}

wait_for_healthy postgres
wait_for_healthy zookeeper
wait_for_healthy kafka
wait_for_healthy debezium-connect
echo ""

# 4. Register Debezium connector
echo "Step 4: Registering Debezium connector …"
RESPONSE=$(curl -s -o /dev/null -w "%{http_code}" -X POST \
    -H "Content-Type: application/json" \
    -d @"$COMPOSE_DIR/debezium-connector.json" \
    http://localhost:8083/connectors)

if [ "$RESPONSE" = "201" ] || [ "$RESPONSE" = "409" ]; then
    echo "  Connector registered (HTTP $RESPONSE)"
else
    echo "  WARNING: Unexpected response $RESPONSE"
    curl -s -X POST -H "Content-Type: application/json" \
        -d @"$COMPOSE_DIR/debezium-connector.json" \
        http://localhost:8083/connectors
fi
echo ""

# 5. Wait for connector to be RUNNING
echo "Step 5: Waiting for connector to be RUNNING …"
CONN_WAIT=0
while [ $CONN_WAIT -lt 60 ]; do
    STATE=$(curl -s http://localhost:8083/connectors/fooddash-orders-connector/status 2>/dev/null \
        | python -c "import sys,json; print(json.loads(sys.stdin.read())['connector']['state'])" 2>/dev/null || echo "")
    if [ "$STATE" = "RUNNING" ]; then
        echo "  Connector is RUNNING"
        break
    fi
    sleep 2
    CONN_WAIT=$((CONN_WAIT + 2))
    echo -ne "  Connector state: ${STATE:-unknown} (${CONN_WAIT}s)\r"
done
echo ""

# 6. Run producer
echo "Step 6: Producing orders into PostgreSQL …"
echo "  (Plain INSERTs — no outbox, no special CDC code)"
echo ""
PYTHONPATH="$PROJECT_ROOT" python "$COMPOSE_DIR/app/producer.py" --count 50
echo ""

# 7. Run consumer
echo "Step 7: Consuming change events from Kafka …"
echo "  (Debezium captured these from the PostgreSQL WAL)"
echo ""
PYTHONPATH="$PROJECT_ROOT" python "$COMPOSE_DIR/app/consumer.py" --count 50 --timeout 30
echo ""

# 8. Comparison
echo "============================================"
echo "  Simulation vs Production Comparison"
echo "============================================"
echo ""
printf "  %-22s %-22s %-22s\n" "Aspect" "Ch04 (SQLite)" "Production (Debezium)"
printf "  %-22s %-22s %-22s\n" "----------------------" "----------------------" "----------------------"
printf "  %-22s %-22s %-22s\n" "Database" "SQLite" "PostgreSQL 16"
printf "  %-22s %-22s %-22s\n" "Change capture" "Triggers" "WAL / pgoutput"
printf "  %-22s %-22s %-22s\n" "Event transport" "In-memory broker" "Apache Kafka"
printf "  %-22s %-22s %-22s\n" "App code changes" "None" "None"
printf "  %-22s %-22s %-22s\n" "Latency" "~6ms" "~100-500ms"
printf "  %-22s %-22s %-22s\n" "Scaling" "Single process" "Horizontally scalable"
echo ""
echo "Key takeaway: CDC works with ZERO application code changes."
echo "Same plain INSERTs — Debezium handles the rest."
echo ""

# 9. Wait for user
echo "============================================"
read -rp "Press Enter to tear down infrastructure (or Ctrl+C to keep running) …"
echo ""

# 10. Tear down
echo "Tearing down …"
docker compose -f "$COMPOSE_DIR/docker-compose.yml" down -v
echo "Done."
