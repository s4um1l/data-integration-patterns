#!/usr/bin/env bash
# Run the Outbox + Kafka Connect production demo.
#
# Usage:
#   ./scripts/run-demo.sh          # full lifecycle
#   ./scripts/run-demo.sh --skip-infra  # skip docker compose (already running)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ROOT_DIR="$(cd "$PROJECT_DIR/../.." && pwd)"

COMPOSE_FILE="$PROJECT_DIR/docker-compose.yml"
CONNECTOR_JSON="$PROJECT_DIR/outbox-connector.json"

CONNECT_URL="http://localhost:8084"
SKIP_INFRA=false

for arg in "$@"; do
  case "$arg" in
    --skip-infra) SKIP_INFRA=true ;;
  esac
done

cleanup() {
  echo ""
  echo "--- Cleaning up ---"
  if [ "$SKIP_INFRA" = false ]; then
    docker compose -f "$COMPOSE_FILE" down -v 2>/dev/null || true
  fi
  echo "Done."
}
trap cleanup EXIT

echo "========================================="
echo "  Outbox + Kafka Connect Production Demo"
echo "========================================="
echo ""

# 1. Start infrastructure.
if [ "$SKIP_INFRA" = false ]; then
  echo "--- Starting infrastructure (PostgreSQL, Kafka, Kafka Connect) ---"
  docker compose -f "$COMPOSE_FILE" up -d
  echo ""

  echo "--- Waiting for services to be healthy ---"
  echo "  (This may take 30-60 seconds on first run)"
  echo ""

  # Wait for Kafka Connect REST API.
  for i in $(seq 1 60); do
    if curl -sf "$CONNECT_URL/connectors" > /dev/null 2>&1; then
      echo "  Kafka Connect is ready."
      break
    fi
    if [ "$i" -eq 60 ]; then
      echo "ERROR: Kafka Connect did not start within 120 seconds."
      echo "Check: docker compose -f $COMPOSE_FILE logs kafka-connect"
      exit 1
    fi
    printf "  Waiting for Kafka Connect... (%d/60)\r" "$i"
    sleep 2
  done
  echo ""
else
  echo "--- Skipping infrastructure (--skip-infra) ---"
  echo ""
fi

# 2. Register the outbox connector.
echo "--- Registering Outbox Event Router connector ---"
RESPONSE=$(curl -sf -X POST "$CONNECT_URL/connectors" \
  -H "Content-Type: application/json" \
  -d @"$CONNECTOR_JSON" 2>&1) || {
    # Connector may already exist -- try updating config instead.
    echo "  Connector may already exist, updating config..."
    CONNECTOR_NAME=$(python3 -c "import json; print(json.load(open('$CONNECTOR_JSON'))['name'])")
    CONFIG=$(python3 -c "import json; print(json.dumps(json.load(open('$CONNECTOR_JSON'))['config']))")
    curl -sf -X PUT "$CONNECT_URL/connectors/$CONNECTOR_NAME/config" \
      -H "Content-Type: application/json" \
      -d "$CONFIG" > /dev/null
  }
echo "  Connector registered."
echo ""

# Give the connector a moment to start snapshotting.
sleep 3

# 3. Show connector status.
echo "--- Connector status ---"
CONNECTOR_NAME=$(python3 -c "import json; print(json.load(open('$CONNECTOR_JSON'))['name'])")
curl -sf "$CONNECT_URL/connectors/$CONNECTOR_NAME/status" | python3 -m json.tool
echo ""

# 4. Start consumer in background.
echo "--- Starting consumer (background) ---"
python3 "$PROJECT_DIR/app/consumer.py" &
CONSUMER_PID=$!
sleep 2
echo ""

# 5. Produce orders.
echo "--- Producing orders with outbox events ---"
python3 "$PROJECT_DIR/app/producer.py" -n 5 -d 1.5
echo ""

# Wait a bit for events to flow through Connect.
echo "--- Waiting for events to flow through Kafka Connect ---"
sleep 5

# 6. Stop consumer.
echo ""
echo "--- Stopping consumer ---"
kill $CONSUMER_PID 2>/dev/null || true
wait $CONSUMER_PID 2>/dev/null || true
echo ""

echo "========================================="
echo "  Demo complete!"
echo ""
echo "  What happened:"
echo "    1. Producer wrote orders + outbox events to PostgreSQL"
echo "    2. Kafka Connect (Debezium) captured outbox rows via CDC"
echo "    3. Outbox Event Router SMT extracted clean domain events"
echo "    4. Events appeared on 'fooddash.events.Order' topic"
echo "    5. Consumer read clean events (not raw CDC changes)"
echo ""
echo "  Compare with Ch02+Ch03 simulation:"
echo "    - No custom polling publisher needed"
echo "    - Kafka Connect handles CDC automatically"
echo "    - Outbox SMT produces clean events, not row changes"
echo "    - Scales with Connect worker count"
echo "========================================="
