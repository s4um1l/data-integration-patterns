#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
COMPOSE_DIR="$SCRIPT_DIR/.."

# ── Colours ────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; }

# ── 1. Check Docker ────────────────────────────────────────────────
if ! command -v docker &>/dev/null; then
    error "Docker is not installed. Please install Docker first."
    exit 1
fi
if ! docker info &>/dev/null; then
    error "Docker daemon is not running. Please start Docker."
    exit 1
fi

info "Docker is available."

# ── 2. Start containers ───────────────────────────────────────────
info "Starting Zookeeper + Kafka..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" up -d

# ── 3. Wait for Kafka health ──────────────────────────────────────
info "Waiting for Kafka to be healthy..."
RETRIES=30
until docker compose -f "$COMPOSE_DIR/docker-compose.yml" exec -T kafka \
        kafka-broker-api-versions --bootstrap-server localhost:9094 &>/dev/null; do
    RETRIES=$((RETRIES - 1))
    if [ "$RETRIES" -le 0 ]; then
        error "Kafka did not become healthy in time."
        docker compose -f "$COMPOSE_DIR/docker-compose.yml" logs kafka
        exit 1
    fi
    echo -n "."
    sleep 2
done
echo ""
info "Kafka is healthy."

# ── 4. Create topic (ignore if it already exists) ─────────────────
info "Creating topic fooddash.orders (3 partitions)..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" exec -T kafka \
    kafka-topics --create \
        --topic fooddash.orders \
        --partitions 3 \
        --replication-factor 1 \
        --bootstrap-server kafka:29094 \
    2>/dev/null || warn "Topic may already exist -- continuing."

# ── 5. Start processor in background ─────────────────────────────
info "Starting stream processor in background..."
PYTHONPATH="$PROJECT_ROOT" uv run python "$COMPOSE_DIR/app/processor.py" --timeout 60 &
PROCESSOR_PID=$!
sleep 2  # give it a moment to connect

# ── 6. Run producer ──────────────────────────────────────────────
info "Running producer (500 events)..."
PYTHONPATH="$PROJECT_ROOT" uv run python "$COMPOSE_DIR/app/producer.py" --count 500 --delay-ms 5

# ── 7. Wait for processor ────────────────────────────────────────
info "Waiting for processor to finish..."
wait "$PROCESSOR_PID" || true

# ── 8. Comparison table ──────────────────────────────────────────
echo ""
echo "================================================================="
echo "        Ch10 (In-memory)  vs  Production (Kafka)"
echo "================================================================="
printf "%-22s %-22s %-22s\n" "Aspect" "Ch10" "This Demo"
echo "-----------------------------------------------------------------"
printf "%-22s %-22s %-22s\n" "Event transport"   "asyncio.Queue"      "Kafka topics"
printf "%-22s %-22s %-22s\n" "Partitioning"       "None"               "3 partitions"
printf "%-22s %-22s %-22s\n" "Consumer groups"    "None"               "Kafka consumer groups"
printf "%-22s %-22s %-22s\n" "Offset mgmt"        "Manual"             "Kafka offsets"
printf "%-22s %-22s %-22s\n" "Scaling"            "Single process"     "Add consumers/partition"
printf "%-22s %-22s %-22s\n" "Throughput"          "~2M events/s"       "Network-bound"
printf "%-22s %-22s %-22s\n" "State"              "In-memory"          "Persistent (Kafka log)"
echo "================================================================="

# ── 9. Cleanup ───────────────────────────────────────────────────
info "Stopping containers..."
docker compose -f "$COMPOSE_DIR/docker-compose.yml" down -v

info "Done."
