#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/../docker-compose.yml"

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; }

# ── 1. Check Docker ─────────────────────────────────────────────────────────
if ! command -v docker &>/dev/null; then
    error "Docker is not installed. Please install Docker first."
    exit 1
fi

if ! docker info &>/dev/null; then
    error "Docker daemon is not running. Please start Docker."
    exit 1
fi

info "Docker is available."

# ── 2. Start Temporal ───────────────────────────────────────────────────────
info "Starting Temporal server ..."
docker compose -f "$COMPOSE_FILE" up -d

# ── 3. Wait for Temporal to be healthy ──────────────────────────────────────
info "Waiting for Temporal to be ready on port 7233 ..."
MAX_WAIT=120
ELAPSED=0
until docker compose -f "$COMPOSE_FILE" exec -T temporal temporal operator cluster health 2>/dev/null | grep -q SERVING; do
    if [ $ELAPSED -ge $MAX_WAIT ]; then
        error "Temporal did not become healthy within ${MAX_WAIT}s"
        docker compose -f "$COMPOSE_FILE" logs temporal
        exit 1
    fi
    sleep 2
    ELAPSED=$((ELAPSED + 2))
    echo -n "."
done
echo ""
info "Temporal is healthy (waited ${ELAPSED}s)."

# ── 4. Start worker in background ──────────────────────────────────────────
info "Starting Temporal worker ..."
cd "$PROJECT_ROOT"
python -m production.saga_temporal.app.worker &
WORKER_PID=$!
sleep 2

if ! kill -0 $WORKER_PID 2>/dev/null; then
    error "Worker failed to start."
    exit 1
fi
info "Worker running (PID $WORKER_PID)."

# ── 5. Run the starter ─────────────────────────────────────────────────────
ORDER_COUNT="${1:-100}"
info "Running starter with --count $ORDER_COUNT ..."
python -m production.saga_temporal.app.starter --count "$ORDER_COUNT"

# ── 6. Print UI link ───────────────────────────────────────────────────────
echo ""
info "Visit http://localhost:8233 to see the Temporal UI"
echo ""

# ── 7. Comparison table ────────────────────────────────────────────────────
echo "============================================================"
echo "  Simulation vs Production Comparison"
echo "============================================================"
printf "  %-22s %-22s %-22s\n" "Aspect" "Ch09 (In-memory)" "Temporal"
printf "  %-22s %-22s %-22s\n" "----------------------" "----------------------" "----------------------"
printf "  %-22s %-22s %-22s\n" "State persistence" "SQLite" "Temporal server"
printf "  %-22s %-22s %-22s\n" "Retry logic" "Manual" "Automatic"
printf "  %-22s %-22s %-22s\n" "Compensation" "Manual chain" "try/except in workflow"
printf "  %-22s %-22s %-22s\n" "Visibility" "saga_state table" "Temporal UI (web)"
printf "  %-22s %-22s %-22s\n" "Durability" "Process-local" "Survives restarts"
printf "  %-22s %-22s %-22s\n" "Scaling" "Single process" "Multiple workers"
echo ""

# ── 8. Cleanup option ──────────────────────────────────────────────────────
echo -n "Shut down Temporal and worker? [y/N] "
read -r REPLY
if [[ "$REPLY" =~ ^[Yy]$ ]]; then
    info "Stopping worker (PID $WORKER_PID) ..."
    kill $WORKER_PID 2>/dev/null || true
    wait $WORKER_PID 2>/dev/null || true

    info "Stopping Temporal ..."
    docker compose -f "$COMPOSE_FILE" down

    info "Cleanup complete."
else
    info "Temporal is still running. To stop later:"
    echo "  kill $WORKER_PID"
    echo "  docker compose -f $COMPOSE_FILE down"
fi
