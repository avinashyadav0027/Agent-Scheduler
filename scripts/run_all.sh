#!/usr/bin/env bash
#
# run_all.sh — boot every long-running process in one command.
#
# Starts (in this order, with infra readiness checks first):
#   1. Celery worker     (gevent, c=2000 by default)
#   2. Reconciler        (PG safety net, every 30s)
#   3. Dispatchers       (one per shard, 16 by default — polls Redis every 50ms)
#   4. Preloader         (PG → Redis, every 30 min)
#
# Logs:
#   Each process logs to its own file under ./logs/. Use Ctrl-C to stop
#   everything (trap handler kills all children cleanly).
#
# Env overrides:
#   SHARD_COUNT     defaults to 16  (must match Timing.SHARD_COUNT)
#   LOG_DIR         defaults to ./logs
#   PYTHON          defaults to `python3` on PATH
#   SKIP_INFRA_WAIT 1 to skip docker readiness probes
#
set -euo pipefail

# ─── Resolve project root ─────────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

SHARD_COUNT="${SHARD_COUNT:-16}"
LOG_DIR="${LOG_DIR:-$PROJECT_ROOT/logs}"
PYTHON="${PYTHON:-python3}"
SKIP_INFRA_WAIT="${SKIP_INFRA_WAIT:-0}"

mkdir -p "$LOG_DIR"

# Make `src/` importable without a separate `pip install -e .` step.
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"

# ─── Process bookkeeping + clean shutdown ─────────────────────────────────────
pids=()
names=()

cleanup() {
    local exit_code=$?
    trap - INT TERM EXIT
    echo
    echo "[run_all] shutting down ${#pids[@]} processes..."
    # SIGTERM first — give them a chance to flush logs / commit in-flight txns.
    for i in "${!pids[@]}"; do
        if kill -0 "${pids[$i]}" 2>/dev/null; then
            kill -TERM "${pids[$i]}" 2>/dev/null || true
        fi
    done
    # Wait up to 5 seconds, then force-kill any survivors.
    for _ in $(seq 1 50); do
        local alive=0
        for pid in "${pids[@]}"; do
            kill -0 "$pid" 2>/dev/null && alive=$((alive + 1))
        done
        [ "$alive" -eq 0 ] && break
        sleep 0.1
    done
    for pid in "${pids[@]}"; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[run_all] done."
    exit "$exit_code"
}
trap cleanup INT TERM EXIT

# ─── Helpers ──────────────────────────────────────────────────────────────────
start() {
    local name="$1"
    shift
    local log="$LOG_DIR/${name}.log"
    echo "[run_all] starting $name (log: $log)"
    # Append-mode (`>>`) so previous runs' logs survive across restarts.
    # Print a separator so it's obvious where each session began.
    {
        echo ""
        echo "=================================================================="
        echo "=== session start  $(date '+%Y-%m-%dT%H:%M:%S')  pid=PLACEHOLDER ==="
        echo "=================================================================="
    } >>"$log"
    "$@" >>"$log" 2>&1 &
    pids+=($!)
    names+=("$name")
}

wait_for_container() {
    local container="$1"
    local probe="$2"
    local label="$3"
    if [ "$SKIP_INFRA_WAIT" = "1" ]; then
        return
    fi
    echo -n "[run_all] waiting for $label..."
    for _ in $(seq 1 60); do
        if docker exec "$container" $probe >/dev/null 2>&1; then
            echo " ready"
            return
        fi
        echo -n "."
        sleep 1
    done
    echo
    echo "[run_all] ERROR: $label not ready after 60s. Is 'docker compose up -d' running?" >&2
    exit 1
}

# ─── Infra readiness ──────────────────────────────────────────────────────────
wait_for_container "agent_scheduler_pg" \
    "pg_isready -U scheduler -d agent_scheduler" \
    "Postgres"

wait_for_container "agent_scheduler_redis_scheduler" \
    "redis-cli ping" \
    "Redis-scheduler"

wait_for_container "agent_scheduler_redis_broker" \
    "redis-cli ping" \
    "Redis-broker"

# ─── Launch processes ─────────────────────────────────────────────────────────
# Worker first so it can drain anything queued from a previous run before
# the dispatchers start pushing fresh tasks.
start worker "$PYTHON" -m agent_scheduler.entrypoints.run_worker

start reconciler "$PYTHON" -m agent_scheduler.entrypoints.run_reconciler

for s in $(seq 0 $((SHARD_COUNT - 1))); do
    start "dispatcher-$s" "$PYTHON" -m agent_scheduler.entrypoints.run_dispatcher --shard "$s"
done

start preloader "$PYTHON" -m agent_scheduler.entrypoints.run_preloader

# ─── Done — tail logs until interrupted ───────────────────────────────────────
echo
echo "[run_all] started ${#pids[@]} processes."
echo "[run_all] PIDs: ${pids[*]}"
echo "[run_all] tailing logs from $LOG_DIR/ (Ctrl-C to stop everything)..."
echo

# `tail -F` survives log rotation and follows new lines.
# When the user hits Ctrl-C, the EXIT trap cleans up children.
tail -F "$LOG_DIR"/*.log
