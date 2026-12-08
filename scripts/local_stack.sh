#!/usr/bin/env bash
# Run the stack WITHOUT Docker (two replicas + mock payment as plain processes).
# Useful where Docker is unavailable, and it is how the kill -9 tests address
# a replica by PID. Requires a reachable Postgres in $DATABASE_URL.
#
#   scripts/local_stack.sh start|stop|restart|kill <1|2>|revive <1|2>|status
set -euo pipefail
cd "$(dirname "$0")/.."
RUN_DIR=${RUN_DIR:-/tmp/omnireserve-run}
mkdir -p "$RUN_DIR"
export DATABASE_URL=${DATABASE_URL:-postgresql://postgres@127.0.0.1:5432/omnireserve}
export PAYMENT_URL=${PAYMENT_URL:-http://127.0.0.1:9000}
PY=${PYTHON:-python3}

start_replica() {
  local i=$1
  REPLICA_ID=r$i nohup $PY -m uvicorn app.main:app --host 127.0.0.1 --port 800$i --log-level warning \
    >>"$RUN_DIR/r$i.log" 2>&1 &
  echo $! >"$RUN_DIR/r$i.pid"
}

start_payment() {
  nohup $PY -m uvicorn harness.mock_payment:app --host 127.0.0.1 --port 9000 --log-level warning \
    >>"$RUN_DIR/pay.log" 2>&1 &
  echo $! >"$RUN_DIR/pay.pid"
}

wait_ready() {
  for port in "$@"; do
    for _ in $(seq 1 60); do
      curl -sf "http://127.0.0.1:$port/${READY_PATH:-readyz}" >/dev/null 2>&1 && break
      sleep 0.25
    done
  done
}

stop_all() {
  for f in "$RUN_DIR"/*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; rm -f "$f"; done
  sleep 0.5
}

case "${1:-}" in
  start)   start_payment; READY_PATH=healthz wait_ready 9000; start_replica 1; start_replica 2; wait_ready 8001 8002; echo "stack up" ;;
  stop)    stop_all; echo "stack down" ;;
  restart) stop_all; "$0" start ;;
  kill)    kill -9 "$(cat "$RUN_DIR/r$2.pid")"; echo "kill -9 replica r$2 (pid $(cat "$RUN_DIR/r$2.pid"))" ;;
  revive)  start_replica "$2"; wait_ready "800$2"; echo "replica r$2 restarted" ;;
  status)  for p in 8001 8002; do printf "%s " "$p"; curl -s "http://127.0.0.1:$p/readyz" || printf "down"; echo; done ;;
  *) echo "usage: $0 start|stop|restart|kill N|revive N|status"; exit 2 ;;
esac
