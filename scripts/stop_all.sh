#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"
. "$PROJECT_DIR/scripts/load_env.sh"
POSTGRES_HOME="${POSTGRES_HOME:-$PROJECT_DIR/.local/postgres}"
POSTGRES_DATA_DIR="${POSTGRES_DATA_DIR:-$PROJECT_DIR/.local/postgres-data}"

stop_service() {
  local name="$1"
  local pid_file="$PROJECT_DIR/logs/${name}_live.pid"

  if [ ! -f "$pid_file" ]; then
    echo "$name has no PID marker; it is already stopped or was started manually."
    return 0
  fi

  local pid
  pid="$(<"$pid_file")"
  if ! [[ "$pid" =~ ^[0-9]+$ ]]; then
    echo "$name has an invalid PID marker; removing it."
    unlink "$pid_file"
    return 0
  fi

  if kill -0 "$pid" 2>/dev/null; then
    echo "Stopping $name (PID $pid)..."
    kill -TERM -- -"$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 30); do
      if ! kill -0 "$pid" 2>/dev/null; then
        break
      fi
      sleep 1
    done
  fi

  if kill -0 "$pid" 2>/dev/null; then
    echo "$name did not stop after 30 seconds; forcing only its recorded process group to exit."
    kill -KILL -- -"$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true
  fi

  unlink "$pid_file"
  echo "$name stopped."
}

echo "Stopping the Aircraft Monitoring Platform..."

stop_service collector
stop_service silver_gold
stop_service bronze
stop_service airflow
stop_service grafana
stop_service kafka
stop_service zookeeper

if "$POSTGRES_HOME/bin/pg_ctl" -D "$POSTGRES_DATA_DIR" status >/dev/null 2>&1; then
  "$POSTGRES_HOME/bin/pg_ctl" \
    -D "$POSTGRES_DATA_DIR" \
    -l "$PROJECT_DIR/logs/postgres.log" \
    stop -m fast
else
  echo "PostgreSQL is already stopped."
fi

echo
if ss -ltn | grep -Eq ':(2181|3000|5432|8080|9092)[[:space:]]'; then
  echo "Warning: at least one project port is still open:"
  ss -ltnp | grep -E ':(2181|3000|5432|8080|9092)[[:space:]]' || true
else
  echo "All project ports are closed."
fi

echo "Project shutdown is complete. Data and checkpoints are preserved."
