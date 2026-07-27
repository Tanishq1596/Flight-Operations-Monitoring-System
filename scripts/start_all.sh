#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

. "$PROJECT_DIR/scripts/load_env.sh"
KAFKA_DIR="${KAFKA_HOME:-$HOME/kafka_2.12-2.7.0}"
POSTGRES_HOME="${POSTGRES_HOME:-$PROJECT_DIR/.local/postgres}"
POSTGRES_DATA_DIR="${POSTGRES_DATA_DIR:-$PROJECT_DIR/.local/postgres-data}"
GRAFANA_HOME="${GRAFANA_HOME:-$PROJECT_DIR/.local/grafana}"
export PATH="$POSTGRES_HOME/bin:$HOME/.local/bin:$PATH"
export LD_LIBRARY_PATH="$POSTGRES_HOME/lib:${LD_LIBRARY_PATH:-}"

mkdir -p logs logs/grafana data/grafana data/grafana/plugins

wait_for_port() {
  local port="$1"
  local service="$2"
  local timeout="$3"
  local elapsed=0

  while [ "$elapsed" -lt "$timeout" ]; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      exec 3>&-
      echo "$service is ready on port $port."
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done

  echo "$service did not become ready within ${timeout}s. Check its log in $PROJECT_DIR/logs/." >&2
  return 1
}

start_service() {
  local name="$1"
  shift
  local pid_file="$PROJECT_DIR/logs/${name}_live.pid"
  local log_file="$PROJECT_DIR/logs/${name}_live.log"

  if [ -f "$pid_file" ]; then
    local existing_pid
    existing_pid="$(<"$pid_file")"
    if [[ "$existing_pid" =~ ^[0-9]+$ ]] && kill -0 "$existing_pid" 2>/dev/null; then
      echo "$name is already running with PID $existing_pid."
      return 0
    fi
  fi

  setsid "$@" >>"$log_file" 2>&1 </dev/null &
  local pid="$!"
  echo "$pid" >"$pid_file"
  sleep 1

  if ! kill -0 "$pid" 2>/dev/null; then
    echo "$name failed to start. Check $log_file." >&2
    return 1
  fi
  echo "Started $name with PID $pid."
}

echo "Starting the Aircraft Monitoring Platform..."

if "$POSTGRES_HOME/bin/pg_ctl" -D "$POSTGRES_DATA_DIR" status >/dev/null 2>&1; then
  echo "PostgreSQL is already running."
else
  "$POSTGRES_HOME/bin/pg_ctl" \
    -D "$POSTGRES_DATA_DIR" \
    -l "$PROJECT_DIR/logs/postgres.log" \
    -o "-p 5432" start
fi
wait_for_port 5432 PostgreSQL 30

start_service zookeeper \
  "$KAFKA_DIR/bin/zookeeper-server-start.sh" \
  "$KAFKA_DIR/config/zookeeper.properties"
wait_for_port 2181 ZooKeeper 45

start_service kafka \
  "$KAFKA_DIR/bin/kafka-server-start.sh" \
  "$KAFKA_DIR/config/server.properties"
wait_for_port 9092 Kafka 60

"$PROJECT_DIR/scripts/create_topics.sh"
"$PROJECT_DIR/scripts/init_postgres.sh"

start_service grafana env \
  AIRCRAFT_PROJECT_HOME="$PROJECT_DIR" \
  GF_PATHS_DATA="$PROJECT_DIR/data/grafana" \
  GF_PATHS_LOGS="$PROJECT_DIR/logs/grafana" \
  GF_PATHS_PLUGINS="$PROJECT_DIR/data/grafana/plugins" \
  GF_PATHS_PROVISIONING="$PROJECT_DIR/grafana/provisioning" \
  GF_SECURITY_ADMIN_USER=admin \
  GF_SECURITY_ADMIN_PASSWORD=admin \
  "$GRAFANA_HOME/bin/grafana" server \
  --homepath "$GRAFANA_HOME" \
  --config "$GRAFANA_HOME/conf/defaults.ini" \
  --packaging=tar
wait_for_port 3000 Grafana 45

start_service airflow env \
  AIRFLOW_HOME="$PROJECT_DIR/data/airflow" \
  AIRCRAFT_PROJECT_HOME="$PROJECT_DIR" \
  LAKEHOUSE_PATH="$PROJECT_DIR/data/lakehouse" \
  POSTGRES_HOST=localhost \
  POSTGRES_PORT=5432 \
  POSTGRES_DB=aircraft_ops \
  POSTGRES_USER=aircraft \
  POSTGRES_PASSWORD=aircraft \
  airflow standalone
wait_for_port 8080 Airflow 90

start_service bronze env \
  SPARK_CHECKPOINT_PATH="$PROJECT_DIR/data/checkpoints/live-presentation-bronze" \
  bash "$PROJECT_DIR/scripts/run_bronze_stream.sh"
start_service silver_gold env \
  SPARK_CHECKPOINT_PATH="$PROJECT_DIR/data/checkpoints/live-presentation-silver" \
  bash "$PROJECT_DIR/scripts/run_silver_gold_stream.sh"
start_service collector bash "$PROJECT_DIR/scripts/run_collector.sh"

echo
echo "All project services have been started."
echo "Grafana: http://localhost:3000"
echo "Airflow: http://localhost:8080"
echo "Grafana login: admin / admin"
echo "Logs: $PROJECT_DIR/logs/"
echo
echo "To stop everything, run: ./scripts/stop_all.sh"
