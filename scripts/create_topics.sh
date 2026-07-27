#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/load_env.sh"

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
KAFKA_TOPICS_BIN="${KAFKA_TOPICS_BIN:-kafka-topics.sh}"
if ! command -v "$KAFKA_TOPICS_BIN" >/dev/null 2>&1; then
  KAFKA_TOPICS_BIN="${KAFKA_HOME:-$HOME/kafka_2.12-2.7.0}/bin/kafka-topics.sh"
fi
TOPICS=(
  "${KAFKA_STATE_TOPIC:-aircraft-state-events}"
  "${KAFKA_ALERT_TOPIC:-aircraft-operational-alerts}"
  "${KAFKA_DEAD_LETTER_TOPIC:-aircraft-dead-letter-events}"
)

for topic in "${TOPICS[@]}"; do
  "$KAFKA_TOPICS_BIN" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions 3 \
    --replication-factor 1
done
