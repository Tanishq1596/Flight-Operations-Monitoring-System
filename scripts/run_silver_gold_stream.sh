#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/load_env.sh"
export PYTHONPATH="$PWD:${PYTHONPATH:-}"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
SPARK_SUBMIT="${SPARK_SUBMIT:-$(command -v spark-submit || true)}"
if [ -z "$SPARK_SUBMIT" ] && [ -x "$HOME/.local/bin/spark-submit" ]; then
  SPARK_SUBMIT="$HOME/.local/bin/spark-submit"
fi
if [ -z "$SPARK_SUBMIT" ]; then
  echo "spark-submit not found. Set SPARK_SUBMIT=/path/to/spark-submit." >&2
  exit 1
fi

"$SPARK_SUBMIT" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.postgresql:postgresql:42.7.3 \
  spark/jobs/silver_gold_streaming.py
