#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/load_env.sh"

export PGPASSWORD="${POSTGRES_PASSWORD:-aircraft}"
psql \
  --host "${POSTGRES_HOST:-localhost}" \
  --port "${POSTGRES_PORT:-5432}" \
  --username "${POSTGRES_USER:-aircraft}" \
  --dbname "${POSTGRES_DB:-aircraft_ops}" \
  --file sql/init.sql
