#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/load_env.sh"

ADMIN_USER="${POSTGRES_ADMIN_USER:-postgres}"
DB="${POSTGRES_DB:-aircraft_ops}"
APP_USER="${POSTGRES_USER:-aircraft}"
APP_PASSWORD="${POSTGRES_PASSWORD:-aircraft}"

psql --username "$ADMIN_USER" --dbname postgres <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$APP_USER') THEN
    CREATE ROLE $APP_USER LOGIN PASSWORD '$APP_PASSWORD';
  END IF;
END
\$\$;

SELECT 'CREATE DATABASE $DB OWNER $APP_USER'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '$DB')\gexec
SQL

echo "PostgreSQL database '$DB' and role '$APP_USER' are ready."
