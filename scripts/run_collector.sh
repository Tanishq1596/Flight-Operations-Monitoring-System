#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/load_env.sh"
PYTHON_BIN="${PYTHON_BIN:-$PWD/.venv/bin/python}"
"$PYTHON_BIN" -m collector.opensky_collector
