#!/usr/bin/env bash
set -euo pipefail

python3 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
mkdir -p data/lakehouse data/checkpoints logs

if [ ! -f .env ]; then
  cp .env.example .env
fi

echo "Local Python environment is ready. Activate it with: source .venv/bin/activate"
