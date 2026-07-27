#!/usr/bin/env bash
set -euo pipefail

if [ -f .env ]; then
  while IFS='=' read -r key value; do
    if [[ -z "${key}" || "${key}" == \#* ]]; then
      continue
    fi
    if [ -z "${!key:-}" ]; then
      export "${key}=${value}"
    fi
  done < .env
fi
