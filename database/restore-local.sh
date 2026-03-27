#!/usr/bin/env bash
set -euo pipefail

INPUT_PATH="${1:-}"
if [[ -z "$INPUT_PATH" || ! -f "$INPUT_PATH" ]]; then
  echo "usage: $0 <backup.sql>" >&2
  exit 1
fi

PGPASSWORD="${CHAT_DB_PASSWORD:-chatflowpass}" \
psql \
  --host="${CHAT_DB_HOST:-localhost}" \
  --port="${CHAT_DB_PORT:-5432}" \
  --username="${CHAT_DB_USERNAME:-chatflow}" \
  --dbname="${CHAT_DB_NAME:-chatflow}" \
  --file="$INPUT_PATH"

echo "restore completed from $INPUT_PATH"
