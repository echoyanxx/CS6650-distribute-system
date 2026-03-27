#!/usr/bin/env bash
set -euo pipefail

OUTPUT_PATH="${1:-database/backups/chatflow-$(date +%Y%m%d-%H%M%S).sql}"
mkdir -p "$(dirname "$OUTPUT_PATH")"

PGPASSWORD="${CHAT_DB_PASSWORD:-chatflowpass}" \
pg_dump \
  --host="${CHAT_DB_HOST:-localhost}" \
  --port="${CHAT_DB_PORT:-5432}" \
  --username="${CHAT_DB_USERNAME:-chatflow}" \
  --dbname="${CHAT_DB_NAME:-chatflow}" \
  --file="$OUTPUT_PATH"

echo "backup written to $OUTPUT_PATH"
