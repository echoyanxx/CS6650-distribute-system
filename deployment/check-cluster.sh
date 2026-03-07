#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_PATH="${1:-$ROOT_DIR/deployment/cluster.env}"

if [[ ! -f "$CONFIG_PATH" ]]; then
  echo "Missing config: $CONFIG_PATH" >&2
  exit 1
fi

# shellcheck source=/dev/null
source "$CONFIG_PATH"

echo "ALB"
curl -sS "http://$ALB_DNS/health"
echo
echo

echo "Consumer"
curl -sS "http://$CONSUMER_PUBLIC:8081/health"
echo
echo

for idx in "${!SERVER_PUBLICS[@]}"; do
  host="${SERVER_PUBLICS[$idx]}"
  echo "Server $((idx + 1)) - $host"
  curl -sS "http://$host:8080/health"
  echo
  echo
done

