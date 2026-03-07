#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_DIR="${QUEUE_BACKED_LOAD_TEST_VENV:-/tmp/chatflow-monitoring-venv}"

if [[ ! -x "$VENV_DIR/bin/python" ]]; then
  python3 -m venv "$VENV_DIR"
  "$VENV_DIR/bin/pip" install -q -r "$ROOT_DIR/monitoring/requirements.txt"
fi

exec "$VENV_DIR/bin/python" "$ROOT_DIR/monitoring/queue_backed_load_tester.py" "$@"
