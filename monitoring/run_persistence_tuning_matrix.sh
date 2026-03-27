#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS_DIR="${RESULTS_DIR:-$ROOT_DIR/load-tests/results/tuning}"
SERVER_HOST="${SERVER_HOST:-localhost}"
SERVER_PORT="${SERVER_PORT:-8080}"
CONSUMER_HOST="${CONSUMER_HOST:-localhost}"
CONSUMER_PORT="${CONSUMER_PORT:-8081}"
SCHEME="${SCHEME:-ws}"
TOTAL_MESSAGES="${TOTAL_MESSAGES:-30000}"
ROOM_COUNT="${ROOM_COUNT:-20}"
WARMUP_THREADS="${WARMUP_THREADS:-32}"
WARMUP_MESSAGES_PER_THREAD="${WARMUP_MESSAGES_PER_THREAD:-1000}"
MAIN_THREADS="${MAIN_THREADS:-64}"
MONITOR_DURATION_SECONDS="${MONITOR_DURATION_SECONDS:-120}"
JAVA_BIN="${JAVA_BIN:-java}"
MONITOR_VENV_DIR="${QUEUE_BACKED_LOAD_TEST_VENV:-/tmp/chatflow-monitoring-venv}"
CONSUMER_LOG_DIR="$RESULTS_DIR/consumer-logs"
COMBOS=("100:100" "500:100" "500:500" "1000:500" "5000:1000")

mkdir -p "$RESULTS_DIR" "$CONSUMER_LOG_DIR"

if [[ ! -x "$MONITOR_VENV_DIR/bin/python" ]]; then
  python3 -m venv "$MONITOR_VENV_DIR"
  "$MONITOR_VENV_DIR/bin/pip" install -q -r "$ROOT_DIR/monitoring/requirements.txt"
fi

pushd "$ROOT_DIR/consumer-v3" >/dev/null
mvn -q -DskipTests package
popd >/dev/null

CONSUMER_JAR="$ROOT_DIR/consumer-v3/target/chatflow-chat-consumer-v3-0.0.1-SNAPSHOT.jar"
SUMMARY_CSV="$RESULTS_DIR/summary.csv"
echo "batch_size,flush_interval_ms,overall_throughput,dlq_depth,client_log,report_json" > "$SUMMARY_CSV"

current_dlq_depth() {
  curl -s -u "${RABBITMQ_USERNAME:-guest}:${RABBITMQ_PASSWORD:-guest}" \
    "http://${RABBITMQ_MANAGEMENT_HOST:-localhost}:${RABBITMQ_MANAGEMENT_PORT:-15672}/api/queues/%2F/chat.persistence.dlq" \
    | python3 -c 'import json,sys; payload=json.load(sys.stdin); print(int(payload.get("messages", 0)))'
}

start_consumer() {
  local batch_size="$1"
  local flush_interval="$2"
  local log_path="$3"

  pkill -f 'chatflow-chat-consumer-v3-0.0.1-SNAPSHOT.jar' || true
  if lsof -tiTCP:"$CONSUMER_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
    lsof -tiTCP:"$CONSUMER_PORT" -sTCP:LISTEN | xargs kill -TERM || true
    sleep 2
  fi
  nohup env \
    CHAT_DB_BATCH_SIZE="$batch_size" \
    CHAT_DB_FLUSH_INTERVAL_MS="$flush_interval" \
    CHAT_DB_WRITER_THREADS="${CHAT_DB_WRITER_THREADS:-2}" \
    CHAT_STATS_WORKER_THREADS="${CHAT_STATS_WORKER_THREADS:-2}" \
    CHAT_DB_URL="${CHAT_DB_URL:-jdbc:postgresql://localhost:5432/chatflow}" \
    CHAT_DB_USERNAME="${CHAT_DB_USERNAME:-chatflow}" \
    CHAT_DB_PASSWORD="${CHAT_DB_PASSWORD:-chatflowpass}" \
    $JAVA_BIN -jar "$CONSUMER_JAR" \
    > "$log_path" 2>&1 &
  sleep 8
}

for combo in "${COMBOS[@]}"; do
  batch_size="${combo%%:*}"
  flush_interval="${combo##*:}"
  run_id="batch${batch_size}-flush${flush_interval}"
  consumer_log="$CONSUMER_LOG_DIR/${run_id}.log"
  client_log="$RESULTS_DIR/${run_id}-client.txt"
  report_json="$RESULTS_DIR/${run_id}-report.json"
  metrics_csv="$RESULTS_DIR/${run_id}-metrics.csv"
  dlq_before="$(current_dlq_depth)"

  start_consumer "$batch_size" "$flush_interval" "$consumer_log"

  "$MONITOR_VENV_DIR/bin/python" "$ROOT_DIR/monitoring/collect_local_persistence_metrics.py" \
    --output-csv "$metrics_csv" \
    --duration-seconds "$MONITOR_DURATION_SECONDS" \
    --interval-seconds 5 \
    --consumer-host "$CONSUMER_HOST" \
    --consumer-port "$CONSUMER_PORT" \
    --server-host "$SERVER_HOST" \
    --server-port "$SERVER_PORT" &
  monitor_pid=$!

  "$ROOT_DIR/monitoring/run_queue_backed_load_test.sh" \
    --host="$SERVER_HOST" \
    --port="$SERVER_PORT" \
    --scheme="$SCHEME" \
    --consumerHost="$CONSUMER_HOST" \
    --consumerPort="$CONSUMER_PORT" \
    --totalMessages="$TOTAL_MESSAGES" \
    --warmupThreads="$WARMUP_THREADS" \
    --warmupMessagesPerThread="$WARMUP_MESSAGES_PER_THREAD" \
    --mainThreads="$MAIN_THREADS" \
    --roomCount="$ROOM_COUNT" \
    --reportJsonOut="$report_json" \
    > "$client_log"

  wait "$monitor_pid" || true

  throughput="$(awk '/Overall throughput:/ {print $(NF-1)}' "$client_log" | tail -n1)"
  dlq_after="$(current_dlq_depth)"
  dlq_depth="$((dlq_after - dlq_before))"

  echo "$batch_size,$flush_interval,$throughput,$dlq_depth,$client_log,$report_json" >> "$SUMMARY_CSV"
done

python3 - "$SUMMARY_CSV" <<'PY'
import csv
import sys
from pathlib import Path

rows = list(csv.DictReader(Path(sys.argv[1]).read_text().splitlines()))
valid = [row for row in rows if row["overall_throughput"] and row["dlq_depth"] in {"", "0", "0.0"}]
if not valid:
    print("No zero-DLQ runs found. Inspect summary manually.")
    raise SystemExit(0)
best = max(valid, key=lambda row: float(row["overall_throughput"]))
print(
    "Best configuration: "
    f"batch_size={best['batch_size']} flush_interval_ms={best['flush_interval_ms']} "
    f"throughput={best['overall_throughput']}"
)
PY
