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

CLIENT_THREADS_LIST=(${CLIENT_THREADS_LIST:-64 128 256 512})
CONSUMER_WORKERS_LIST=(${CONSUMER_WORKERS_LIST:-10 20 40 80})
TOTAL_MESSAGES="${TOTAL_MESSAGES:-500000}"
WARMUP_THREADS="${WARMUP_THREADS:-32}"
WARMUP_MESSAGES_PER_THREAD="${WARMUP_MESSAGES_PER_THREAD:-1000}"
ROOM_COUNT="${ROOM_COUNT:-20}"
CONNECTIONS_PER_ROOM="${CONNECTIONS_PER_ROOM:-3}"
MONITOR_DURATION_SECONDS="${MONITOR_DURATION_SECONDS:-90}"
RESULTS_DIR="${RESULTS_DIR:-$ROOT_DIR/results/part4}"
LOAD_TEST_WRAPPER="$ROOT_DIR/monitoring/run_queue_backed_load_test.sh"

mkdir -p "$RESULTS_DIR"

SSH_OPTS=(-i "$KEY_PATH" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o LogLevel=ERROR)
target_urls=()
for private_ip in "${SERVER_PRIVATES[@]}"; do
  target_urls+=("http://$private_ip:8080")
done
fanout_targets="$(IFS=,; printf '%s' "${target_urls[*]}")"

restart_consumer() {
  local workers="$1"
  ssh "${SSH_OPTS[@]}" "$SSH_USER@$CONSUMER_PUBLIC" "\
    pkill -f '^java -jar $CHAT_CONSUMER_JAR_REMOTE' || true; \
    nohup env \
      CHAT_RABBITMQ_HOST='$RABBIT_PRIVATE' \
      CHAT_RABBITMQ_PORT='$CHAT_RABBITMQ_PORT' \
      CHAT_RABBITMQ_USERNAME='$CHAT_RABBITMQ_USERNAME' \
      CHAT_RABBITMQ_PASSWORD='$CHAT_RABBITMQ_PASSWORD' \
      CHAT_RABBITMQ_VHOST='$CHAT_RABBITMQ_VHOST' \
      CHAT_CONSUMER_BROADCAST_TARGETS='$fanout_targets' \
      CHAT_CONSUMER_MIN_WORKERS='$workers' \
      CHAT_CONSUMER_MAX_WORKERS='$workers' \
      CHAT_CONSUMER_BACKLOG_PER_WORKER='${CHAT_CONSUMER_BACKLOG_PER_WORKER}' \
      CHAT_CONSUMER_PREFETCH_COUNT='${CHAT_CONSUMER_PREFETCH_COUNT}' \
      CHAT_CONSUMER_BATCH_ACK_SIZE='${CHAT_CONSUMER_BATCH_ACK_SIZE}' \
      CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE='${CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE}' \
      CHAT_CONSUMER_MONITOR_INTERVAL_MS='${CHAT_CONSUMER_MONITOR_INTERVAL_MS}' \
      CHAT_CONSUMER_IDLE_SLEEP_MS='${CHAT_CONSUMER_IDLE_SLEEP_MS}' \
      CHAT_CONSUMER_RETRY_BACKOFF_MS='${CHAT_CONSUMER_RETRY_BACKOFF_MS}' \
      $JAVA_BIN -jar '$CHAT_CONSUMER_JAR_REMOTE' \
      > '$CHAT_CONSUMER_LOG_REMOTE' 2>&1 &"
  sleep 8
}

for client_threads in "${CLIENT_THREADS_LIST[@]}"; do
  for consumer_workers in "${CONSUMER_WORKERS_LIST[@]}"; do
    run_id="ct${client_threads}-cw${consumer_workers}-pf${CHAT_CONSUMER_PREFETCH_COUNT}-ba${CHAT_CONSUMER_BATCH_ACK_SIZE}-pb${CHAT_CONSUMER_MAX_MESSAGES_PER_QUEUE_PER_CYCLE}"
    echo "Running $run_id"

    restart_consumer "$consumer_workers"

    metrics_csv="$RESULTS_DIR/${run_id}-cluster.csv"
    client_csv="$RESULTS_DIR/${run_id}-client.csv"
    client_log="$RESULTS_DIR/${run_id}-client.txt"
    summary_md="$RESULTS_DIR/${run_id}-queue-summary.md"

    python3 "$ROOT_DIR/monitoring/collect_cluster_metrics.py" \
      --output-csv "$metrics_csv" \
      --duration-seconds "$MONITOR_DURATION_SECONDS" \
      --interval-seconds 5 \
      --alb-dns "$ALB_DNS" \
      --consumer-public "$CONSUMER_PUBLIC" \
      --server-publics "${SERVER_PUBLICS[@]}" \
      --rabbit-public "$RABBIT_PUBLIC" \
      --rabbit-user "$CHAT_RABBITMQ_USERNAME" \
      --rabbit-password "$CHAT_RABBITMQ_PASSWORD" \
      --rabbit-vhost "$CHAT_RABBITMQ_VHOST" \
      --ssh-key "$KEY_PATH" \
      --ssh-user "$SSH_USER" &
    monitor_pid=$!

    "$LOAD_TEST_WRAPPER" \
      --host="$ALB_DNS" \
      --port=80 \
      --scheme=ws \
      --totalMessages="$TOTAL_MESSAGES" \
      --warmupThreads="$WARMUP_THREADS" \
      --warmupMessagesPerThread="$WARMUP_MESSAGES_PER_THREAD" \
      --mainThreads="$client_threads" \
      --roomCount="$ROOM_COUNT" \
      --metricsCsv="$client_csv" \
      > "$client_log"

    wait "$monitor_pid" || true
    python3 "$ROOT_DIR/monitoring/summarize_queue_profile.py" --input-csv "$metrics_csv" --output-md "$summary_md"
  done
done

echo "tuning matrix complete"
